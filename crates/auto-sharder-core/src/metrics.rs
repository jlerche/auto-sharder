use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use crate::{
    Assignment, Generation, KEYSPACE_END, Load, LoadError, ResourceDescriptor, ResourceId,
    SliceKey, SliceRange, SliceRangeError, TargetId,
};

use crate::placement::effective_capacity;

#[derive(Clone, Debug, PartialEq)]
pub struct ResourceAssignmentMetrics {
    pub assigned_keyspace_fraction: f64,
    pub estimated_load: Load,
    pub slice_count: usize,
}

impl Default for ResourceAssignmentMetrics {
    fn default() -> Self {
        Self {
            assigned_keyspace_fraction: 0.0,
            estimated_load: Load::ZERO,
            slice_count: 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct AssignmentMetrics {
    pub resources: BTreeMap<ResourceId, ResourceAssignmentMetrics>,
    /// Number of Slices grouped by their replica count.
    pub replica_distribution: BTreeMap<usize, usize>,
    /// Maximum absolute deviation from mean capacity-normalized load.
    /// `0.0` is perfectly balanced; `0.1` means some Resource differs from
    /// the mean by ten percent of its effective capacity.
    pub load_imbalance_ratio: f64,
}

pub fn assignment_metrics(
    assignment: &Assignment,
    resources: &[ResourceDescriptor],
) -> Result<AssignmentMetrics, MetricsError> {
    let mut resource_metrics = BTreeMap::new();
    let mut descriptors = BTreeMap::new();
    for resource in resources {
        if descriptors.insert(&resource.id, resource).is_some() {
            return Err(MetricsError::DuplicateResource(resource.id.clone()));
        }
        resource_metrics.insert(resource.id.clone(), ResourceAssignmentMetrics::default());
    }

    let mut replica_distribution = BTreeMap::new();
    for slice in assignment.slices() {
        *replica_distribution
            .entry(slice.replica_count())
            .or_insert(0) += 1;
        let load_per_replica = if slice.replica_count() == 0 {
            Load::ZERO
        } else {
            slice
                .load()
                .checked_scale(1.0 / slice.replica_count() as f64)
                .map_err(MetricsError::InvalidLoad)?
        };
        for resource_id in slice.assigned_resources() {
            let metrics = resource_metrics
                .get_mut(resource_id)
                .ok_or_else(|| MetricsError::UnknownResource(resource_id.clone()))?;
            metrics.assigned_keyspace_fraction += slice.range().keyspace_fraction();
            metrics.estimated_load = metrics
                .estimated_load
                .checked_add(load_per_replica)
                .map_err(MetricsError::InvalidLoad)?;
            metrics.slice_count += 1;
        }
    }

    let normalized_loads = descriptors
        .values()
        .filter(|resource| resource.state.is_eligible())
        .map(|resource| {
            let load = resource_metrics[&resource.id].estimated_load.get();
            let capacity = effective_capacity(resource);
            if capacity == 0.0 {
                if load == 0.0 { 0.0 } else { f64::INFINITY }
            } else {
                load / capacity
            }
        })
        .collect::<Vec<_>>();
    let total = normalized_loads.iter().sum::<f64>();
    let load_imbalance_ratio = if normalized_loads.is_empty() || total == 0.0 {
        0.0
    } else {
        let mean = total / normalized_loads.len() as f64;
        normalized_loads
            .iter()
            .copied()
            .map(|load| (load - mean).abs())
            .fold(0.0_f64, f64::max)
    };

    Ok(AssignmentMetrics {
        resources: resource_metrics,
        replica_distribution,
        load_imbalance_ratio,
    })
}

#[derive(Clone, Debug, PartialEq)]
pub enum MetricsError {
    DuplicateResource(ResourceId),
    UnknownResource(ResourceId),
    InvalidLoad(LoadError),
}

impl fmt::Display for MetricsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateResource(id) => {
                write!(formatter, "duplicate resource {id} in metrics input")
            }
            Self::UnknownResource(id) => {
                write!(formatter, "assignment refers to unknown resource {id}")
            }
            Self::InvalidLoad(error) => {
                write!(formatter, "cannot aggregate assignment load: {error}")
            }
        }
    }
}

impl std::error::Error for MetricsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidLoad(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplicaMovement {
    pub range: SliceRange,
    pub resource_id: ResourceId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MovementRange {
    pub range: SliceRange,
    pub additions: Vec<ResourceId>,
    pub removals: Vec<ResourceId>,
    /// No Resource from the old replica set remains for this range.
    pub full_move: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MovementComparison {
    /// Fraction where the replica set differs in any way.
    pub changed_keyspace_fraction: f64,
    /// Fraction where no prior replica remains.
    pub moved_keyspace_fraction: f64,
    pub affected_ranges: Vec<MovementRange>,
    pub replica_additions: Vec<ReplicaMovement>,
    pub replica_removals: Vec<ReplicaMovement>,
    pub explanations: Vec<String>,
}

pub fn compare_assignments(
    old: &Assignment,
    new: &Assignment,
) -> Result<MovementComparison, MovementError> {
    if old.target_id() != new.target_id() {
        return Err(MovementError::TargetMismatch {
            old: old.target_id().clone(),
            new: new.target_id().clone(),
        });
    }

    let mut boundaries = BTreeSet::from([0_u128, KEYSPACE_END]);
    for assignment in [old, new] {
        for slice in assignment.slices() {
            boundaries.insert(slice.range().start().get() as u128);
            boundaries.insert(slice.range().end());
        }
    }
    let boundaries = boundaries.into_iter().collect::<Vec<_>>();
    let mut comparison = MovementComparison {
        changed_keyspace_fraction: 0.0,
        moved_keyspace_fraction: 0.0,
        affected_ranges: Vec::new(),
        replica_additions: Vec::new(),
        replica_removals: Vec::new(),
        explanations: Vec::new(),
    };

    for window in boundaries.windows(2) {
        let start =
            u64::try_from(window[0]).map_err(|_| MovementError::InvalidBoundary(window[0]))?;
        let range = SliceRange::new(SliceKey::new(start), window[1])
            .map_err(MovementError::InvalidRange)?;
        let old_slice =
            old.slice_for_key(SliceKey::new(start))
                .ok_or(MovementError::IncompleteAssignment {
                    generation: old.generation(),
                    key: SliceKey::new(start),
                })?;
        let new_slice =
            new.slice_for_key(SliceKey::new(start))
                .ok_or(MovementError::IncompleteAssignment {
                    generation: new.generation(),
                    key: SliceKey::new(start),
                })?;
        let old_resources = old_slice
            .assigned_resources()
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>();
        let new_resources = new_slice
            .assigned_resources()
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>();
        if old_resources == new_resources {
            continue;
        }

        let additions = new_resources
            .difference(&old_resources)
            .cloned()
            .collect::<Vec<_>>();
        let removals = old_resources
            .difference(&new_resources)
            .cloned()
            .collect::<Vec<_>>();
        let full_move = !old_resources.is_empty() && old_resources.is_disjoint(&new_resources);
        comparison.changed_keyspace_fraction += range.keyspace_fraction();
        if full_move {
            comparison.moved_keyspace_fraction += range.keyspace_fraction();
        }
        comparison.replica_additions.extend(
            additions
                .iter()
                .cloned()
                .map(|resource_id| ReplicaMovement { range, resource_id }),
        );
        comparison.replica_removals.extend(
            removals
                .iter()
                .cloned()
                .map(|resource_id| ReplicaMovement { range, resource_id }),
        );
        comparison.explanations.push(format!(
            "range {range}: add [{}], remove [{}], full_move={full_move}",
            display_ids(&additions),
            display_ids(&removals),
        ));
        comparison.affected_ranges.push(MovementRange {
            range,
            additions,
            removals,
            full_move,
        });
    }

    Ok(comparison)
}

fn display_ids(ids: &[ResourceId]) -> String {
    ids.iter()
        .map(ResourceId::as_str)
        .collect::<Vec<_>>()
        .join(",")
}

#[derive(Clone, Debug, PartialEq)]
pub enum MovementError {
    TargetMismatch {
        old: TargetId,
        new: TargetId,
    },
    InvalidBoundary(u128),
    InvalidRange(SliceRangeError),
    IncompleteAssignment {
        generation: Generation,
        key: SliceKey,
    },
}

impl fmt::Display for MovementError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TargetMismatch { old, new } => {
                write!(formatter, "cannot compare targets {old} and {new}")
            }
            Self::InvalidBoundary(boundary) => {
                write!(formatter, "movement boundary {boundary} is not a SliceKey")
            }
            Self::InvalidRange(error) => write!(formatter, "invalid movement range: {error}"),
            Self::IncompleteAssignment { generation, key } => write!(
                formatter,
                "assignment generation {} does not cover key {key}",
                generation.get()
            ),
        }
    }
}

impl std::error::Error for MovementError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidRange(error) => Some(error),
            _ => None,
        }
    }
}
