use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use crate::{
    Assignment, AssignmentProvenance, Generation, KEYSPACE_END, Load, LoadError,
    ReplicaConstraints, ResourceDescriptor, ResourceId, Slice, SliceKey, SliceRange,
    SliceRangeError, TargetId,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InitialPlacementConfig {
    pub initial_slice_count: usize,
    pub replicas: ReplicaConstraints,
}

/// Builds a deterministic initial Assignment from healthy, routable resources.
///
/// Input resource order is not significant. Resources are ordered by identity,
/// and equal-sized slices are assigned using capacity-normalized least-loaded
/// selection. Initial Slice load represents uniform keyspace load totaling 1.
pub fn build_initial_assignment(
    target_id: TargetId,
    generation: Generation,
    resources: &[ResourceDescriptor],
    config: InitialPlacementConfig,
) -> Result<Assignment, InitialPlacementError> {
    validate_config(config)?;

    let mut seen = BTreeSet::new();
    for resource in resources {
        if !seen.insert(&resource.id) {
            return Err(InitialPlacementError::DuplicateResourceId(
                resource.id.clone(),
            ));
        }
    }

    let mut eligible = resources
        .iter()
        .filter(|resource| resource.is_eligible())
        .collect::<Vec<_>>();
    eligible.sort_by(|left, right| left.id.cmp(&right.id));
    if eligible.is_empty() {
        return Err(InitialPlacementError::NoEligibleResources {
            discovered: resources.len(),
        });
    }

    let replica_count = config.replicas.min_replicas.min(eligible.len());
    let weights = eligible
        .iter()
        .map(|resource| effective_capacity(resource))
        .collect::<Vec<_>>();
    let mut assigned_counts = vec![0_usize; eligible.len()];
    let mut slices = Vec::new();
    slices
        .try_reserve_exact(config.initial_slice_count)
        .map_err(|_| InitialPlacementError::SliceAllocationFailed {
            requested: config.initial_slice_count,
        })?;

    for index in 0..config.initial_slice_count {
        let start = boundary(index, config.initial_slice_count)?;
        let end = boundary(index + 1, config.initial_slice_count)?;
        let start_key = u64::try_from(start)
            .map_err(|_| InitialPlacementError::GeneratedBoundaryOutsideKeyspace(start))?;
        let range = SliceRange::new(SliceKey::new(start_key), end)
            .map_err(InitialPlacementError::InvalidGeneratedRange)?;
        let mut selected_indices = Vec::with_capacity(replica_count);

        for _ in 0..replica_count {
            let selected = (0..eligible.len())
                .filter(|candidate| !selected_indices.contains(candidate))
                .min_by(|left, right| {
                    normalized_load(assigned_counts[*left], weights[*left])
                        .total_cmp(&normalized_load(assigned_counts[*right], weights[*right]))
                        .then_with(|| eligible[*left].id.cmp(&eligible[*right].id))
                })
                .ok_or(InitialPlacementError::InternalSelectionFailure)?;
            selected_indices.push(selected);
            assigned_counts[selected] += 1;
        }

        let assigned_resources = selected_indices
            .into_iter()
            .map(|selected| eligible[selected].id.clone())
            .collect::<Vec<_>>();
        let uniform_load = Load::new(range.keyspace_fraction())
            .map_err(InitialPlacementError::InvalidGeneratedLoad)?;
        slices.push(Slice::new(
            range,
            assigned_resources,
            uniform_load,
            BTreeMap::new(),
        ));
    }

    Ok(Assignment::new(
        target_id,
        generation,
        slices,
        AssignmentProvenance {
            controller: "auto-sharder-core.initial-placement".to_owned(),
            reason: "initial deterministic placement".to_owned(),
            input_generation: None,
            attributes: BTreeMap::from([
                ("eligible_resources".to_owned(), eligible.len().to_string()),
                (
                    "initial_slice_count".to_owned(),
                    config.initial_slice_count.to_string(),
                ),
                ("replicas_per_slice".to_owned(), replica_count.to_string()),
            ]),
        },
    ))
}

fn validate_config(config: InitialPlacementConfig) -> Result<(), InitialPlacementError> {
    if config.initial_slice_count == 0 || config.initial_slice_count as u128 > KEYSPACE_END {
        return Err(InitialPlacementError::InvalidSliceCount(
            config.initial_slice_count,
        ));
    }
    if config.replicas.min_replicas == 0
        || config.replicas.min_replicas > config.replicas.max_replicas
    {
        return Err(InitialPlacementError::InvalidReplicaConstraints(
            config.replicas,
        ));
    }
    Ok(())
}

fn boundary(index: usize, count: usize) -> Result<u128, InitialPlacementError> {
    KEYSPACE_END
        .checked_mul(index as u128)
        .map(|product| product / count as u128)
        .ok_or(InitialPlacementError::BoundaryOverflow)
}

pub(crate) fn effective_capacity(resource: &ResourceDescriptor) -> f64 {
    let max_load = resource.capacity.max_load_hint().map_or(1.0, Load::get);
    max_load * resource.capacity.multiplier()
}

fn normalized_load(assigned: usize, capacity: f64) -> f64 {
    if capacity == 0.0 {
        f64::INFINITY
    } else {
        assigned as f64 / capacity
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum InitialPlacementError {
    InvalidSliceCount(usize),
    SliceAllocationFailed { requested: usize },
    InvalidReplicaConstraints(ReplicaConstraints),
    DuplicateResourceId(ResourceId),
    NoEligibleResources { discovered: usize },
    InvalidGeneratedRange(SliceRangeError),
    InvalidGeneratedLoad(LoadError),
    GeneratedBoundaryOutsideKeyspace(u128),
    BoundaryOverflow,
    InternalSelectionFailure,
}

impl fmt::Display for InitialPlacementError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidSliceCount(count) => {
                write!(
                    formatter,
                    "initial slice count must be in 1..=2^64, got {count}"
                )
            }
            Self::SliceAllocationFailed { requested } => write!(
                formatter,
                "could not allocate storage for {requested} initial slices"
            ),
            Self::InvalidReplicaConstraints(constraints) => write!(
                formatter,
                "replica constraints require 1 <= minimum <= maximum, got {}..={}",
                constraints.min_replicas, constraints.max_replicas
            ),
            Self::DuplicateResourceId(id) => write!(formatter, "duplicate resource identity {id}"),
            Self::NoEligibleResources { discovered } => write!(
                formatter,
                "initial placement requires a healthy, routable resource; discovered {discovered} total"
            ),
            Self::InvalidGeneratedRange(error) => {
                write!(
                    formatter,
                    "initial placement generated an invalid range: {error}"
                )
            }
            Self::InvalidGeneratedLoad(error) => {
                write!(
                    formatter,
                    "initial placement generated invalid load: {error}"
                )
            }
            Self::GeneratedBoundaryOutsideKeyspace(boundary) => write!(
                formatter,
                "generated slice start {boundary} is outside the keyspace"
            ),
            Self::BoundaryOverflow => write!(formatter, "initial slice boundary overflowed"),
            Self::InternalSelectionFailure => {
                write!(
                    formatter,
                    "initial replica selection had no legal candidate"
                )
            }
        }
    }
}

impl std::error::Error for InitialPlacementError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidGeneratedRange(error) => Some(error),
            Self::InvalidGeneratedLoad(error) => Some(error),
            _ => None,
        }
    }
}
