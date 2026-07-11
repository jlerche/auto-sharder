use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use crate::{ResourceDescriptor, ResourceId, ResourceState, Slice, SliceKey, SliceRange, TargetId};

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Generation(u64);

impl Generation {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    pub const fn next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(next) => Some(Self(next)),
            None => None,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct AssignmentProvenance {
    pub controller: String,
    pub reason: String,
    pub input_generation: Option<Generation>,
    pub attributes: BTreeMap<String, String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReplicaConstraints {
    pub min_replicas: usize,
    pub max_replicas: usize,
}

impl ReplicaConstraints {
    pub const fn new(min_replicas: usize, max_replicas: usize) -> Self {
        Self {
            min_replicas,
            max_replicas,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ValidationMode {
    /// Only healthy resources may be assigned.
    SteadyState,
    /// Known non-healthy resources may remain assigned while inspecting a
    /// transition, but missing identities and structural errors remain invalid.
    TransitionDiagnostics,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Assignment {
    target_id: TargetId,
    generation: Generation,
    slices: Vec<Slice>,
    provenance: AssignmentProvenance,
}

impl Assignment {
    /// Creates an assignment with slices ordered by range.
    ///
    /// Resource membership and keyspace invariants are checked separately by
    /// [`Self::validate`].
    pub fn new(
        target_id: TargetId,
        generation: Generation,
        mut slices: Vec<Slice>,
        provenance: AssignmentProvenance,
    ) -> Self {
        slices.sort_by_key(Slice::range);
        Self {
            target_id,
            generation,
            slices,
            provenance,
        }
    }

    pub fn target_id(&self) -> &TargetId {
        &self.target_id
    }

    pub const fn generation(&self) -> Generation {
        self.generation
    }

    pub fn slices(&self) -> &[Slice] {
        &self.slices
    }

    pub fn provenance(&self) -> &AssignmentProvenance {
        &self.provenance
    }

    pub fn slice_for_key(&self, key: SliceKey) -> Option<&Slice> {
        self.slices
            .binary_search_by(|slice| {
                if key < slice.range().start() {
                    std::cmp::Ordering::Greater
                } else if slice.range().contains(key) {
                    std::cmp::Ordering::Equal
                } else {
                    std::cmp::Ordering::Less
                }
            })
            .ok()
            .map(|index| &self.slices[index])
    }

    pub fn resources_for_key(&self, key: SliceKey) -> Option<&[ResourceId]> {
        self.slice_for_key(key).map(Slice::assigned_resources)
    }

    pub fn validate(
        &self,
        resources: &[ResourceDescriptor],
        constraints: ReplicaConstraints,
        mode: ValidationMode,
    ) -> Result<(), AssignmentValidationError> {
        if constraints.min_replicas == 0 || constraints.min_replicas > constraints.max_replicas {
            return Err(AssignmentValidationError::InvalidReplicaConstraints(
                constraints,
            ));
        }
        if self.slices.is_empty() {
            return Err(AssignmentValidationError::NoSlices);
        }

        let mut resources_by_id = BTreeMap::new();
        for resource in resources {
            if resources_by_id.insert(&resource.id, resource).is_some() {
                return Err(AssignmentValidationError::DuplicateResourceDescriptor(
                    resource.id.clone(),
                ));
            }
        }
        let healthy_count = resources
            .iter()
            .filter(|resource| resource.is_eligible())
            .count();
        let required_replicas = constraints.min_replicas.min(healthy_count);

        let mut expected_start = 0_u128;
        for (index, slice) in self.slices.iter().enumerate() {
            let range = slice.range();
            let actual_start = range.start().get() as u128;
            if actual_start < expected_start {
                return Err(AssignmentValidationError::Overlap {
                    previous_end: expected_start,
                    range,
                });
            }
            if actual_start > expected_start {
                return Err(AssignmentValidationError::Gap {
                    expected_start,
                    actual_start,
                });
            }

            let mut assigned = BTreeSet::new();
            for resource_id in slice.assigned_resources() {
                if !assigned.insert(resource_id) {
                    return Err(AssignmentValidationError::DuplicateReplica {
                        slice_index: index,
                        resource_id: resource_id.clone(),
                    });
                }
                let Some(resource) = resources_by_id.get(resource_id) else {
                    return Err(AssignmentValidationError::UnknownResource {
                        slice_index: index,
                        resource_id: resource_id.clone(),
                    });
                };
                if mode == ValidationMode::SteadyState && resource.state != ResourceState::Healthy {
                    return Err(AssignmentValidationError::IneligibleResource {
                        slice_index: index,
                        resource_id: resource_id.clone(),
                        state: resource.state,
                    });
                }
                if mode == ValidationMode::SteadyState && !resource.routing.is_routable() {
                    return Err(AssignmentValidationError::UnroutableResource {
                        slice_index: index,
                        resource_id: resource_id.clone(),
                    });
                }
            }

            if assigned.len() < required_replicas {
                return Err(AssignmentValidationError::TooFewReplicas {
                    slice_index: index,
                    actual: assigned.len(),
                    required: required_replicas,
                    configured_minimum: constraints.min_replicas,
                });
            }
            if assigned.len() > constraints.max_replicas {
                return Err(AssignmentValidationError::TooManyReplicas {
                    slice_index: index,
                    actual: assigned.len(),
                    maximum: constraints.max_replicas,
                });
            }
            expected_start = range.end();
        }

        if expected_start != crate::KEYSPACE_END {
            return Err(AssignmentValidationError::IncompleteKeyspace {
                final_end: expected_start,
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum AssignmentValidationError {
    InvalidReplicaConstraints(ReplicaConstraints),
    NoSlices,
    DuplicateResourceDescriptor(ResourceId),
    Gap {
        expected_start: u128,
        actual_start: u128,
    },
    Overlap {
        previous_end: u128,
        range: SliceRange,
    },
    IncompleteKeyspace {
        final_end: u128,
    },
    DuplicateReplica {
        slice_index: usize,
        resource_id: ResourceId,
    },
    UnknownResource {
        slice_index: usize,
        resource_id: ResourceId,
    },
    IneligibleResource {
        slice_index: usize,
        resource_id: ResourceId,
        state: ResourceState,
    },
    UnroutableResource {
        slice_index: usize,
        resource_id: ResourceId,
    },
    TooFewReplicas {
        slice_index: usize,
        actual: usize,
        required: usize,
        configured_minimum: usize,
    },
    TooManyReplicas {
        slice_index: usize,
        actual: usize,
        maximum: usize,
    },
}

impl fmt::Display for AssignmentValidationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidReplicaConstraints(bounds) => write!(
                formatter,
                "invalid replica constraints {}..={}",
                bounds.min_replicas, bounds.max_replicas
            ),
            Self::NoSlices => write!(formatter, "assignment contains no slices"),
            Self::DuplicateResourceDescriptor(id) => {
                write!(formatter, "resource set contains duplicate identity {id}")
            }
            Self::Gap {
                expected_start,
                actual_start,
            } => write!(
                formatter,
                "keyspace gap from {expected_start} to {actual_start}"
            ),
            Self::Overlap {
                previous_end,
                range,
            } => write!(
                formatter,
                "slice {range} begins before previous end {previous_end}"
            ),
            Self::IncompleteKeyspace { final_end } => write!(
                formatter,
                "assignment ends at {final_end}, before the full keyspace end"
            ),
            Self::DuplicateReplica {
                slice_index,
                resource_id,
            } => write!(
                formatter,
                "slice {slice_index} assigns resource {resource_id} twice"
            ),
            Self::UnknownResource {
                slice_index,
                resource_id,
            } => write!(
                formatter,
                "slice {slice_index} assigns unknown resource {resource_id}"
            ),
            Self::IneligibleResource {
                slice_index,
                resource_id,
                state,
            } => write!(
                formatter,
                "slice {slice_index} assigns ineligible resource {resource_id} in state {state:?}"
            ),
            Self::UnroutableResource {
                slice_index,
                resource_id,
            } => write!(
                formatter,
                "slice {slice_index} assigns resource {resource_id} without a routable address"
            ),
            Self::TooFewReplicas {
                slice_index,
                actual,
                required,
                configured_minimum,
            } => write!(
                formatter,
                "slice {slice_index} has {actual} replicas; requires {required} with configured minimum {configured_minimum}"
            ),
            Self::TooManyReplicas {
                slice_index,
                actual,
                maximum,
            } => write!(
                formatter,
                "slice {slice_index} has {actual} replicas; configured maximum is {maximum}"
            ),
        }
    }
}

impl std::error::Error for AssignmentValidationError {}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        net::{IpAddr, Ipv4Addr, SocketAddr},
    };

    use super::*;
    use crate::{Load, ProviderKind, ResourceCapacity, RoutingAddress, SliceRange};

    fn resource(name: &str, state: ResourceState) -> ResourceDescriptor {
        ResourceDescriptor {
            id: ResourceId::new(name).unwrap(),
            provider: ProviderKind::KUBERNETES_POD,
            routing: RoutingAddress::socket(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 80))
                .unwrap(),
            state,
            capacity: ResourceCapacity::unit(),
        }
    }

    fn slice(start: u64, end: u128, resource_names: &[&str]) -> Slice {
        Slice::new(
            SliceRange::new(start.into(), end).unwrap(),
            resource_names
                .iter()
                .map(|name| ResourceId::new(name).unwrap())
                .collect(),
            Load::ZERO,
            BTreeMap::new(),
        )
    }

    fn assignment(slices: Vec<Slice>) -> Assignment {
        Assignment::new(
            TargetId::new("target-a").unwrap(),
            Generation::new(7),
            slices,
            AssignmentProvenance {
                controller: "test".to_owned(),
                reason: "fixture".to_owned(),
                ..AssignmentProvenance::default()
            },
        )
    }

    #[test]
    fn validates_and_looks_up_boundaries() {
        let resources = [resource("a", ResourceState::Healthy)];
        let assignment = assignment(vec![
            slice(0, 10, &["a"]),
            slice(10, crate::KEYSPACE_END, &["a"]),
        ]);
        assignment
            .validate(
                &resources,
                ReplicaConstraints::new(1, 1),
                ValidationMode::SteadyState,
            )
            .unwrap();

        assert_eq!(assignment.target_id().as_str(), "target-a");
        assert_eq!(assignment.generation().get(), 7);
        assert_eq!(assignment.provenance().reason, "fixture");
        assert_eq!(
            assignment.slice_for_key(0.into()).unwrap().range().start(),
            SliceKey::MIN
        );
        assert_eq!(
            assignment.slice_for_key(9.into()).unwrap().range().start(),
            SliceKey::MIN
        );
        assert_eq!(
            assignment.slice_for_key(10.into()).unwrap().range().start(),
            SliceKey::new(10)
        );
        assert_eq!(
            assignment
                .slice_for_key(SliceKey::MAX)
                .unwrap()
                .range()
                .start(),
            SliceKey::new(10)
        );
        assert_eq!(
            assignment.resources_for_key(10.into()).unwrap()[0].as_str(),
            "a"
        );
    }

    #[test]
    fn constructor_canonicalizes_slice_and_replica_order() {
        let left = slice(0, 10, &["b", "a"]);
        let right = slice(10, crate::KEYSPACE_END, &["b", "a"]);
        let assignment = assignment(vec![right, left]);

        assert_eq!(assignment.slices()[0].range().start(), SliceKey::MIN);
        for slice in assignment.slices() {
            assert_eq!(
                slice.assigned_resources(),
                &[ResourceId::new("a").unwrap(), ResourceId::new("b").unwrap()]
            );
        }
    }

    #[test]
    fn generation_increment_handles_exhaustion() {
        assert_eq!(Generation::new(2).next(), Some(Generation::new(3)));
        assert_eq!(Generation::new(u64::MAX).next(), None);
    }

    #[test]
    fn catches_structural_coverage_errors() {
        let resources = [resource("a", ResourceState::Healthy)];
        let constraints = ReplicaConstraints::new(1, 1);
        assert!(matches!(
            assignment(vec![]).validate(&resources, constraints, ValidationMode::SteadyState),
            Err(AssignmentValidationError::NoSlices)
        ));
        assert!(matches!(
            assignment(vec![slice(1, crate::KEYSPACE_END, &["a"])]).validate(
                &resources,
                constraints,
                ValidationMode::SteadyState
            ),
            Err(AssignmentValidationError::Gap { .. })
        ));
        assert!(matches!(
            assignment(vec![
                slice(0, 10, &["a"]),
                slice(9, crate::KEYSPACE_END, &["a"])
            ])
            .validate(&resources, constraints, ValidationMode::SteadyState),
            Err(AssignmentValidationError::Overlap { .. })
        ));
        assert!(matches!(
            assignment(vec![slice(0, 10, &["a"])]).validate(
                &resources,
                constraints,
                ValidationMode::SteadyState
            ),
            Err(AssignmentValidationError::IncompleteKeyspace { .. })
        ));
    }

    #[test]
    fn catches_resource_and_replica_errors() {
        let healthy = resource("a", ResourceState::Healthy);
        let draining = resource("b", ResourceState::Draining);
        let constraints = ReplicaConstraints::new(1, 1);

        assert!(matches!(
            assignment(vec![slice(0, crate::KEYSPACE_END, &["missing"])]).validate(
                std::slice::from_ref(&healthy),
                constraints,
                ValidationMode::SteadyState
            ),
            Err(AssignmentValidationError::UnknownResource { .. })
        ));
        assert!(matches!(
            assignment(vec![slice(0, crate::KEYSPACE_END, &["a", "a"])]).validate(
                std::slice::from_ref(&healthy),
                ReplicaConstraints::new(1, 2),
                ValidationMode::SteadyState
            ),
            Err(AssignmentValidationError::DuplicateReplica { .. })
        ));
        assert!(matches!(
            assignment(vec![slice(0, crate::KEYSPACE_END, &["b"])]).validate(
                std::slice::from_ref(&draining),
                constraints,
                ValidationMode::SteadyState
            ),
            Err(AssignmentValidationError::IneligibleResource { .. })
        ));
        let mut unroutable = healthy.clone();
        unroutable.routing = RoutingAddress::UNAVAILABLE;
        assert!(matches!(
            assignment(vec![slice(0, crate::KEYSPACE_END, &["a"])]).validate(
                std::slice::from_ref(&unroutable),
                constraints,
                ValidationMode::SteadyState
            ),
            Err(AssignmentValidationError::UnroutableResource { .. })
        ));
        assignment(vec![slice(0, crate::KEYSPACE_END, &["b"])])
            .validate(
                std::slice::from_ref(&draining),
                constraints,
                ValidationMode::TransitionDiagnostics,
            )
            .unwrap();
        assert!(matches!(
            assignment(vec![slice(0, crate::KEYSPACE_END, &[])]).validate(
                std::slice::from_ref(&healthy),
                constraints,
                ValidationMode::SteadyState
            ),
            Err(AssignmentValidationError::TooFewReplicas { .. })
        ));
        assert!(matches!(
            assignment(vec![slice(0, crate::KEYSPACE_END, &["a", "b"])]).validate(
                &[healthy.clone(), resource("b", ResourceState::Healthy)],
                constraints,
                ValidationMode::SteadyState
            ),
            Err(AssignmentValidationError::TooManyReplicas { .. })
        ));
        assert!(matches!(
            assignment(vec![slice(0, crate::KEYSPACE_END, &["a"])]).validate(
                &[healthy.clone(), healthy],
                constraints,
                ValidationMode::SteadyState
            ),
            Err(AssignmentValidationError::DuplicateResourceDescriptor(_))
        ));
    }

    #[test]
    fn fewer_resources_than_minimum_is_valid_when_all_are_assigned() {
        let resources = [resource("a", ResourceState::Healthy)];
        assignment(vec![slice(0, crate::KEYSPACE_END, &["a"])])
            .validate(
                &resources,
                ReplicaConstraints::new(3, 3),
                ValidationMode::SteadyState,
            )
            .unwrap();

        let no_resources = assignment(vec![slice(0, crate::KEYSPACE_END, &[])]);
        no_resources
            .validate(
                &[],
                ReplicaConstraints::new(1, 2),
                ValidationMode::SteadyState,
            )
            .unwrap();
    }

    #[test]
    fn transition_minimum_depends_on_healthy_capacity_not_diagnostic_entries() {
        let resources = [
            resource("healthy", ResourceState::Healthy),
            resource("draining", ResourceState::Draining),
            resource("removed", ResourceState::Removed),
        ];
        assignment(vec![slice(0, crate::KEYSPACE_END, &["healthy"])])
            .validate(
                &resources,
                ReplicaConstraints::new(3, 3),
                ValidationMode::TransitionDiagnostics,
            )
            .unwrap();
    }

    #[test]
    fn invalid_constraints_are_rejected() {
        assert!(matches!(
            assignment(vec![slice(0, crate::KEYSPACE_END, &[])]).validate(
                &[],
                ReplicaConstraints::new(0, 1),
                ValidationMode::SteadyState
            ),
            Err(AssignmentValidationError::InvalidReplicaConstraints(_))
        ));
    }
}
