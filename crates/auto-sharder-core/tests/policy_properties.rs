use std::collections::BTreeMap;

use auto_sharder_core::{
    Assignment, AssignmentProvenance, BalancingHints, Generation, InitialPlacementConfig, Load,
    LoadReport, PolicyConfig, PolicyInput, ProviderKind, ReplicaConstraints, ResourceCapacity,
    ResourceDescriptor, ResourceId, ResourceState, RoutingAddress, Slice, SlicePolicyHints,
    TargetId, ValidationMode, build_initial_assignment, compare_assignments, reconcile,
};
use proptest::prelude::*;

fn resources(count: usize, draining_last: bool) -> Vec<ResourceDescriptor> {
    (0..count)
        .map(|index| ResourceDescriptor {
            id: ResourceId::new(format!("pod-{index:02}")).unwrap(),
            provider: ProviderKind::KUBERNETES_POD,
            routing: RoutingAddress::dns(format!("pod-{index:02}.pods"), 8080).unwrap(),
            state: if draining_last && index + 1 == count {
                ResourceState::Draining
            } else {
                ResourceState::Healthy
            },
            capacity: ResourceCapacity::unit(),
        })
        .collect()
}

fn config(replicas: usize) -> PolicyConfig {
    PolicyConfig {
        balancing: BalancingHints {
            max_load_hint: None,
            imbalance_tolerance: 100.0,
            min_replicas: replicas,
            max_replicas: replicas,
            uniform_load_reservation: None,
            churn_budget_fraction: 0.0,
        },
        slice_policy: SlicePolicyHints::new(Load::new(100.0).unwrap(), Load::ZERO, 0.0).unwrap(),
        minimum_load_for_balancing: Load::new(100.0).unwrap(),
        defragmentation_churn_budget_fraction: 0.0,
        max_slices: 128,
        isolate_hot_keys: false,
        urgent_drain: false,
    }
}

proptest! {
    #[test]
    fn policy_outputs_validate_converge_and_ignore_resource_order(
        resource_count in 1_usize..6,
        slice_count in 1_usize..20,
        replicas in 1_usize..5,
        draining_last in any::<bool>(),
    ) {
        let initial_resources = resources(resource_count, false);
        let previous = build_initial_assignment(
            TargetId::new("policy-property").unwrap(),
            Generation::new(1),
            &initial_resources,
            InitialPlacementConfig {
                initial_slice_count: slice_count,
                replicas: ReplicaConstraints::new(replicas, replicas),
            },
        ).unwrap();
        let current = resources(resource_count, draining_last);
        let mut reversed = current.clone();
        reversed.reverse();
        let policy = config(replicas);
        let report = LoadReport::default();

        let first = reconcile(PolicyInput {
            previous: &previous,
            config: &policy,
            resources: &current,
            load_report: &report,
        }).unwrap();
        let reordered = reconcile(PolicyInput {
            previous: &previous,
            config: &policy,
            resources: &reversed,
            load_report: &report,
        }).unwrap();
        prop_assert_eq!(&first.assignment, &reordered.assignment);
        prop_assert_eq!(
            first.assignment.validate(
                &current,
                policy.replicas(),
                ValidationMode::SteadyState,
            ),
            Ok(())
        );

        let converged = reconcile(PolicyInput {
            previous: &first.assignment,
            config: &policy,
            resources: &current,
            load_report: &report,
        }).unwrap();
        prop_assert_eq!(converged.assignment, first.assignment);
    }

    #[test]
    fn optional_balancing_never_exceeds_its_churn_budget(
        slice_count in 1_usize..20,
        budget in 0.0_f64..=1.0,
    ) {
        let resources = resources(2, false);
        let placed = build_initial_assignment(
            TargetId::new("policy-churn").unwrap(),
            Generation::new(1),
            &resources,
            InitialPlacementConfig {
                initial_slice_count: slice_count,
                replicas: ReplicaConstraints::new(1, 1),
            },
        ).unwrap();
        let first_id = ResourceId::new("pod-00").unwrap();
        let previous = Assignment::new(
            placed.target_id().clone(),
            placed.generation(),
            placed.slices().iter().map(|slice| {
                Slice::new(
                    slice.range(),
                    vec![first_id.clone()],
                    slice.load(),
                    BTreeMap::new(),
                )
            }).collect(),
            AssignmentProvenance::default(),
        );
        let mut policy = config(1);
        policy.minimum_load_for_balancing = Load::ZERO;
        policy.balancing.imbalance_tolerance = 0.0;
        policy.balancing.churn_budget_fraction = budget;
        let output = reconcile(PolicyInput {
            previous: &previous,
            config: &policy,
            resources: &resources,
            load_report: &LoadReport::default(),
        }).unwrap();
        let movement = compare_assignments(&previous, &output.assignment).unwrap();

        prop_assert!(movement.changed_keyspace_fraction <= budget + 1e-12);
    }
}
