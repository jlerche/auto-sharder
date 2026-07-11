use std::collections::BTreeMap;

use auto_sharder_core::{
    Assignment, AssignmentProvenance, Generation, KEYSPACE_END, Load, MetricsError, MovementError,
    ProviderKind, ResourceCapacity, ResourceDescriptor, ResourceId, ResourceState, RoutingAddress,
    Slice, SliceRange, TargetId, assignment_metrics, compare_assignments,
};

fn resource(name: &str) -> ResourceDescriptor {
    ResourceDescriptor {
        id: ResourceId::new(name).unwrap(),
        provider: ProviderKind::KUBERNETES_POD,
        routing: RoutingAddress::dns(format!("{name}.pods"), 8080).unwrap(),
        state: ResourceState::Healthy,
        capacity: ResourceCapacity::unit(),
    }
}

fn slice(start: u64, end: u128, resources: &[&str], load: f64) -> Slice {
    Slice::new(
        SliceRange::new(start.into(), end).unwrap(),
        resources
            .iter()
            .map(|resource| ResourceId::new(resource).unwrap())
            .collect(),
        Load::new(load).unwrap(),
        BTreeMap::new(),
    )
}

fn assignment(target: &str, generation: u64, slices: Vec<Slice>) -> Assignment {
    Assignment::new(
        TargetId::new(target).unwrap(),
        Generation::new(generation),
        slices,
        AssignmentProvenance::default(),
    )
}

#[test]
fn metrics_report_keyspace_load_replicas_and_slice_counts() {
    let half = KEYSPACE_END / 2;
    let assignment = assignment(
        "payments",
        1,
        vec![
            slice(0, half, &["a", "b"], 0.5),
            slice(half as u64, KEYSPACE_END, &["b"], 0.5),
        ],
    );
    let metrics = assignment_metrics(&assignment, &[resource("a"), resource("b")]).unwrap();

    assert_eq!(
        metrics.resources[&ResourceId::new("a").unwrap()].slice_count,
        1
    );
    assert_eq!(
        metrics.resources[&ResourceId::new("b").unwrap()].slice_count,
        2
    );
    assert_eq!(
        metrics.resources[&ResourceId::new("a").unwrap()]
            .estimated_load
            .get(),
        0.25
    );
    assert_eq!(
        metrics.resources[&ResourceId::new("b").unwrap()]
            .estimated_load
            .get(),
        0.75
    );
    assert_eq!(metrics.replica_distribution, [(1, 1), (2, 1)].into());
    assert_eq!(metrics.load_imbalance_ratio, 0.25);
}

#[test]
fn movement_separates_replica_addition_from_full_move() {
    let half = KEYSPACE_END / 2;
    let old = assignment("payments", 1, vec![slice(0, KEYSPACE_END, &["a"], 1.0)]);
    let new = assignment(
        "payments",
        2,
        vec![
            slice(0, half, &["a", "b"], 0.5),
            slice(half as u64, KEYSPACE_END, &["b"], 0.5),
        ],
    );
    let comparison = compare_assignments(&old, &new).unwrap();

    assert_eq!(comparison.changed_keyspace_fraction, 1.0);
    assert_eq!(comparison.moved_keyspace_fraction, 0.5);
    assert_eq!(comparison.affected_ranges.len(), 2);
    assert!(!comparison.affected_ranges[0].full_move);
    assert!(comparison.affected_ranges[1].full_move);
    assert_eq!(comparison.replica_additions.len(), 2);
    assert_eq!(comparison.replica_removals.len(), 1);
    assert!(comparison.explanations[1].contains("full_move=true"));

    let unchanged = compare_assignments(&new, &new).unwrap();
    assert_eq!(unchanged.changed_keyspace_fraction, 0.0);
    assert!(unchanged.affected_ranges.is_empty());
}

#[test]
fn metrics_and_movement_report_invalid_inputs() {
    let current = assignment("payments", 1, vec![slice(0, KEYSPACE_END, &["a"], 1.0)]);
    assert!(matches!(
        assignment_metrics(&current, &[]),
        Err(MetricsError::UnknownResource(_))
    ));
    let duplicate = resource("a");
    assert!(matches!(
        assignment_metrics(&current, &[duplicate.clone(), duplicate]),
        Err(MetricsError::DuplicateResource(_))
    ));
    let other = assignment("orders", 1, vec![slice(0, KEYSPACE_END, &["a"], 1.0)]);
    assert!(matches!(
        compare_assignments(&current, &other),
        Err(MovementError::TargetMismatch { .. })
    ));
    let incomplete = assignment("payments", 2, vec![]);
    assert!(matches!(
        compare_assignments(&current, &incomplete),
        Err(MovementError::IncompleteAssignment { .. })
    ));
}

#[test]
fn zero_load_has_zero_imbalance() {
    let assignment = assignment("payments", 1, vec![slice(0, KEYSPACE_END, &[], 0.0)]);
    let metrics = assignment_metrics(&assignment, &[resource("a")]).unwrap();
    assert_eq!(metrics.load_imbalance_ratio, 0.0);
    assert_eq!(metrics.replica_distribution, [(0, 1)].into());
}
