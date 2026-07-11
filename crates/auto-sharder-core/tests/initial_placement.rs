use auto_sharder_core::{
    Generation, InitialPlacementConfig, InitialPlacementError, Load, ProviderKind,
    ReplicaConstraints, ResourceCapacity, ResourceDescriptor, ResourceId, ResourceState,
    RoutingAddress, TargetId, ValidationMode, assignment_metrics, build_initial_assignment,
};

fn resource(name: &str, state: ResourceState, capacity: f64) -> ResourceDescriptor {
    ResourceDescriptor {
        id: ResourceId::new(name).unwrap(),
        provider: ProviderKind::KUBERNETES_POD,
        routing: RoutingAddress::dns(format!("{name}.pods"), 8080).unwrap(),
        state,
        capacity: ResourceCapacity::new(None, capacity, Default::default()).unwrap(),
    }
}

fn config(slices: usize, minimum: usize, maximum: usize) -> InitialPlacementConfig {
    InitialPlacementConfig {
        initial_slice_count: slices,
        replicas: ReplicaConstraints::new(minimum, maximum),
    }
}

#[test]
fn placement_is_stable_and_resource_input_order_is_irrelevant() {
    let resources = vec![
        resource("pod-c", ResourceState::Healthy, 1.0),
        resource("pod-a", ResourceState::Healthy, 1.0),
        resource("pod-b", ResourceState::Healthy, 1.0),
    ];
    let mut reordered = resources.clone();
    reordered.reverse();

    let first = build_initial_assignment(
        TargetId::new("payments").unwrap(),
        Generation::new(1),
        &resources,
        config(12, 2, 3),
    )
    .unwrap();
    let repeated = build_initial_assignment(
        TargetId::new("payments").unwrap(),
        Generation::new(1),
        &resources,
        config(12, 2, 3),
    )
    .unwrap();
    let from_reordered = build_initial_assignment(
        TargetId::new("payments").unwrap(),
        Generation::new(1),
        &reordered,
        config(12, 2, 3),
    )
    .unwrap();

    assert_eq!(first, repeated);
    assert_eq!(first, from_reordered);
    assert_eq!(first.slices().len(), 12);
    first
        .validate(
            &resources,
            ReplicaConstraints::new(2, 3),
            ValidationMode::SteadyState,
        )
        .unwrap();
    assert_eq!(first.provenance().attributes["initial_slice_count"], "12");
}

#[test]
fn one_resource_and_insufficient_replica_resources_are_explicit() {
    let one = vec![resource("pod-a", ResourceState::Healthy, 1.0)];
    let assignment = build_initial_assignment(
        TargetId::new("payments").unwrap(),
        Generation::new(1),
        &one,
        config(7, 3, 3),
    )
    .unwrap();
    assert!(
        assignment
            .slices()
            .iter()
            .all(|slice| { slice.assigned_resources() == [ResourceId::new("pod-a").unwrap()] })
    );
    assignment
        .validate(
            &one,
            ReplicaConstraints::new(3, 3),
            ValidationMode::SteadyState,
        )
        .unwrap();

    let two = vec![
        resource("pod-a", ResourceState::Healthy, 1.0),
        resource("pod-b", ResourceState::Healthy, 1.0),
    ];
    let assignment = build_initial_assignment(
        TargetId::new("payments").unwrap(),
        Generation::new(1),
        &two,
        config(5, 3, 3),
    )
    .unwrap();
    assert!(
        assignment
            .slices()
            .iter()
            .all(|slice| slice.replica_count() == 2)
    );
}

#[test]
fn only_eligible_resources_are_selected() {
    let mut healthy_without_routing = resource("unroutable", ResourceState::Healthy, 1.0);
    healthy_without_routing.routing = RoutingAddress::UNAVAILABLE;
    let resources = vec![
        resource("healthy", ResourceState::Healthy, 1.0),
        healthy_without_routing,
        resource("draining", ResourceState::Draining, 1.0),
        resource("unhealthy", ResourceState::Unhealthy, 1.0),
        resource("initializing", ResourceState::Initializing, 1.0),
        resource("removed", ResourceState::Removed, 1.0),
    ];
    let assignment = build_initial_assignment(
        TargetId::new("payments").unwrap(),
        Generation::new(1),
        &resources,
        config(8, 2, 3),
    )
    .unwrap();
    assert!(
        assignment
            .slices()
            .iter()
            .all(|slice| { slice.assigned_resources() == [ResourceId::new("healthy").unwrap()] })
    );
}

#[test]
fn heterogeneous_capacity_is_respected_for_uniform_load() {
    let resources = vec![
        resource("large", ResourceState::Healthy, 3.0),
        resource("small", ResourceState::Healthy, 1.0),
    ];
    let assignment = build_initial_assignment(
        TargetId::new("payments").unwrap(),
        Generation::new(1),
        &resources,
        config(40, 1, 1),
    )
    .unwrap();
    let metrics = assignment_metrics(&assignment, &resources).unwrap();

    assert!(
        (metrics.resources[&ResourceId::new("large").unwrap()].assigned_keyspace_fraction - 0.75)
            .abs()
            < 1e-12
    );
    assert!(
        (metrics.resources[&ResourceId::new("small").unwrap()].assigned_keyspace_fraction - 0.25)
            .abs()
            < 1e-12
    );
    assert!(metrics.load_imbalance_ratio.abs() < 1e-12);
    assert_eq!(metrics.replica_distribution, [(1, 40)].into());
}

#[test]
fn max_load_hint_contributes_to_effective_capacity() {
    let resources = vec![
        ResourceDescriptor {
            id: ResourceId::new("large").unwrap(),
            provider: ProviderKind::KUBERNETES_POD,
            routing: RoutingAddress::dns("large.pods", 8080).unwrap(),
            state: ResourceState::Healthy,
            capacity: ResourceCapacity::new(Some(Load::new(2.0).unwrap()), 1.0, Default::default())
                .unwrap(),
        },
        resource("small", ResourceState::Healthy, 1.0),
    ];
    let assignment = build_initial_assignment(
        TargetId::new("payments").unwrap(),
        Generation::new(1),
        &resources,
        config(30, 1, 1),
    )
    .unwrap();
    let metrics = assignment_metrics(&assignment, &resources).unwrap();
    assert_eq!(
        metrics.resources[&ResourceId::new("large").unwrap()].slice_count,
        20
    );
    assert_eq!(
        metrics.resources[&ResourceId::new("small").unwrap()].slice_count,
        10
    );
}

#[test]
fn invalid_or_empty_inputs_return_typed_errors() {
    let target = TargetId::new("payments").unwrap();
    assert!(matches!(
        build_initial_assignment(target.clone(), Generation::new(1), &[], config(4, 1, 1)),
        Err(InitialPlacementError::NoEligibleResources { discovered: 0 })
    ));
    let draining = [resource("pod-a", ResourceState::Draining, 1.0)];
    assert!(matches!(
        build_initial_assignment(
            target.clone(),
            Generation::new(1),
            &draining,
            config(4, 1, 1)
        ),
        Err(InitialPlacementError::NoEligibleResources { discovered: 1 })
    ));
    let mut unroutable = resource("pod-a", ResourceState::Healthy, 1.0);
    unroutable.routing = RoutingAddress::UNAVAILABLE;
    assert!(matches!(
        build_initial_assignment(
            target.clone(),
            Generation::new(1),
            std::slice::from_ref(&unroutable),
            config(4, 1, 1)
        ),
        Err(InitialPlacementError::NoEligibleResources { discovered: 1 })
    ));
    let healthy = resource("pod-a", ResourceState::Healthy, 1.0);
    assert!(matches!(
        build_initial_assignment(
            target.clone(),
            Generation::new(1),
            std::slice::from_ref(&healthy),
            config(0, 1, 1),
        ),
        Err(InitialPlacementError::InvalidSliceCount(0))
    ));
    assert!(matches!(
        build_initial_assignment(
            target.clone(),
            Generation::new(1),
            std::slice::from_ref(&healthy),
            config(4, 0, 1),
        ),
        Err(InitialPlacementError::InvalidReplicaConstraints(_))
    ));
    assert!(matches!(
        build_initial_assignment(
            target,
            Generation::new(1),
            &[healthy.clone(), healthy],
            config(4, 1, 1),
        ),
        Err(InitialPlacementError::DuplicateResourceId(_))
    ));
    assert!(matches!(
        build_initial_assignment(
            TargetId::new("payments").unwrap(),
            Generation::new(1),
            std::slice::from_ref(&resource("pod-b", ResourceState::Healthy, 1.0)),
            config(usize::MAX, 1, 1),
        ),
        Err(InitialPlacementError::SliceAllocationFailed {
            requested: usize::MAX
        })
    ));
}
