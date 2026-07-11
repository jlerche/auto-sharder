use auto_sharder_core::{
    Generation, InitialPlacementConfig, ProviderKind, ReplicaConstraints, ResourceCapacity,
    ResourceDescriptor, ResourceId, ResourceState, RoutingAddress, TargetId,
    build_initial_assignment,
};
use auto_sharder_resource::{FakeResourceProvider, ResourceProvider};

#[test]
fn policy_consumes_fake_provider_snapshots_without_io() {
    let target = TargetId::new("payments").unwrap();
    let resources = vec![ResourceDescriptor {
        id: ResourceId::new("pod-a").unwrap(),
        provider: ProviderKind::KUBERNETES_POD,
        routing: RoutingAddress::dns("pod-a.pods", 8080).unwrap(),
        state: ResourceState::Healthy,
        capacity: ResourceCapacity::unit(),
    }];
    let mut provider = FakeResourceProvider::default();
    provider.set_resources(target.clone(), resources);

    let snapshot = provider.list_resources(&target).unwrap();
    let assignment = build_initial_assignment(
        target,
        Generation::new(1),
        &snapshot,
        InitialPlacementConfig {
            initial_slice_count: 4,
            replicas: ReplicaConstraints::new(1, 1),
        },
    )
    .unwrap();
    assert_eq!(assignment.slices().len(), 4);
}
