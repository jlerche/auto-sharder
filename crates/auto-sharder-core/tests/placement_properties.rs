use auto_sharder_core::{
    Generation, InitialPlacementConfig, ProviderKind, ReplicaConstraints, ResourceCapacity,
    ResourceDescriptor, ResourceId, ResourceState, RoutingAddress, TargetId, ValidationMode,
    build_initial_assignment,
};
use proptest::prelude::*;

fn resources(count: usize) -> Vec<ResourceDescriptor> {
    (0..count)
        .map(|index| ResourceDescriptor {
            id: ResourceId::new(format!("pod-{index:02}")).unwrap(),
            provider: ProviderKind::KUBERNETES_POD,
            routing: RoutingAddress::dns(format!("pod-{index:02}.pods"), 8080).unwrap(),
            state: ResourceState::Healthy,
            capacity: ResourceCapacity::new(None, (index % 3 + 1) as f64, Default::default())
                .unwrap(),
        })
        .collect()
}

proptest! {
    #[test]
    fn generated_initial_placements_are_valid_stable_and_order_independent(
        resource_count in 1_usize..8,
        slice_count in 1_usize..80,
        minimum in 1_usize..10,
        extra_maximum in 0_usize..5,
    ) {
        let resources = resources(resource_count);
        let mut reversed = resources.clone();
        reversed.reverse();
        let constraints = ReplicaConstraints::new(minimum, minimum + extra_maximum);
        let config = InitialPlacementConfig {
            initial_slice_count: slice_count,
            replicas: constraints,
        };
        let target = TargetId::new("property-placement").unwrap();
        let first = build_initial_assignment(
            target.clone(), Generation::new(1), &resources, config,
        ).unwrap();
        let second = build_initial_assignment(
            target, Generation::new(1), &reversed, config,
        ).unwrap();

        prop_assert_eq!(&first, &second);
        prop_assert_eq!(first.slices().len(), slice_count);
        prop_assert_eq!(
            first.validate(&resources, constraints, ValidationMode::SteadyState),
            Ok(())
        );
    }
}
