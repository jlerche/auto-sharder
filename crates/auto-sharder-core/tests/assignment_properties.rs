use std::{
    collections::BTreeMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
};

use auto_sharder_core::{
    Assignment, AssignmentProvenance, Generation, KEYSPACE_END, Load, ProviderKind,
    ReplicaConstraints, ResourceCapacity, ResourceDescriptor, ResourceId, ResourceState,
    RoutingAddress, Slice, SliceKey, SliceRange, TargetId, ValidationMode,
};
use proptest::prelude::*;

fn resource() -> ResourceDescriptor {
    ResourceDescriptor {
        id: ResourceId::new("pod-a").unwrap(),
        provider: ProviderKind::KUBERNETES_POD,
        routing: RoutingAddress::socket(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 80))
            .unwrap(),
        state: ResourceState::Healthy,
        capacity: ResourceCapacity::unit(),
    }
}

proptest! {
    #[test]
    fn generated_partitions_validate_and_find_every_key(
        mut boundaries in prop::collection::vec(any::<u64>(), 0..40),
        lookup_keys in prop::collection::vec(any::<u64>(), 1..100),
    ) {
        boundaries.sort_unstable();
        boundaries.dedup();
        boundaries.retain(|boundary| *boundary != 0);

        let resource_id = ResourceId::new("pod-a").unwrap();
        let mut start = 0_u64;
        let mut slices = Vec::new();
        for end in boundaries {
            slices.push(Slice::new(
                SliceRange::new(start.into(), end as u128).unwrap(),
                vec![resource_id.clone()],
                Load::ZERO,
                BTreeMap::new(),
            ));
            start = end;
        }
        slices.push(Slice::new(
            SliceRange::new(start.into(), KEYSPACE_END).unwrap(),
            vec![resource_id],
            Load::ZERO,
            BTreeMap::new(),
        ));

        let assignment = Assignment::new(
            TargetId::new("property-test").unwrap(),
            Generation::new(1),
            slices,
            AssignmentProvenance::default(),
        );
        prop_assert_eq!(assignment.validate(
            &[resource()],
            ReplicaConstraints::new(1, 1),
            ValidationMode::SteadyState,
        ), Ok(()));

        for key in lookup_keys {
            let found = assignment.slice_for_key(SliceKey::new(key));
            prop_assert!(found.is_some());
            prop_assert!(found.unwrap().range().contains(SliceKey::new(key)));
        }
    }
}
