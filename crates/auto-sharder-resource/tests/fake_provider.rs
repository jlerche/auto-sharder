use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use auto_sharder_core::{
    ProviderKind, ResourceCapacity, ResourceDescriptor, ResourceId, ResourceState, RoutingAddress,
    TargetId,
};
use auto_sharder_resource::{
    FakeProviderError, FakeResourceProvider, ResourceEvent, ResourceProvider, ResourceWatchBatch,
    WatchCursor,
};

fn descriptor() -> ResourceDescriptor {
    ResourceDescriptor {
        id: ResourceId::new("pod-uid-a").unwrap(),
        provider: ProviderKind::KUBERNETES_POD,
        routing: RoutingAddress::socket(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
            8080,
        ))
        .unwrap(),
        state: ResourceState::Healthy,
        capacity: ResourceCapacity::unit(),
    }
}

#[test]
fn fake_provider_lists_watches_and_resolves() {
    let target = TargetId::new("payments").unwrap();
    let resource = descriptor();
    let mut provider = FakeResourceProvider::default();
    provider.set_resources(target.clone(), vec![resource.clone()]);
    provider.push_watch_batch(
        target.clone(),
        ResourceWatchBatch {
            cursor: WatchCursor::new("1"),
            events: vec![ResourceEvent::Upsert(resource.clone())],
        },
    );
    provider.push_watch_batch(
        target.clone(),
        ResourceWatchBatch {
            cursor: WatchCursor::new("2"),
            events: vec![ResourceEvent::Removed(resource.id.clone())],
        },
    );

    assert_eq!(
        provider.list_resources(&target).unwrap(),
        vec![resource.clone()]
    );
    assert_eq!(
        provider.resolve(&target, &resource.id).unwrap(),
        Some(resource.routing.clone())
    );
    let mut unavailable = resource.clone();
    unavailable.routing = RoutingAddress::UNAVAILABLE;
    provider.set_resources(target.clone(), vec![unavailable]);
    assert_eq!(provider.resolve(&target, &resource.id).unwrap(), None);
    let first = provider.watch_resources(&target, None).unwrap();
    assert_eq!(first.cursor.as_str(), "1");
    assert_eq!(
        provider
            .watch_resources(&target, Some(&first.cursor))
            .unwrap()
            .cursor
            .as_str(),
        "2"
    );
}

#[test]
fn fake_provider_errors_are_typed() {
    let mut provider = FakeResourceProvider::default();
    let target = TargetId::new("missing").unwrap();
    assert!(matches!(
        provider.list_resources(&target),
        Err(FakeProviderError::UnknownTarget(_))
    ));
    provider.set_resources(target.clone(), vec![]);
    provider.push_watch_batch(
        target.clone(),
        ResourceWatchBatch {
            cursor: WatchCursor::new("1"),
            events: vec![],
        },
    );
    let only = provider.watch_resources(&target, None).unwrap();
    assert!(matches!(
        provider.watch_resources(&target, Some(&WatchCursor::new("unknown"))),
        Err(FakeProviderError::UnknownCursor { .. })
    ));
    assert!(matches!(
        provider.watch_resources(&target, Some(&only.cursor)),
        Err(FakeProviderError::NoWatchBatch(_))
    ));
}
