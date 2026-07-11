use std::{collections::VecDeque, convert::Infallible};

use auto_sharder_core::{ResourceCapacity, ResourceId, ResourceState, RoutingAddress, TargetId};
use auto_sharder_k8s::{
    KubernetesPodProvider, KubernetesPodSource, PodEvent, PodPhase, PodSnapshot, PodWatchBatch,
};
use auto_sharder_resource::{ResourceEvent, ResourceProvider};

#[derive(Clone, Debug, Default)]
struct FakePodSource {
    pods: Vec<PodSnapshot>,
    batches: VecDeque<PodWatchBatch>,
}

impl KubernetesPodSource for FakePodSource {
    type Error = Infallible;

    fn list_pods(&self, _target: &TargetId) -> Result<Vec<PodSnapshot>, Self::Error> {
        Ok(self.pods.clone())
    }

    fn watch_pods(
        &mut self,
        _target: &TargetId,
        _after: Option<&str>,
    ) -> Result<PodWatchBatch, Self::Error> {
        Ok(self.batches.pop_front().unwrap())
    }
}

fn pod(uid: &str, phase: PodPhase, ready: bool) -> PodSnapshot {
    PodSnapshot {
        uid: uid.to_owned(),
        routing: Some(RoutingAddress::dns(format!("{uid}.pods"), 8080).unwrap()),
        phase,
        ready,
        draining: false,
        deleting: false,
        capacity: ResourceCapacity::unit(),
    }
}

#[test]
fn maps_pod_uid_routing_and_lifecycle() {
    let mut pending = pod("uid-pending", PodPhase::Pending, false);
    pending.routing = None;
    let mut draining = pod("uid-draining", PodPhase::Running, true);
    draining.draining = true;
    let source = FakePodSource {
        pods: vec![pod("uid-ready", PodPhase::Running, true), pending, draining],
        ..FakePodSource::default()
    };
    let provider = KubernetesPodProvider::new(source);
    let target = TargetId::new("payments").unwrap();
    let resources = provider.list_resources(&target).unwrap();

    assert_eq!(resources[0].id, ResourceId::new("uid-ready").unwrap());
    assert_eq!(resources[0].state, ResourceState::Healthy);
    assert_eq!(resources[1].state, ResourceState::Initializing);
    assert_eq!(resources[1].routing, RoutingAddress::Unavailable);
    assert_eq!(resources[2].state, ResourceState::Draining);
    assert_eq!(
        provider.resolve(&target, &resources[0].id).unwrap(),
        Some(resources[0].routing.clone())
    );
    assert_eq!(provider.resolve(&target, &resources[1].id).unwrap(), None);
}

#[test]
fn maps_watch_upserts_and_deletions() {
    let source = FakePodSource {
        batches: VecDeque::from([PodWatchBatch {
            cursor: "rv-2".to_owned(),
            events: vec![
                PodEvent::Applied(pod("uid-new", PodPhase::Running, false)),
                PodEvent::Deleted {
                    uid: "uid-old".to_owned(),
                },
            ],
        }]),
        ..FakePodSource::default()
    };
    let mut provider = KubernetesPodProvider::new(source);
    let batch = provider
        .watch_resources(&TargetId::new("payments").unwrap(), None)
        .unwrap();

    assert_eq!(batch.cursor.as_str(), "rv-2");
    assert!(
        matches!(&batch.events[0], ResourceEvent::Upsert(resource) if resource.state == ResourceState::Unhealthy)
    );
    assert!(matches!(&batch.events[1], ResourceEvent::Removed(id) if id.as_str() == "uid-old"));
}
