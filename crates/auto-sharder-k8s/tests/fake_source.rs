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
    let mut ready_without_routing = pod("uid-no-route", PodPhase::Running, true);
    ready_without_routing.routing = None;
    let mut draining = pod("uid-draining", PodPhase::Running, true);
    draining.draining = true;
    let mut failed_with_drain_signal = pod("uid-failed", PodPhase::Failed, false);
    failed_with_drain_signal.draining = true;
    let mut unready_deleting = pod("uid-unready", PodPhase::Running, false);
    unready_deleting.deleting = true;
    let mut ready_deleting = pod("uid-deleting", PodPhase::Running, true);
    ready_deleting.deleting = true;
    let source = FakePodSource {
        pods: vec![
            pod("uid-ready", PodPhase::Running, true),
            pending,
            ready_without_routing,
            draining,
            failed_with_drain_signal,
            unready_deleting,
            pod("uid-unknown", PodPhase::Unknown, false),
            pod("uid-succeeded", PodPhase::Succeeded, false),
            ready_deleting,
        ],
        ..FakePodSource::default()
    };
    let provider = KubernetesPodProvider::new(source);
    let target = TargetId::new("payments").unwrap();
    let resources = provider.list_resources(&target).unwrap();

    assert_eq!(resources[0].id, ResourceId::new("uid-ready").unwrap());
    assert_eq!(resources[0].state, ResourceState::Healthy);
    assert_eq!(resources[1].state, ResourceState::Initializing);
    assert_eq!(resources[1].routing, RoutingAddress::UNAVAILABLE);
    assert_eq!(resources[2].state, ResourceState::Initializing);
    assert_eq!(resources[2].routing, RoutingAddress::UNAVAILABLE);
    assert_eq!(resources[3].state, ResourceState::Draining);
    assert_eq!(resources[4].state, ResourceState::Unhealthy);
    assert_eq!(resources[5].state, ResourceState::Unhealthy);
    assert_eq!(resources[6].state, ResourceState::Initializing);
    assert_eq!(resources[7].state, ResourceState::Unhealthy);
    assert_eq!(resources[8].state, ResourceState::Draining);
    assert_eq!(
        provider.resolve(&target, &resources[0].id).unwrap(),
        Some(resources[0].routing.clone())
    );
    assert_eq!(provider.resolve(&target, &resources[1].id).unwrap(), None);
}

#[derive(Clone, Debug)]
struct CursorCheckingSource {
    target: TargetId,
    cursor: String,
}

impl KubernetesPodSource for CursorCheckingSource {
    type Error = Infallible;

    fn list_pods(&self, _target: &TargetId) -> Result<Vec<PodSnapshot>, Self::Error> {
        Ok(vec![])
    }

    fn watch_pods(
        &mut self,
        target: &TargetId,
        after: Option<&str>,
    ) -> Result<PodWatchBatch, Self::Error> {
        assert_eq!(target, &self.target);
        assert_eq!(after, Some(self.cursor.as_str()));
        Ok(PodWatchBatch {
            cursor: "rv-next".to_owned(),
            events: vec![],
        })
    }
}

#[test]
fn forwards_target_and_resume_cursor_to_source() {
    let target = TargetId::new("payments").unwrap();
    let mut provider = KubernetesPodProvider::new(CursorCheckingSource {
        target: target.clone(),
        cursor: "rv-current".to_owned(),
    });
    let batch = provider
        .watch_resources(
            &target,
            Some(&auto_sharder_resource::WatchCursor::new("rv-current")),
        )
        .unwrap();
    assert_eq!(batch.cursor.as_str(), "rv-next");
}

#[test]
fn rejects_invalid_pod_uids_in_snapshots_and_events() {
    let target = TargetId::new("payments").unwrap();
    let source = FakePodSource {
        pods: vec![PodSnapshot {
            uid: String::new(),
            routing: Some(RoutingAddress::dns("invalid-uid.pods", 8080).unwrap()),
            phase: PodPhase::Running,
            ready: true,
            draining: false,
            deleting: false,
            capacity: ResourceCapacity::unit(),
        }],
        ..FakePodSource::default()
    };
    let provider = KubernetesPodProvider::new(source);
    assert!(provider.list_resources(&target).is_err());

    let source = FakePodSource {
        batches: VecDeque::from([PodWatchBatch {
            cursor: "rv-2".to_owned(),
            events: vec![PodEvent::Deleted {
                uid: "invalid uid".to_owned(),
            }],
        }]),
        ..FakePodSource::default()
    };
    let mut provider = KubernetesPodProvider::new(source);
    assert!(provider.watch_resources(&target, None).is_err());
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
