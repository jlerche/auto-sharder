//! Kubernetes Pod mapping behind a replaceable raw Pod source.

use std::fmt;

use auto_sharder_core::{
    IdentifierError, ProviderKind, ResourceCapacity, ResourceDescriptor, ResourceId, ResourceState,
    RoutingAddress, TargetId,
};
use auto_sharder_resource::{ResourceEvent, ResourceProvider, ResourceWatchBatch, WatchCursor};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PodPhase {
    Pending,
    Running,
    Succeeded,
    Failed,
    Unknown,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PodSnapshot {
    pub uid: String,
    pub routing: Option<RoutingAddress>,
    pub phase: PodPhase,
    pub ready: bool,
    pub draining: bool,
    pub deleting: bool,
    pub capacity: ResourceCapacity,
}

#[derive(Clone, Debug, PartialEq)]
pub enum PodEvent {
    Applied(PodSnapshot),
    Deleted { uid: String },
}

#[derive(Clone, Debug, PartialEq)]
pub struct PodWatchBatch {
    pub cursor: String,
    pub events: Vec<PodEvent>,
}

/// Raw Kubernetes access boundary. A later runtime can back this with `kube`.
pub trait KubernetesPodSource {
    type Error: std::error::Error + Send + Sync + 'static;

    fn list_pods(&self, target: &TargetId) -> Result<Vec<PodSnapshot>, Self::Error>;

    fn watch_pods(
        &mut self,
        target: &TargetId,
        after: Option<&str>,
    ) -> Result<PodWatchBatch, Self::Error>;
}

#[derive(Clone, Debug)]
pub struct KubernetesPodProvider<S> {
    source: S,
}

impl<S> KubernetesPodProvider<S> {
    pub const fn new(source: S) -> Self {
        Self { source }
    }

    pub fn into_source(self) -> S {
        self.source
    }
}

impl<S> ResourceProvider for KubernetesPodProvider<S>
where
    S: KubernetesPodSource,
{
    type Error = KubernetesProviderError<S::Error>;

    fn list_resources(&self, target: &TargetId) -> Result<Vec<ResourceDescriptor>, Self::Error> {
        self.source
            .list_pods(target)
            .map_err(KubernetesProviderError::Source)?
            .into_iter()
            .map(map_pod)
            .collect()
    }

    fn watch_resources(
        &mut self,
        target: &TargetId,
        after: Option<&WatchCursor>,
    ) -> Result<ResourceWatchBatch, Self::Error> {
        let batch = self
            .source
            .watch_pods(target, after.map(WatchCursor::as_str))
            .map_err(KubernetesProviderError::Source)?;
        let events = batch
            .events
            .into_iter()
            .map(|event| match event {
                PodEvent::Applied(pod) => map_pod(pod).map(ResourceEvent::Upsert),
                PodEvent::Deleted { uid } => ResourceId::new(uid)
                    .map(ResourceEvent::Removed)
                    .map_err(KubernetesProviderError::InvalidResourceId),
            })
            .collect::<Result<_, _>>()?;
        Ok(ResourceWatchBatch {
            cursor: WatchCursor::new(batch.cursor),
            events,
        })
    }

    fn resolve(
        &self,
        target: &TargetId,
        resource: &ResourceId,
    ) -> Result<Option<RoutingAddress>, Self::Error> {
        Ok(self
            .list_resources(target)?
            .into_iter()
            .find(|descriptor| &descriptor.id == resource)
            .map(|descriptor| descriptor.routing)
            .filter(RoutingAddress::is_routable))
    }
}

fn map_pod<E>(pod: PodSnapshot) -> Result<ResourceDescriptor, KubernetesProviderError<E>> {
    let has_routing = pod
        .routing
        .as_ref()
        .is_some_and(RoutingAddress::is_routable);
    let state = match pod.phase {
        PodPhase::Pending | PodPhase::Unknown => ResourceState::Initializing,
        PodPhase::Running if pod.deleting || pod.draining => ResourceState::Draining,
        PodPhase::Running if !pod.ready => ResourceState::Unhealthy,
        PodPhase::Running if !has_routing => ResourceState::Initializing,
        PodPhase::Running => ResourceState::Healthy,
        PodPhase::Succeeded | PodPhase::Failed => ResourceState::Unhealthy,
    };
    Ok(ResourceDescriptor {
        id: ResourceId::new(pod.uid).map_err(KubernetesProviderError::InvalidResourceId)?,
        provider: ProviderKind::KUBERNETES_POD,
        routing: pod.routing.unwrap_or(RoutingAddress::UNAVAILABLE),
        state,
        capacity: pod.capacity,
    })
}

#[derive(Debug)]
pub enum KubernetesProviderError<E> {
    Source(E),
    InvalidResourceId(IdentifierError),
}

impl<E: fmt::Display> fmt::Display for KubernetesProviderError<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Source(error) => write!(formatter, "Kubernetes Pod source failed: {error}"),
            Self::InvalidResourceId(error) => {
                write!(formatter, "invalid Kubernetes Pod UID: {error}")
            }
        }
    }
}

impl<E> std::error::Error for KubernetesProviderError<E>
where
    E: std::error::Error + 'static,
{
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Source(error) => Some(error),
            Self::InvalidResourceId(error) => Some(error),
        }
    }
}
