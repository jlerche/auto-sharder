//! Replaceable resource discovery and lifecycle interfaces.

use std::{collections::BTreeMap, fmt};

use auto_sharder_core::{ResourceDescriptor, ResourceId, RoutingAddress, TargetId};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WatchCursor(String);

impl WatchCursor {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum ResourceEvent {
    Upsert(ResourceDescriptor),
    Removed(ResourceId),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ResourceWatchBatch {
    pub cursor: WatchCursor,
    pub events: Vec<ResourceEvent>,
}

/// Lists and incrementally watches the resources belonging to a Target.
///
/// Watch calls are finite and cursor-based so runtimes can poll synchronously
/// or adapt the contract to an asynchronous stream.
pub trait ResourceProvider {
    type Error: std::error::Error + Send + Sync + 'static;

    fn list_resources(&self, target: &TargetId) -> Result<Vec<ResourceDescriptor>, Self::Error>;

    fn watch_resources(
        &mut self,
        target: &TargetId,
        after: Option<&WatchCursor>,
    ) -> Result<ResourceWatchBatch, Self::Error>;

    fn resolve(
        &self,
        target: &TargetId,
        resource: &ResourceId,
    ) -> Result<Option<RoutingAddress>, Self::Error>;
}

/// Deterministic in-memory provider for policy and runtime tests.
#[derive(Clone, Debug, Default)]
pub struct FakeResourceProvider {
    resources: BTreeMap<TargetId, Vec<ResourceDescriptor>>,
    batches: BTreeMap<TargetId, Vec<ResourceWatchBatch>>,
}

impl FakeResourceProvider {
    pub fn set_resources(&mut self, target: TargetId, resources: Vec<ResourceDescriptor>) {
        self.resources.insert(target, resources);
    }

    pub fn push_watch_batch(&mut self, target: TargetId, batch: ResourceWatchBatch) {
        self.batches.entry(target).or_default().push(batch);
    }
}

impl ResourceProvider for FakeResourceProvider {
    type Error = FakeProviderError;

    fn list_resources(&self, target: &TargetId) -> Result<Vec<ResourceDescriptor>, Self::Error> {
        self.resources
            .get(target)
            .cloned()
            .ok_or_else(|| FakeProviderError::UnknownTarget(target.clone()))
    }

    fn watch_resources(
        &mut self,
        target: &TargetId,
        after: Option<&WatchCursor>,
    ) -> Result<ResourceWatchBatch, Self::Error> {
        let batches = self
            .batches
            .get_mut(target)
            .ok_or_else(|| FakeProviderError::UnknownTarget(target.clone()))?;
        let index = match after {
            Some(cursor) => batches
                .iter()
                .position(|batch| &batch.cursor == cursor)
                .map(|index| index + 1)
                .ok_or_else(|| FakeProviderError::UnknownCursor {
                    target: target.clone(),
                    cursor: cursor.clone(),
                })?,
            None => 0,
        };
        batches
            .get(index)
            .cloned()
            .ok_or_else(|| FakeProviderError::NoWatchBatch(target.clone()))
    }

    fn resolve(
        &self,
        target: &TargetId,
        resource: &ResourceId,
    ) -> Result<Option<RoutingAddress>, Self::Error> {
        Ok(self
            .resources
            .get(target)
            .ok_or_else(|| FakeProviderError::UnknownTarget(target.clone()))?
            .iter()
            .find(|descriptor| &descriptor.id == resource)
            .map(|descriptor| descriptor.routing.clone())
            .filter(RoutingAddress::is_routable))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FakeProviderError {
    UnknownTarget(TargetId),
    UnknownCursor {
        target: TargetId,
        cursor: WatchCursor,
    },
    NoWatchBatch(TargetId),
}

impl fmt::Display for FakeProviderError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownTarget(target) => write!(formatter, "unknown target {target}"),
            Self::UnknownCursor { target, cursor } => write!(
                formatter,
                "unknown watch cursor {} for target {target}",
                cursor.as_str()
            ),
            Self::NoWatchBatch(target) => {
                write!(formatter, "no watch batch available for {target}")
            }
        }
    }
}

impl std::error::Error for FakeProviderError {}
