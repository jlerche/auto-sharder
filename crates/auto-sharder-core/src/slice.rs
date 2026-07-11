use std::collections::BTreeMap;

use crate::{Load, ResourceId, SliceRange};

/// A contiguous keyspace interval and its current replica set.
#[derive(Clone, Debug, PartialEq)]
pub struct Slice {
    range: SliceRange,
    assigned_resources: Vec<ResourceId>,
    load: Load,
    metadata: BTreeMap<String, String>,
}

impl Slice {
    pub fn new(
        range: SliceRange,
        assigned_resources: Vec<ResourceId>,
        load: Load,
        metadata: BTreeMap<String, String>,
    ) -> Self {
        Self {
            range,
            assigned_resources,
            load,
            metadata,
        }
    }

    pub const fn range(&self) -> SliceRange {
        self.range
    }

    pub fn assigned_resources(&self) -> &[ResourceId] {
        &self.assigned_resources
    }

    pub fn assigned_resources_mut(&mut self) -> &mut Vec<ResourceId> {
        &mut self.assigned_resources
    }

    pub fn replica_count(&self) -> usize {
        self.assigned_resources.len()
    }

    pub const fn load(&self) -> Load {
        self.load
    }

    pub fn set_load(&mut self, load: Load) {
        self.load = load;
    }

    pub fn metadata(&self) -> &BTreeMap<String, String> {
        &self.metadata
    }

    pub fn is_hot(&self, hints: SlicePolicyHints) -> bool {
        self.load >= hints.hot_load_threshold
    }

    pub fn is_cold(&self, hints: SlicePolicyHints) -> bool {
        self.load <= hints.cold_load_threshold
    }

    pub fn is_merge_candidate(&self, hints: SlicePolicyHints) -> bool {
        self.is_cold(hints) && self.range.keyspace_fraction() <= hints.max_merge_fraction
    }
}

/// Explicit policy inputs for classifying a slice.
///
/// Classification is intentionally not global state; each reconciliation can
/// supply the thresholds appropriate for its target.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SlicePolicyHints {
    pub hot_load_threshold: Load,
    pub cold_load_threshold: Load,
    pub max_merge_fraction: f64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SliceKey;

    #[test]
    fn replica_and_policy_helpers_use_explicit_inputs() {
        let resource = ResourceId::new("pod-1").unwrap();
        let mut slice = Slice::new(
            SliceRange::new(SliceKey::MIN, 10).unwrap(),
            vec![resource.clone()],
            Load::new(2.0).unwrap(),
            BTreeMap::from([("zone".to_owned(), "a".to_owned())]),
        );
        let hints = SlicePolicyHints {
            hot_load_threshold: Load::new(10.0).unwrap(),
            cold_load_threshold: Load::new(3.0).unwrap(),
            max_merge_fraction: 0.5,
        };

        assert_eq!(slice.replica_count(), 1);
        assert_eq!(slice.assigned_resources(), &[resource]);
        assert!(slice.is_cold(hints));
        assert!(!slice.is_hot(hints));
        assert!(slice.is_merge_candidate(hints));
        assert_eq!(slice.metadata()["zone"], "a");

        slice.set_load(Load::new(12.0).unwrap());
        assert!(slice.is_hot(hints));
        assert!(!slice.is_cold(hints));
        slice
            .assigned_resources_mut()
            .push(ResourceId::new("pod-2").unwrap());
        assert_eq!(slice.replica_count(), 2);
    }
}
