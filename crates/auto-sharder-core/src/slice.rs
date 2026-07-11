use std::{collections::BTreeMap, fmt};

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
    /// Creates a slice and canonicalizes its replica set by resource identity.
    ///
    /// Duplicate identities remain present so assignment validation can report
    /// them as an input error.
    pub fn new(
        range: SliceRange,
        mut assigned_resources: Vec<ResourceId>,
        load: Load,
        metadata: BTreeMap<String, String>,
    ) -> Self {
        assigned_resources.sort();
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
    hot_load_threshold: Load,
    cold_load_threshold: Load,
    max_merge_fraction: f64,
}

impl SlicePolicyHints {
    pub fn new(
        hot_load_threshold: Load,
        cold_load_threshold: Load,
        max_merge_fraction: f64,
    ) -> Result<Self, SlicePolicyHintsError> {
        if cold_load_threshold >= hot_load_threshold {
            return Err(SlicePolicyHintsError::OverlappingLoadThresholds {
                cold: cold_load_threshold,
                hot: hot_load_threshold,
            });
        }
        if !max_merge_fraction.is_finite() || !(0.0..=1.0).contains(&max_merge_fraction) {
            return Err(SlicePolicyHintsError::InvalidMaxMergeFraction(
                max_merge_fraction,
            ));
        }
        Ok(Self {
            hot_load_threshold,
            cold_load_threshold,
            max_merge_fraction,
        })
    }

    pub const fn hot_load_threshold(self) -> Load {
        self.hot_load_threshold
    }

    pub const fn cold_load_threshold(self) -> Load {
        self.cold_load_threshold
    }

    pub const fn max_merge_fraction(self) -> f64 {
        self.max_merge_fraction
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum SlicePolicyHintsError {
    OverlappingLoadThresholds { cold: Load, hot: Load },
    InvalidMaxMergeFraction(f64),
}

impl fmt::Display for SlicePolicyHintsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OverlappingLoadThresholds { cold, hot } => write!(
                formatter,
                "cold load threshold {} must be less than hot load threshold {}",
                cold.get(),
                hot.get()
            ),
            Self::InvalidMaxMergeFraction(fraction) => write!(
                formatter,
                "maximum merge fraction must be finite and in 0..=1, got {fraction}"
            ),
        }
    }
}

impl std::error::Error for SlicePolicyHintsError {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SliceKey;

    #[test]
    fn replica_and_policy_helpers_use_explicit_inputs() {
        let resource = ResourceId::new("pod-1").unwrap();
        let mut slice = Slice::new(
            SliceRange::new(SliceKey::MIN, 10).unwrap(),
            vec![ResourceId::new("pod-2").unwrap(), resource.clone()],
            Load::new(2.0).unwrap(),
            BTreeMap::from([("zone".to_owned(), "a".to_owned())]),
        );
        let hints =
            SlicePolicyHints::new(Load::new(10.0).unwrap(), Load::new(3.0).unwrap(), 0.5).unwrap();

        assert_eq!(slice.replica_count(), 2);
        assert_eq!(
            slice.assigned_resources(),
            &[resource, ResourceId::new("pod-2").unwrap()]
        );
        assert_eq!(hints.hot_load_threshold().get(), 10.0);
        assert_eq!(hints.cold_load_threshold().get(), 3.0);
        assert_eq!(hints.max_merge_fraction(), 0.5);
        assert!(slice.is_cold(hints));
        assert!(!slice.is_hot(hints));
        assert!(slice.is_merge_candidate(hints));
        assert_eq!(slice.metadata()["zone"], "a");

        slice.set_load(Load::new(12.0).unwrap());
        assert!(slice.is_hot(hints));
        assert!(!slice.is_cold(hints));
    }

    #[test]
    fn policy_hints_reject_overlapping_thresholds_and_invalid_fractions() {
        let cold = Load::new(3.0).unwrap();
        let hot = Load::new(10.0).unwrap();
        assert!(matches!(
            SlicePolicyHints::new(cold, cold, 0.5),
            Err(SlicePolicyHintsError::OverlappingLoadThresholds { .. })
        ));
        for invalid in [-0.1, 1.1, f64::NAN] {
            assert!(matches!(
                SlicePolicyHints::new(hot, cold, invalid),
                Err(SlicePolicyHintsError::InvalidMaxMergeFraction(_))
            ));
        }
    }
}
