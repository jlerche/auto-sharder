use std::{collections::BTreeMap, fmt};

use crate::{ResourceId, SliceKey, SliceRange};

/// A finite, non-negative amount of offered or measured work.
#[derive(Clone, Copy, Debug, Default, PartialEq, PartialOrd)]
pub struct Load(f64);

impl Load {
    pub const ZERO: Self = Self(0.0);

    pub fn new(value: f64) -> Result<Self, LoadError> {
        if !value.is_finite() || value < 0.0 {
            return Err(LoadError::InvalidLoad(value));
        }
        Ok(Self(value))
    }

    pub const fn get(self) -> f64 {
        self.0
    }

    pub fn checked_add(self, right: Self) -> Result<Self, LoadError> {
        Self::new(self.0 + right.0)
    }

    pub fn checked_scale(self, factor: f64) -> Result<Self, LoadError> {
        Self::new(self.0 * factor)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SliceLoad {
    pub range: SliceRange,
    pub measured: Load,
    /// Includes work rejected or throttled before it was served.
    pub offered: Load,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ResourceLoad {
    pub resource_id: ResourceId,
    pub measured: Load,
    pub offered: Load,
}

#[derive(Clone, Debug, PartialEq)]
pub struct KeyLoadSample {
    pub key: SliceKey,
    pub measured: Load,
    pub offered: Load,
}

/// One logical reporting window. Time boundaries are supplied by the runtime.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LoadReport {
    pub slices: Vec<SliceLoad>,
    pub resources: Vec<ResourceLoad>,
    pub sampled_keys: Vec<KeyLoadSample>,
}

/// Configuration inputs consumed by balancing policy.
#[derive(Clone, Debug, PartialEq)]
pub struct BalancingHints {
    pub max_load_hint: Option<Load>,
    pub imbalance_tolerance: f64,
    pub min_replicas: usize,
    pub max_replicas: usize,
    pub uniform_load_reservation: Option<Load>,
    pub churn_budget_fraction: f64,
}

impl BalancingHints {
    pub fn validate(&self) -> Result<(), LoadError> {
        if !self.imbalance_tolerance.is_finite() || self.imbalance_tolerance < 0.0 {
            return Err(LoadError::InvalidImbalanceTolerance(
                self.imbalance_tolerance,
            ));
        }
        if self.min_replicas == 0 || self.min_replicas > self.max_replicas {
            return Err(LoadError::InvalidReplicaBounds {
                minimum: self.min_replicas,
                maximum: self.max_replicas,
            });
        }
        if !self.churn_budget_fraction.is_finite()
            || !(0.0..=1.0).contains(&self.churn_budget_fraction)
        {
            return Err(LoadError::InvalidChurnBudget(self.churn_budget_fraction));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct CapacityHints {
    pub cpu_cores: Option<f64>,
    pub memory_bytes: Option<u64>,
    pub request_rate: Option<Load>,
    pub custom: BTreeMap<String, Load>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum LoadError {
    InvalidLoad(f64),
    InvalidImbalanceTolerance(f64),
    InvalidReplicaBounds { minimum: usize, maximum: usize },
    InvalidChurnBudget(f64),
}

impl fmt::Display for LoadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLoad(value) => write!(
                formatter,
                "load must be finite and non-negative, got {value}"
            ),
            Self::InvalidImbalanceTolerance(value) => write!(
                formatter,
                "imbalance tolerance must be finite and non-negative, got {value}"
            ),
            Self::InvalidReplicaBounds { minimum, maximum } => write!(
                formatter,
                "replica bounds require 1 <= minimum <= maximum, got {minimum}..={maximum}"
            ),
            Self::InvalidChurnBudget(value) => {
                write!(formatter, "churn budget must be in 0..=1, got {value}")
            }
        }
    }
}

impl std::error::Error for LoadError {}

#[cfg(test)]
mod tests {
    use super::*;

    fn hints() -> BalancingHints {
        BalancingHints {
            max_load_hint: Some(Load::new(100.0).unwrap()),
            imbalance_tolerance: 0.1,
            min_replicas: 1,
            max_replicas: 3,
            uniform_load_reservation: None,
            churn_budget_fraction: 0.2,
        }
    }

    #[test]
    fn load_rejects_non_finite_and_negative_values() {
        assert_eq!(Load::new(0.0).unwrap(), Load::ZERO);
        assert_eq!(
            Load::new(2.0)
                .unwrap()
                .checked_add(Load::new(3.0).unwrap())
                .unwrap()
                .get(),
            5.0
        );
        assert!(
            Load::new(f64::MAX)
                .unwrap()
                .checked_add(Load::new(f64::MAX).unwrap())
                .is_err()
        );
        assert_eq!(
            Load::new(8.0).unwrap().checked_scale(0.25).unwrap().get(),
            2.0
        );
        assert!(Load::new(1.0).unwrap().checked_scale(-1.0).is_err());
        for invalid in [-1.0, f64::NAN, f64::INFINITY] {
            assert!(matches!(Load::new(invalid), Err(LoadError::InvalidLoad(_))));
        }
    }

    #[test]
    fn balancing_hints_validate_all_bounds() {
        assert_eq!(hints().validate(), Ok(()));

        let mut invalid = hints();
        invalid.imbalance_tolerance = f64::NAN;
        assert!(matches!(
            invalid.validate(),
            Err(LoadError::InvalidImbalanceTolerance(_))
        ));
        invalid = hints();
        invalid.min_replicas = 4;
        assert!(matches!(
            invalid.validate(),
            Err(LoadError::InvalidReplicaBounds { .. })
        ));
        invalid = hints();
        invalid.churn_budget_fraction = 1.1;
        assert!(matches!(
            invalid.validate(),
            Err(LoadError::InvalidChurnBudget(_))
        ));
    }
}
