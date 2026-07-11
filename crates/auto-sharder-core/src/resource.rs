use std::{fmt, net::SocketAddr, sync::Arc};

use crate::{CapacityHints, Load, ResourceId};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum ProviderKind {
    KubernetesPod,
    Other(Arc<str>),
}

impl ProviderKind {
    pub fn other(name: impl AsRef<str>) -> Result<Self, ResourceCapacityError> {
        let name = name.as_ref();
        if name.is_empty()
            || name
                .chars()
                .any(|character| character.is_whitespace() || character.is_control())
        {
            return Err(ResourceCapacityError::InvalidProviderKind(name.to_owned()));
        }
        Ok(Self::Other(Arc::from(name)))
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ResourceState {
    Initializing,
    Healthy,
    Draining,
    Unhealthy,
    Removed,
}

impl ResourceState {
    pub const fn is_eligible(self) -> bool {
        matches!(self, Self::Healthy)
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum RoutingAddress {
    /// Resource is known but is not routable yet (for example, a Pending Pod).
    Unavailable,
    Socket(SocketAddr),
    Dns {
        host: Arc<str>,
        port: u16,
    },
}

impl RoutingAddress {
    pub fn dns(host: impl AsRef<str>, port: u16) -> Result<Self, ResourceCapacityError> {
        let host = host.as_ref();
        if host.is_empty()
            || host
                .chars()
                .any(|character| character.is_whitespace() || character.is_control())
        {
            return Err(ResourceCapacityError::InvalidRoutingHost(host.to_owned()));
        }
        Ok(Self::Dns {
            host: Arc::from(host),
            port,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ResourceCapacity {
    max_load_hint: Option<Load>,
    multiplier: f64,
    hints: CapacityHints,
}

impl ResourceCapacity {
    pub fn new(
        max_load_hint: Option<Load>,
        multiplier: f64,
        hints: CapacityHints,
    ) -> Result<Self, ResourceCapacityError> {
        if !multiplier.is_finite() || multiplier <= 0.0 {
            return Err(ResourceCapacityError::InvalidMultiplier(multiplier));
        }
        if hints
            .cpu_cores
            .is_some_and(|cpu| !cpu.is_finite() || cpu < 0.0)
        {
            return Err(ResourceCapacityError::InvalidCpuHint(
                hints.cpu_cores.unwrap_or_default(),
            ));
        }
        if max_load_hint.is_some_and(|load| load == Load::ZERO) {
            return Err(ResourceCapacityError::InvalidMaxLoadHint);
        }
        if max_load_hint.is_some_and(|load| !(load.get() * multiplier).is_finite()) {
            return Err(ResourceCapacityError::CombinedCapacityOverflow);
        }
        Ok(Self {
            max_load_hint,
            multiplier,
            hints,
        })
    }

    pub fn unit() -> Self {
        Self {
            max_load_hint: None,
            multiplier: 1.0,
            hints: CapacityHints::default(),
        }
    }

    pub const fn max_load_hint(&self) -> Option<Load> {
        self.max_load_hint
    }

    pub const fn multiplier(&self) -> f64 {
        self.multiplier
    }

    pub const fn hints(&self) -> &CapacityHints {
        &self.hints
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ResourceDescriptor {
    /// Provider-stable identity. Kubernetes providers must use the Pod UID,
    /// never Pod IP or DNS, for this field.
    pub id: ResourceId,
    pub provider: ProviderKind,
    /// Mutable connection metadata kept separate from identity.
    pub routing: RoutingAddress,
    pub state: ResourceState,
    pub capacity: ResourceCapacity,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ResourceCapacityError {
    InvalidMultiplier(f64),
    InvalidCpuHint(f64),
    InvalidMaxLoadHint,
    CombinedCapacityOverflow,
    InvalidProviderKind(String),
    InvalidRoutingHost(String),
}

impl fmt::Display for ResourceCapacityError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidMultiplier(value) => {
                write!(
                    formatter,
                    "capacity multiplier must be finite and positive, got {value}"
                )
            }
            Self::InvalidCpuHint(value) => {
                write!(
                    formatter,
                    "CPU hint must be finite and non-negative, got {value}"
                )
            }
            Self::InvalidMaxLoadHint => {
                write!(formatter, "maximum load hint must be positive when present")
            }
            Self::CombinedCapacityOverflow => {
                write!(
                    formatter,
                    "maximum load hint times multiplier must remain finite"
                )
            }
            Self::InvalidProviderKind(value) => {
                write!(
                    formatter,
                    "provider kind {value:?} is empty or contains whitespace"
                )
            }
            Self::InvalidRoutingHost(value) => {
                write!(
                    formatter,
                    "routing host {value:?} is empty or contains whitespace"
                )
            }
        }
    }
}

impl std::error::Error for ResourceCapacityError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_eligibility_is_explicit() {
        assert!(ResourceState::Healthy.is_eligible());
        for state in [
            ResourceState::Initializing,
            ResourceState::Draining,
            ResourceState::Unhealthy,
            ResourceState::Removed,
        ] {
            assert!(!state.is_eligible());
        }
    }

    #[test]
    fn capacity_validates_multiplier_and_cpu() {
        assert_eq!(ResourceCapacity::unit().multiplier(), 1.0);
        assert!(ResourceCapacity::new(None, 0.0, CapacityHints::default()).is_err());
        assert!(ResourceCapacity::new(None, f64::NAN, CapacityHints::default()).is_err());
        let hints = CapacityHints {
            cpu_cores: Some(-1.0),
            ..CapacityHints::default()
        };
        assert!(ResourceCapacity::new(None, 1.0, hints).is_err());
        assert!(ResourceCapacity::new(Some(Load::ZERO), 1.0, CapacityHints::default()).is_err());
        assert!(
            ResourceCapacity::new(
                Some(Load::new(f64::MAX).unwrap()),
                2.0,
                CapacityHints::default()
            )
            .is_err()
        );

        let capacity = ResourceCapacity::new(
            Some(Load::new(10.0).unwrap()),
            2.0,
            CapacityHints::default(),
        )
        .unwrap();
        assert_eq!(capacity.max_load_hint().unwrap().get(), 10.0);
        assert_eq!(capacity.hints(), &CapacityHints::default());
    }

    #[test]
    fn routing_and_provider_metadata_are_validated() {
        assert!(ProviderKind::other("virtual-machine").is_ok());
        assert!(ProviderKind::other("bad provider").is_err());
        assert!(RoutingAddress::dns("pod.namespace.svc", 8080).is_ok());
        assert!(RoutingAddress::dns("", 8080).is_err());
    }
}
