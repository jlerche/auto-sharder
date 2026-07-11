use std::{fmt, net::SocketAddr, sync::Arc};

use crate::{CapacityHints, Load, ResourceId};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ProviderKind(ProviderKindValue);

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
enum ProviderKindValue {
    KubernetesPod,
    Other(Arc<str>),
}

impl ProviderKind {
    pub const KUBERNETES_POD: Self = Self(ProviderKindValue::KubernetesPod);

    pub fn other(name: impl AsRef<str>) -> Result<Self, ProviderKindError> {
        let name = name.as_ref();
        if name == Self::KUBERNETES_POD.name() {
            return Err(ProviderKindError::ReservedName(name.to_owned()));
        }
        if name.is_empty()
            || name
                .chars()
                .any(|character| character.is_whitespace() || character.is_control())
        {
            return Err(ProviderKindError::InvalidName(name.to_owned()));
        }
        Ok(Self(ProviderKindValue::Other(Arc::from(name))))
    }

    pub fn name(&self) -> &str {
        match &self.0 {
            ProviderKindValue::KubernetesPod => "kubernetes-pod",
            ProviderKindValue::Other(name) => name,
        }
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
    /// Returns whether this lifecycle state can accept assignments.
    ///
    /// Call [`ResourceDescriptor::is_eligible`] when routing availability must
    /// also be considered.
    pub const fn is_eligible(self) -> bool {
        matches!(self, Self::Healthy)
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct RoutingAddress(RoutingAddressValue);

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
enum RoutingAddressValue {
    /// Resource is known but is not routable yet (for example, a Pending Pod).
    Unavailable,
    Socket(SocketAddr),
    Dns {
        host: Arc<str>,
        port: u16,
    },
}

impl RoutingAddress {
    pub const UNAVAILABLE: Self = Self(RoutingAddressValue::Unavailable);

    pub fn socket(address: SocketAddr) -> Result<Self, RoutingAddressError> {
        if address.port() == 0 {
            return Err(RoutingAddressError::InvalidPort);
        }
        Ok(Self(RoutingAddressValue::Socket(address)))
    }

    pub fn dns(host: impl AsRef<str>, port: u16) -> Result<Self, RoutingAddressError> {
        let host = host.as_ref();
        if !is_valid_dns_host(host) {
            return Err(RoutingAddressError::InvalidDnsHost(host.to_owned()));
        }
        if port == 0 {
            return Err(RoutingAddressError::InvalidPort);
        }
        Ok(Self(RoutingAddressValue::Dns {
            host: Arc::from(host),
            port,
        }))
    }

    pub const fn is_routable(&self) -> bool {
        !matches!(&self.0, RoutingAddressValue::Unavailable)
    }

    pub const fn socket_addr(&self) -> Option<SocketAddr> {
        match &self.0 {
            RoutingAddressValue::Socket(address) => Some(*address),
            RoutingAddressValue::Unavailable | RoutingAddressValue::Dns { .. } => None,
        }
    }

    pub fn dns_parts(&self) -> Option<(&str, u16)> {
        match &self.0 {
            RoutingAddressValue::Dns { host, port } => Some((host, *port)),
            RoutingAddressValue::Unavailable | RoutingAddressValue::Socket(_) => None,
        }
    }
}

fn is_valid_dns_host(host: &str) -> bool {
    let host_without_root = host.strip_suffix('.').unwrap_or(host);
    !host_without_root.is_empty()
        && host.len() <= 253
        && host_without_root.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label.is_ascii()
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
                && label
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_alphanumeric)
                && label
                    .as_bytes()
                    .last()
                    .is_some_and(u8::is_ascii_alphanumeric)
        })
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

impl ResourceDescriptor {
    /// Returns whether policy may assign new work to this resource.
    pub fn is_eligible(&self) -> bool {
        self.state.is_eligible() && self.routing.is_routable()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum ResourceCapacityError {
    InvalidMultiplier(f64),
    InvalidCpuHint(f64),
    InvalidMaxLoadHint,
    CombinedCapacityOverflow,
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
        }
    }
}

impl std::error::Error for ResourceCapacityError {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProviderKindError {
    InvalidName(String),
    ReservedName(String),
}

impl fmt::Display for ProviderKindError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidName(name) => write!(
                formatter,
                "provider kind {name:?} is empty or contains whitespace"
            ),
            Self::ReservedName(name) => write!(
                formatter,
                "provider kind {name:?} is reserved; use its built-in value"
            ),
        }
    }
}

impl std::error::Error for ProviderKindError {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RoutingAddressError {
    InvalidDnsHost(String),
    InvalidPort,
}

impl fmt::Display for RoutingAddressError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidDnsHost(host) => {
                write!(formatter, "routing host {host:?} is not a valid DNS name")
            }
            Self::InvalidPort => write!(formatter, "routing port must be non-zero"),
        }
    }
}

impl std::error::Error for RoutingAddressError {}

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
        assert_eq!(ProviderKind::KUBERNETES_POD.name(), "kubernetes-pod");
        assert_eq!(
            ProviderKind::other("virtual-machine").unwrap().name(),
            "virtual-machine"
        );
        assert!(ProviderKind::other("bad provider").is_err());
        assert!(matches!(
            ProviderKind::other("kubernetes-pod"),
            Err(ProviderKindError::ReservedName(_))
        ));
        let dns = RoutingAddress::dns("pod.namespace.svc", 8080).unwrap();
        assert_eq!(dns.dns_parts(), Some(("pod.namespace.svc", 8080)));
        assert!(RoutingAddress::dns("", 8080).is_err());
        assert!(RoutingAddress::dns("not/a/host", 8080).is_err());
        assert!(RoutingAddress::dns("-leading.example", 8080).is_err());
        assert!(RoutingAddress::dns("trailing-.example", 8080).is_err());
        assert!(RoutingAddress::dns(format!("{}.example", "a".repeat(64)), 8080).is_err());
        assert!(RoutingAddress::dns("pod.namespace.svc.", 8080).is_ok());
        assert!(RoutingAddress::dns("pod.namespace.svc", 0).is_err());
        assert!(!RoutingAddress::UNAVAILABLE.is_routable());
        assert!(RoutingAddress::socket("127.0.0.1:0".parse().unwrap()).is_err());
        let socket = RoutingAddress::socket("127.0.0.1:8080".parse().unwrap()).unwrap();
        assert!(socket.is_routable());
        assert_eq!(
            socket.socket_addr(),
            Some("127.0.0.1:8080".parse().unwrap())
        );
        assert_eq!(socket.dns_parts(), None);
    }

    #[test]
    fn descriptor_eligibility_requires_health_and_routing() {
        let mut descriptor = ResourceDescriptor {
            id: ResourceId::new("pod-a").unwrap(),
            provider: ProviderKind::KUBERNETES_POD,
            routing: RoutingAddress::UNAVAILABLE,
            state: ResourceState::Healthy,
            capacity: ResourceCapacity::unit(),
        };
        assert!(!descriptor.is_eligible());
        descriptor.routing = RoutingAddress::dns("pod-a.pods", 8080).unwrap();
        assert!(descriptor.is_eligible());
        descriptor.state = ResourceState::Draining;
        assert!(!descriptor.is_eligible());
    }
}
