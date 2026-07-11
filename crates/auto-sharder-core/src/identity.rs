use std::{fmt, sync::Arc};

/// A validated target name.
///
/// Target names use a DNS-like lowercase form so they remain safe and stable
/// in logs, URLs, and Kubernetes labels.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct TargetId(Arc<str>);

impl TargetId {
    pub fn new(value: impl AsRef<str>) -> Result<Self, IdentifierError> {
        let value = value.as_ref();
        if value.is_empty() || value.len() > 253 {
            return Err(IdentifierError::InvalidLength {
                kind: "target",
                length: value.len(),
                maximum: 253,
            });
        }
        let bytes = value.as_bytes();
        let valid_edge = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
        let valid_labels = value.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && valid_edge(label.as_bytes()[0])
                && valid_edge(label.as_bytes()[label.len() - 1])
        });
        if !valid_labels
            || !bytes.iter().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'.')
            })
        {
            return Err(IdentifierError::InvalidCharacters {
                kind: "target",
                value: value.to_owned(),
            });
        }
        Ok(Self(Arc::from(value)))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TargetId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// A provider-stable resource identity, distinct from its routing address.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ResourceId(Arc<str>);

impl ResourceId {
    pub fn new(value: impl AsRef<str>) -> Result<Self, IdentifierError> {
        let value = value.as_ref();
        if value.is_empty() || value.len() > 512 {
            return Err(IdentifierError::InvalidLength {
                kind: "resource",
                length: value.len(),
                maximum: 512,
            });
        }
        if !value
            .chars()
            .all(|character| !character.is_control() && !character.is_whitespace())
        {
            return Err(IdentifierError::InvalidCharacters {
                kind: "resource",
                value: value.to_owned(),
            });
        }
        Ok(Self(Arc::from(value)))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ResourceId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IdentifierError {
    InvalidLength {
        kind: &'static str,
        length: usize,
        maximum: usize,
    },
    InvalidCharacters {
        kind: &'static str,
        value: String,
    },
}

impl fmt::Display for IdentifierError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLength {
                kind,
                length,
                maximum,
            } => write!(
                formatter,
                "{kind} identifier length {length} is outside 1..={maximum}"
            ),
            Self::InvalidCharacters { kind, value } => {
                write!(
                    formatter,
                    "{kind} identifier {value:?} contains invalid characters"
                )
            }
        }
    }
}

impl std::error::Error for IdentifierError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn target_ids_are_dns_like() {
        let id = TargetId::new("payments.us-west").unwrap();
        assert_eq!(id.as_str(), "payments.us-west");
        assert_eq!(id.to_string(), "payments.us-west");
        for invalid in [
            "",
            "Uppercase",
            "-leading",
            "trailing-",
            "with/slash",
            "empty..label",
            "bad.-label",
        ] {
            assert!(TargetId::new(invalid).is_err(), "accepted {invalid:?}");
        }
        assert!(TargetId::new(format!("{}.valid", "a".repeat(64))).is_err());
        assert!(TargetId::new("a".repeat(254)).is_err());
    }

    #[test]
    fn resource_ids_support_provider_namespaces_but_reject_log_injection() {
        let id = ResourceId::new("k8s://cluster-a/uid_123").unwrap();
        assert_eq!(id.as_str(), "k8s://cluster-a/uid_123");
        assert_eq!(id.to_string(), "k8s://cluster-a/uid_123");
        assert!(ResourceId::new("").is_err());
        assert!(ResourceId::new("pod uid").is_err());
        assert!(ResourceId::new("pod\nuid").is_err());
        assert!(ResourceId::new("x".repeat(513)).is_err());
    }
}
