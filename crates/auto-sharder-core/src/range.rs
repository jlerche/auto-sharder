use std::fmt;

/// The exclusive upper bound of the complete `u64` keyspace.
pub const KEYSPACE_END: u128 = u64::MAX as u128 + 1;

/// A point in the ordered auto-sharder keyspace.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SliceKey(u64);

impl SliceKey {
    pub const MIN: Self = Self(u64::MIN);
    pub const MAX: Self = Self(u64::MAX);

    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    /// Maps arbitrary bytes into the keyspace using BLAKE3.
    ///
    /// The mapping is the first eight digest bytes interpreted as a big-endian
    /// `u64`. This definition is part of the client/server compatibility
    /// contract and must not be changed in place.
    pub fn hash_bytes(value: impl AsRef<[u8]>) -> Self {
        let digest = blake3::hash(value.as_ref());
        let mut key = [0_u8; 8];
        key.copy_from_slice(&digest.as_bytes()[..8]);
        Self(u64::from_be_bytes(key))
    }

    pub fn hash_str(value: impl AsRef<str>) -> Self {
        Self::hash_bytes(value.as_ref().as_bytes())
    }
}

impl From<u64> for SliceKey {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl From<SliceKey> for u64 {
    fn from(value: SliceKey) -> Self {
        value.0
    }
}

impl fmt::Display for SliceKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// A non-empty half-open interval `[start, end)` in the `u64` keyspace.
///
/// `end` is stored as `u128` so the exclusive full-keyspace sentinel `2^64`
/// is representable without making `u64::MAX` a special inclusive endpoint.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct SliceRange {
    start: SliceKey,
    end: u128,
}

impl SliceRange {
    pub fn new(start: SliceKey, end: u128) -> Result<Self, SliceRangeError> {
        let start_value = start.get() as u128;
        if end > KEYSPACE_END {
            return Err(SliceRangeError::EndOutsideKeyspace { end });
        }
        if start_value >= end {
            return Err(SliceRangeError::EmptyOrReversed {
                start: start.get(),
                end,
            });
        }
        Ok(Self { start, end })
    }

    pub const fn full() -> Self {
        Self {
            start: SliceKey::MIN,
            end: KEYSPACE_END,
        }
    }

    pub const fn start(self) -> SliceKey {
        self.start
    }

    pub const fn end(self) -> u128 {
        self.end
    }

    pub const fn is_full(self) -> bool {
        self.start.get() == u64::MIN && self.end == KEYSPACE_END
    }

    pub fn contains(self, key: SliceKey) -> bool {
        self.start <= key && (key.get() as u128) < self.end
    }

    pub fn overlaps(self, other: Self) -> bool {
        (self.start.get() as u128) < other.end && (other.start.get() as u128) < self.end
    }

    pub fn is_adjacent_to(self, other: Self) -> bool {
        self.end == other.start.get() as u128 || other.end == self.start.get() as u128
    }

    pub fn split_at(self, point: SliceKey) -> Result<(Self, Self), SliceRangeError> {
        let point_value = point.get() as u128;
        if point_value <= self.start.get() as u128 || point_value >= self.end {
            return Err(SliceRangeError::SplitPointNotInterior {
                point: point.get(),
                range: self,
            });
        }

        Ok((
            Self {
                start: self.start,
                end: point_value,
            },
            Self {
                start: point,
                end: self.end,
            },
        ))
    }

    pub fn merge(self, other: Self) -> Result<Self, SliceRangeError> {
        if !self.is_adjacent_to(other) {
            return Err(SliceRangeError::NotAdjacent {
                left: self,
                right: other,
            });
        }

        let start = self.start.min(other.start);
        let end = self.end.max(other.end);
        Ok(Self { start, end })
    }

    pub fn size(self) -> u128 {
        self.end - self.start.get() as u128
    }

    pub fn keyspace_fraction(self) -> f64 {
        self.size() as f64 / KEYSPACE_END as f64
    }
}

impl Ord for SliceRange {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.start, self.end).cmp(&(other.start, other.end))
    }
}

impl PartialOrd for SliceRange {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for SliceRange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "[{}, {})", self.start, self.end)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SliceRangeError {
    EndOutsideKeyspace { end: u128 },
    EmptyOrReversed { start: u64, end: u128 },
    SplitPointNotInterior { point: u64, range: SliceRange },
    NotAdjacent { left: SliceRange, right: SliceRange },
}

impl fmt::Display for SliceRangeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EndOutsideKeyspace { end } => {
                write!(
                    formatter,
                    "range end {end} exceeds keyspace end {KEYSPACE_END}"
                )
            }
            Self::EmptyOrReversed { start, end } => {
                write!(formatter, "range [{start}, {end}) is empty or reversed")
            }
            Self::SplitPointNotInterior { point, range } => {
                write!(formatter, "split point {point} is not inside range {range}")
            }
            Self::NotAdjacent { left, right } => {
                write!(formatter, "ranges {left} and {right} are not adjacent")
            }
        }
    }
}

impl std::error::Error for SliceRangeError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashing_is_deterministic_and_domain_separates_values() {
        assert_eq!(
            SliceKey::hash_str("customer-42"),
            SliceKey::hash_str("customer-42")
        );
        assert_ne!(
            SliceKey::hash_str("customer-42"),
            SliceKey::hash_str("customer-43")
        );
        assert_eq!(
            SliceKey::hash_str("customer-42"),
            SliceKey::hash_bytes(b"customer-42")
        );
        assert_eq!(
            SliceKey::hash_str("customer-42").get(),
            6_313_309_990_406_928_082
        );
    }

    #[test]
    fn full_range_includes_both_keyspace_edges() {
        let range = SliceRange::full();
        assert!(range.is_full());
        assert!(range.contains(SliceKey::MIN));
        assert!(range.contains(SliceKey::MAX));
        assert_eq!(range.size(), KEYSPACE_END);
        assert_eq!(range.keyspace_fraction(), 1.0);
    }

    #[test]
    fn validates_bounds() {
        assert!(matches!(
            SliceRange::new(SliceKey::MIN, KEYSPACE_END + 1),
            Err(SliceRangeError::EndOutsideKeyspace { .. })
        ));
        assert!(matches!(
            SliceRange::new(SliceKey::new(2), 2),
            Err(SliceRangeError::EmptyOrReversed { .. })
        ));
    }

    #[test]
    fn overlap_and_adjacency_use_half_open_semantics() {
        let left = SliceRange::new(0.into(), 10).unwrap();
        let adjacent = SliceRange::new(10.into(), 20).unwrap();
        let overlapping = SliceRange::new(9.into(), 12).unwrap();
        assert!(!left.overlaps(adjacent));
        assert!(left.is_adjacent_to(adjacent));
        assert!(left.overlaps(overlapping));
        assert!(!left.is_adjacent_to(overlapping));
    }

    #[test]
    fn split_and_merge_round_trip() {
        let whole = SliceRange::new(5.into(), 25).unwrap();
        let (left, right) = whole.split_at(10.into()).unwrap();
        assert_eq!(left, SliceRange::new(5.into(), 10).unwrap());
        assert_eq!(right, SliceRange::new(10.into(), 25).unwrap());
        assert_eq!(right.merge(left).unwrap(), whole);
    }

    #[test]
    fn rejects_invalid_split_and_merge() {
        let range = SliceRange::new(5.into(), 25).unwrap();
        assert!(matches!(
            range.split_at(5.into()),
            Err(SliceRangeError::SplitPointNotInterior { .. })
        ));
        assert!(matches!(
            range.merge(SliceRange::new(30.into(), 40).unwrap()),
            Err(SliceRangeError::NotAdjacent { .. })
        ));
    }

    #[test]
    fn formatting_and_conversions_are_stable() {
        let key = SliceKey::new(7);
        assert_eq!(u64::from(key), 7);
        assert_eq!(key.to_string(), "7");
        assert_eq!(SliceRange::new(key, 9).unwrap().to_string(), "[7, 9)");
    }
}
