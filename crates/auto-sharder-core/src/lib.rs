//! Pure, deterministic domain types for auto-sharder.
//!
//! This crate deliberately contains no networking, runtime, Kubernetes, or
//! wall-clock dependencies. The same types can be used by control-plane and
//! data-plane components.

mod assignment;
mod identity;
mod load;
mod metrics;
mod placement;
mod policy;
mod range;
mod resource;
mod slice;

pub use assignment::{
    Assignment, AssignmentProvenance, AssignmentValidationError, Generation, ReplicaConstraints,
    ValidationMode,
};
pub use identity::{IdentifierError, ResourceId, TargetId};
pub use load::{
    BalancingHints, CapacityHints, KeyLoadSample, Load, LoadError, LoadReport, ResourceLoad,
    SliceLoad,
};
pub use metrics::{
    AssignmentMetrics, MetricsError, MovementComparison, MovementError, MovementRange,
    ReplicaMovement, ResourceAssignmentMetrics, assignment_metrics, compare_assignments,
};
pub use placement::{InitialPlacementConfig, InitialPlacementError, build_initial_assignment};
pub use policy::{
    BalanceAction, BalanceRejection, BalanceSuppression, DecisionTrace, EvictionReason,
    PolicyConfig, PolicyDecision, PolicyError, PolicyInput, PolicyOutput, PolicyWarning,
    ReplicaChangeReason, reconcile,
};
pub use range::{KEYSPACE_END, SliceKey, SliceRange, SliceRangeError};
pub use resource::{
    ProviderKind, ProviderKindError, ResourceCapacity, ResourceCapacityError, ResourceDescriptor,
    ResourceState, RoutingAddress, RoutingAddressError,
};
pub use slice::{Slice, SlicePolicyHints, SlicePolicyHintsError};
