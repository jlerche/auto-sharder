# Architecture And MVP Requirements

## What lightweight means

`auto-sharder` is a small, inspectable control plane, not a storage system. The
MVP has one assigner, in-memory state, deterministic policy, cached assignments
in clients and servers, and no mandatory database or consensus dependency. IO
and orchestration live behind narrow interfaces; placement remains a pure Rust
calculation.

The first deployment shape is one assigner serving one or more Targets whose
Resources are Kubernetes Pods. Local integration uses `kind`. The Kubernetes
provider supplies Pod UIDs as identities and Pod IPs or DNS names only as
routing metadata. Other resource providers can implement the same poll-style
list/watch interface without changing placement policy.

## Glossary

- **Target**: one independently assigned application keyspace. In this project
  it is named by a lowercase DNS-style `TargetId` of at most 253 bytes, with
  labels of at most 63 bytes.
- **Resource**: a process capable of serving one Target's keys. Kubernetes Pods
  are the first resource kind. `ResourceId` is opaque provider-stable identity;
  for Pods it is the Pod UID, never an address. A Resource is eligible for new
  assignments only while it is both healthy and routable.
- **SliceKey**: a point in the full ordered `u64` domain. Application bytes map
  to it using the first eight bytes of a BLAKE3 digest interpreted big-endian.
  This exact mapping is a cross-client compatibility contract.
- **Slice**: a non-empty half-open `SliceRange` plus replicas, measured load,
  and policy-neutral metadata. The full keyspace is `[0, 2^64)`.
- **Assignment**: the complete ordered Slice list for a Target at one
  Generation.
- **Replica**: one Resource in a Slice's assigned resource set.
- **Epoch**: a future ownership/leadership term. The MVP has one assigner and
  does not yet need an epoch distinct from Generation.
- **Generation**: a monotonic logical version of an Assignment.
- **Load**: finite non-negative measured or offered work. Offered load includes
  throttled or shed requests so overload is not hidden.
- **Churn**: keyspace whose replica set changes between Assignments.
- **Drain**: a planned lifecycle state that asks policy to move work away before
  removal.
- **Misdirected Request**: a request handled using a stale Assignment and sent
  to a Resource that no longer owns its Slice.

Slicer calls the routed units *slices* and motivates keeping its control plane
off the serving path. Dicer supplies most of this project's practical
vocabulary—Target, Resource, Slice, Assignment, Assigner, Clerk, and Slicelet.
`ResourceDescriptor`, `Generation`, transition diagnostics, and the exact Rust
domain contracts are project-specific.

## Why assignment is off the request path

The assigner publishes infrequent Assignment updates. Clerks and Slicelets cache
the latest complete Assignment and perform local binary-search lookups, so
normal requests do not wait for the assigner. A short assigner outage therefore
stops reconfiguration but not serving. Updates are eventually consistent and
can briefly produce misdirected requests; applications should serve those with
degraded performance where correctness permits and expose their rate.

## Resource provider contract

Providers list a Target's current `ResourceDescriptor`s, return cursor-based
watch batches of upserts/removals, and resolve identity to routing metadata.
Lifecycle state is carried on each descriptor and each upsert. The interface is
synchronous and batch-oriented for now; a runtime can poll it or adapt it to an
async watch later without putting async concerns into policy.

The Kubernetes implementation maps raw Pod snapshots behind a
`KubernetesPodSource`. This makes mapping behavior testable with a fake source
today and leaves the eventual Kubernetes API client replaceable.

## Assignment guarantees

A valid steady-state Assignment:

1. covers `[0, 2^64)` exactly with ordered, non-empty, non-overlapping Slices;
2. uses no duplicate Resource within a Slice;
3. has at least `min_replicas` when that many healthy, routable Resources exist,
   otherwise assigns every available eligible Resource;
4. never exceeds `max_replicas`;
5. assigns only healthy Resources with valid routing metadata; and
6. is identical for identical logical input, independent of input collection
   order where the API does not define order as meaningful.

Transition-diagnostic validation may retain known non-healthy Resources so an
operator can inspect an in-progress move. Steady-state placement never selects
draining, unhealthy, initializing, or removed Resources.

Baseline imbalance is the largest absolute deviation from the mean after each
Resource's estimated load is normalized by effective capacity. A value of zero
is balanced; `0.1` means at least one Resource differs from the mean by ten
percent of its effective capacity. This follows Dicer's capacity-scaled
tolerance shape and remains meaningful for heterogeneous Resources. Until
replica-selection telemetry exists, baseline metrics assume a Slice's load is
shared equally by its assigned replicas.

## Reconciliation policy

`auto_sharder_core::reconcile` is a pure policy function. Its complete inputs
are the previous Assignment, target policy configuration, current Resource
descriptors, and one LoadReport; its outputs are a proposed Assignment, typed
warnings, and a deterministic decision trace. It performs no IO, reads no
clock, uses no global state, and makes no random choices. Identical logical
inputs therefore produce identical output regardless of Resource or load-report
collection order.

Reconciliation applies decisions in this order:

1. offered Slice load and optional uniform load reservation;
2. mandatory removal of missing, unhealthy, draining, or unroutable Resources,
   followed by minimum/maximum replica repair;
3. cold adjacent Slice merging, with a separate defragmentation budget when
   one neighboring Slice must move to make assignments compatible;
4. greedy balancing by the best imbalance-reduction-to-keyspace-churn ratio;
   and
5. deterministic midpoint splits and optional sampled hot-key isolation.

Safety repair overrides the ordinary balancing churn budget because the output
must remain a valid steady-state Assignment; the trace marks urgent drains and
warnings report any required safety churn above the configured budget. Optional
balancing is suppressed below the configured load-risk threshold or within the
imbalance tolerance. Every evaluated candidate is recorded as accepted or with
a typed rejection reason. Resource aggregate reports contribute a non-negative
observed-load offset, while Slice reports provide the movable load estimate.
Capacity is normalized using Resource capacity hints with a target-level
fallback; known aggregate capacity produces an explicit warning when offered
load cannot fit.

Splitting happens after placement decisions and children inherit the exact
replica set of their parent, so a split never changes ownership in its creation
round. Sampled hot keys can be represented exactly as `[key, key + 1)`, including
`u64::MAX` via the full-keyspace end sentinel. Multiple samples from one parent
are isolated as one deterministic batch so their loads do not depend on report
order, and later samples refresh an existing singleton so it can cool and merge.
A later reconciliation may replicate that singleton when its load and available
capacity justify it. The configured Slice cap bounds both ordinary splits and
hot-key isolation. State transfer and strict ownership handoff remain outside
the MVP.

## State, restart, and inspection

The pure core owns no mutable global state. The future assigner will own current
Assignments and recent policy inputs in memory. On restart it will rebuild from
Target configuration, provider snapshots, and fresh load reports; Clerks and
Slicelets continue using cached Assignments during the gap. Operators can
inspect Resource descriptors, Assignment generation/provenance, validation
errors, placement metrics, and movement explanations. Structured runtime logs
and exported metrics arrive with the runtime phases.

## Explicit non-goals

The MVP does not include general consensus, durable assignment storage,
multi-replica assigner HA, state transfer, strict mutual exclusion, or a chosen
RPC framework. Kubernetes is not a dependency of the pure policy crate. HA, if
needed later, starts with leader election rather than database-backed design.
