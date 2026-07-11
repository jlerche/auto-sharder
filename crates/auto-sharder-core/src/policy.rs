use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use crate::{
    Assignment, AssignmentProvenance, AssignmentValidationError, BalancingHints, Load, LoadError,
    LoadReport, ReplicaConstraints, ResourceDescriptor, ResourceId, ResourceState, Slice, SliceKey,
    SlicePolicyHints, SliceRange, SliceRangeError, ValidationMode,
};

/// All policy knobs needed for one deterministic reconciliation.
#[derive(Clone, Debug, PartialEq)]
pub struct PolicyConfig {
    pub balancing: BalancingHints,
    pub slice_policy: SlicePolicyHints,
    /// Suppress optional balancing while total offered load is below this value.
    pub minimum_load_for_balancing: Load,
    pub defragmentation_churn_budget_fraction: f64,
    pub max_slices: usize,
    pub isolate_hot_keys: bool,
    /// Marks lifecycle repair as urgent in the decision trace. Safety repair
    /// always wins over the normal churn budget.
    pub urgent_drain: bool,
}

impl PolicyConfig {
    pub fn replicas(&self) -> ReplicaConstraints {
        ReplicaConstraints::new(self.balancing.min_replicas, self.balancing.max_replicas)
    }

    pub fn validate(&self) -> Result<(), PolicyError> {
        self.balancing
            .validate()
            .map_err(PolicyError::InvalidBalancingHints)?;
        if !self.defragmentation_churn_budget_fraction.is_finite()
            || !(0.0..=1.0).contains(&self.defragmentation_churn_budget_fraction)
        {
            return Err(PolicyError::InvalidDefragmentationBudget(
                self.defragmentation_churn_budget_fraction,
            ));
        }
        if self.max_slices == 0 {
            return Err(PolicyError::InvalidMaximumSlices);
        }
        Ok(())
    }
}

/// Explicit inputs to the IO-free policy engine.
#[derive(Clone, Copy, Debug)]
pub struct PolicyInput<'a> {
    pub previous: &'a Assignment,
    pub config: &'a PolicyConfig,
    pub resources: &'a [ResourceDescriptor],
    pub load_report: &'a LoadReport,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PolicyOutput {
    pub assignment: Assignment,
    pub trace: DecisionTrace,
    pub warnings: Vec<PolicyWarning>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DecisionTrace {
    pub decisions: Vec<PolicyDecision>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum PolicyDecision {
    LoadUpdated {
        range: SliceRange,
        offered: Load,
    },
    UniformLoadReserved {
        range: SliceRange,
        reserved: Load,
    },
    ResourceEvicted {
        range: SliceRange,
        resource_id: ResourceId,
        reason: EvictionReason,
        urgent: bool,
    },
    ReplicaAdded {
        range: SliceRange,
        resource_id: ResourceId,
        reason: ReplicaChangeReason,
    },
    ReplicaRemoved {
        range: SliceRange,
        resource_id: ResourceId,
        reason: ReplicaChangeReason,
    },
    ColdSlicesMerged {
        left: SliceRange,
        right: SliceRange,
        moved: Option<SliceRange>,
    },
    BalanceMoveAccepted {
        range: SliceRange,
        action: BalanceAction,
        imbalance_before: f64,
        imbalance_after: f64,
        churn: f64,
    },
    BalanceMoveRejected {
        range: SliceRange,
        action: BalanceAction,
        reason: BalanceRejection,
    },
    BalanceSuppressed {
        reason: BalanceSuppression,
    },
    SliceSplit {
        original: SliceRange,
        left: SliceRange,
        right: SliceRange,
    },
    HotKeyIsolated {
        original: SliceRange,
        key: SliceKey,
        isolated: SliceRange,
    },
    NoChange,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EvictionReason {
    Missing,
    State(ResourceState),
    Unroutable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplicaChangeReason {
    MinimumReplicaRepair,
    MaximumReplicaRepair,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BalanceAction {
    Move { from: ResourceId, to: ResourceId },
    Add { resource_id: ResourceId },
    Remove { resource_id: ResourceId },
}

#[derive(Clone, Debug, PartialEq)]
pub enum BalanceSuppression {
    BelowRiskThreshold { offered: Load, threshold: Load },
    WithinTolerance { imbalance: f64, tolerance: f64 },
    ChurnBudgetExhausted { spent: f64, budget: f64 },
    NoBeneficialMove,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BalanceRejection {
    NoBenefit,
    ChurnBudget,
    LowerWeight,
}

#[derive(Clone, Debug, PartialEq)]
pub enum PolicyWarning {
    InsufficientEligibleResources {
        available: usize,
        requested: usize,
    },
    InsufficientCapacity {
        offered: Load,
        configured_capacity: Load,
    },
    SafetyChurnExceededBudget {
        required: f64,
        configured: f64,
    },
    SliceLimitReached {
        maximum: usize,
    },
}

/// Reconciles an existing assignment using only the supplied values.
pub fn reconcile(input: PolicyInput<'_>) -> Result<PolicyOutput, PolicyError> {
    input.config.validate()?;
    validate_previous_structure(input.previous)?;
    let resources = resource_map(input.resources)?;
    validate_effective_capacities(&resources, input.config.balancing.max_load_hint)?;
    validate_load_report(input.load_report, input.previous, &resources)?;

    let mut trace = DecisionTrace::default();
    let mut warnings = Vec::new();
    let mut slices = input
        .previous
        .slices()
        .iter()
        .map(WorkingSlice::from)
        .collect::<Vec<_>>();
    apply_load_report(&mut slices, input.load_report, &mut trace)?;
    apply_uniform_load_reservation(
        &mut slices,
        input.config.balancing.uniform_load_reservation,
        &mut trace,
    )?;

    let eligible = resources
        .values()
        .filter(|resource| resource.is_eligible())
        .copied()
        .collect::<Vec<_>>();
    if eligible.len() < input.config.balancing.min_replicas {
        warnings.push(PolicyWarning::InsufficientEligibleResources {
            available: eligible.len(),
            requested: input.config.balancing.min_replicas,
        });
    }
    let observed_offsets = observed_load_offsets(&slices, &eligible, input.load_report)?;
    add_capacity_warning(
        &slices,
        input.load_report,
        &eligible,
        input.config,
        &mut warnings,
    )?;

    let safety_ranges = repair_lifecycle_and_replicas(
        &mut slices,
        &resources,
        &eligible,
        input.config,
        &mut trace,
    )?;
    let safety_churn = safety_ranges
        .iter()
        .map(|range| range.keyspace_fraction())
        .sum::<f64>();
    if safety_churn > input.config.balancing.churn_budget_fraction {
        warnings.push(PolicyWarning::SafetyChurnExceededBudget {
            required: safety_churn,
            configured: input.config.balancing.churn_budget_fraction,
        });
    }

    merge_cold_slices(&mut slices, input.config, &mut trace)?;
    balance_slices(&mut slices, &eligible, &observed_offsets, input, &mut trace)?;
    split_hot_slices(
        &mut slices,
        input.load_report,
        input.config,
        &mut trace,
        &mut warnings,
    )?;

    let proposed_slices = slices.into_iter().map(WorkingSlice::finish).collect();
    if proposed_slices == input.previous.slices() {
        trace.decisions.push(PolicyDecision::NoChange);
        return Ok(PolicyOutput {
            assignment: input.previous.clone(),
            trace,
            warnings,
        });
    }

    let generation = input
        .previous
        .generation()
        .next()
        .ok_or(PolicyError::GenerationExhausted)?;
    let assignment = Assignment::new(
        input.previous.target_id().clone(),
        generation,
        proposed_slices,
        AssignmentProvenance {
            controller: "auto-sharder-core.policy".to_owned(),
            reason: "deterministic policy reconciliation".to_owned(),
            input_generation: Some(input.previous.generation()),
            attributes: BTreeMap::from([
                ("eligible_resources".to_owned(), eligible.len().to_string()),
                ("decisions".to_owned(), trace.decisions.len().to_string()),
            ]),
        },
    );
    assignment
        .validate(
            input.resources,
            input.config.replicas(),
            ValidationMode::SteadyState,
        )
        .map_err(PolicyError::InvalidOutput)?;
    Ok(PolicyOutput {
        assignment,
        trace,
        warnings,
    })
}

#[derive(Clone, Debug, PartialEq)]
struct WorkingSlice {
    range: SliceRange,
    resources: Vec<ResourceId>,
    load: Load,
    metadata: BTreeMap<String, String>,
}

impl From<&Slice> for WorkingSlice {
    fn from(slice: &Slice) -> Self {
        Self {
            range: slice.range(),
            resources: slice.assigned_resources().to_vec(),
            load: slice.load(),
            metadata: slice.metadata().clone(),
        }
    }
}

impl WorkingSlice {
    fn finish(self) -> Slice {
        Slice::new(self.range, self.resources, self.load, self.metadata)
    }
}

fn validate_previous_structure(assignment: &Assignment) -> Result<(), PolicyError> {
    if assignment.slices().is_empty() {
        return Err(PolicyError::InvalidPreviousAssignment(
            "assignment contains no slices".to_owned(),
        ));
    }
    let mut expected = 0_u128;
    for slice in assignment.slices() {
        if slice.range().start().get() as u128 != expected {
            return Err(PolicyError::InvalidPreviousAssignment(format!(
                "expected slice at {expected}, found {}",
                slice.range()
            )));
        }
        let unique = slice.assigned_resources().iter().collect::<BTreeSet<_>>();
        if unique.len() != slice.replica_count() {
            return Err(PolicyError::InvalidPreviousAssignment(format!(
                "slice {} contains duplicate replicas",
                slice.range()
            )));
        }
        expected = slice.range().end();
    }
    if expected != crate::KEYSPACE_END {
        return Err(PolicyError::InvalidPreviousAssignment(format!(
            "assignment ends at {expected}"
        )));
    }
    Ok(())
}

fn resource_map(
    resources: &[ResourceDescriptor],
) -> Result<BTreeMap<&ResourceId, &ResourceDescriptor>, PolicyError> {
    let mut map = BTreeMap::new();
    for resource in resources {
        if map.insert(&resource.id, resource).is_some() {
            return Err(PolicyError::DuplicateResource(resource.id.clone()));
        }
    }
    Ok(map)
}

fn validate_effective_capacities(
    resources: &BTreeMap<&ResourceId, &ResourceDescriptor>,
    fallback: Option<Load>,
) -> Result<(), PolicyError> {
    for resource in resources.values().filter(|resource| resource.is_eligible()) {
        let capacity = effective_policy_capacity(resource, fallback);
        if !capacity.is_finite() {
            return Err(PolicyError::InvalidEffectiveCapacity(resource.id.clone()));
        }
    }
    Ok(())
}

fn validate_load_report(
    report: &LoadReport,
    previous: &Assignment,
    resources: &BTreeMap<&ResourceId, &ResourceDescriptor>,
) -> Result<(), PolicyError> {
    let ranges = previous
        .slices()
        .iter()
        .map(Slice::range)
        .collect::<BTreeSet<_>>();
    let mut reported_ranges = BTreeSet::new();
    for load in &report.slices {
        if !ranges.contains(&load.range()) {
            return Err(PolicyError::UnknownLoadRange(load.range()));
        }
        if !reported_ranges.insert(load.range()) {
            return Err(PolicyError::DuplicateLoadRange(load.range()));
        }
    }
    let mut reported_resources = BTreeSet::new();
    for load in &report.resources {
        if !resources.contains_key(load.resource_id()) {
            return Err(PolicyError::UnknownLoadResource(load.resource_id().clone()));
        }
        if !reported_resources.insert(load.resource_id()) {
            return Err(PolicyError::DuplicateLoadResource(
                load.resource_id().clone(),
            ));
        }
    }
    let mut sampled_keys = BTreeSet::new();
    for sample in &report.sampled_keys {
        if !sampled_keys.insert(sample.key()) {
            return Err(PolicyError::DuplicateKeySample(sample.key()));
        }
    }
    Ok(())
}

fn apply_load_report(
    slices: &mut [WorkingSlice],
    report: &LoadReport,
    trace: &mut DecisionTrace,
) -> Result<(), PolicyError> {
    let mut reported_slices = report.slices.iter().collect::<Vec<_>>();
    reported_slices.sort_by_key(|reported| reported.range());
    for reported in reported_slices {
        let slice = slices
            .iter_mut()
            .find(|slice| slice.range == reported.range())
            .ok_or(PolicyError::UnknownLoadRange(reported.range()))?;
        slice.load = reported.offered();
        trace.decisions.push(PolicyDecision::LoadUpdated {
            range: reported.range(),
            offered: reported.offered(),
        });
    }
    let mut sampled_keys = report.sampled_keys.iter().collect::<Vec<_>>();
    sampled_keys.sort_by_key(|sample| sample.key());
    for sample in sampled_keys {
        let slice = slices
            .iter_mut()
            .find(|slice| slice.range.contains(sample.key()))
            .ok_or(PolicyError::InternalCandidateFailure)?;
        if slice.range.size() == 1 {
            slice.load = sample.offered();
            trace.decisions.push(PolicyDecision::LoadUpdated {
                range: slice.range,
                offered: sample.offered(),
            });
        }
    }
    Ok(())
}

fn apply_uniform_load_reservation(
    slices: &mut [WorkingSlice],
    reservation: Option<Load>,
    trace: &mut DecisionTrace,
) -> Result<(), PolicyError> {
    let Some(reservation) = reservation else {
        return Ok(());
    };
    for slice in slices {
        let reserved = reservation
            .checked_scale(slice.range.keyspace_fraction())
            .map_err(PolicyError::InvalidCalculatedLoadValue)?;
        if slice.load < reserved {
            slice.load = reserved;
            trace.decisions.push(PolicyDecision::UniformLoadReserved {
                range: slice.range,
                reserved,
            });
        }
    }
    Ok(())
}

fn add_capacity_warning(
    slices: &[WorkingSlice],
    report: &LoadReport,
    eligible: &[&ResourceDescriptor],
    config: &PolicyConfig,
    warnings: &mut Vec<PolicyWarning>,
) -> Result<(), PolicyError> {
    let Some(configured_capacity) = eligible.iter().try_fold(0.0, |total, resource| {
        resource
            .capacity
            .max_load_hint()
            .or(config.balancing.max_load_hint)
            .map(|capacity| total + capacity.get() * resource.capacity.multiplier())
    }) else {
        return Ok(());
    };
    let configured_capacity =
        Load::new(configured_capacity).map_err(PolicyError::InvalidCalculatedLoadValue)?;
    let offered = total_observed_load(slices, report)?;
    if offered > configured_capacity {
        warnings.push(PolicyWarning::InsufficientCapacity {
            offered,
            configured_capacity,
        });
    }
    Ok(())
}

fn repair_lifecycle_and_replicas(
    slices: &mut [WorkingSlice],
    resources: &BTreeMap<&ResourceId, &ResourceDescriptor>,
    eligible: &[&ResourceDescriptor],
    config: &PolicyConfig,
    trace: &mut DecisionTrace,
) -> Result<BTreeSet<SliceRange>, PolicyError> {
    let mut changed = BTreeSet::new();
    for slice in slices.iter_mut() {
        let mut retained = Vec::new();
        for resource_id in std::mem::take(&mut slice.resources) {
            let reason = match resources.get(&resource_id) {
                None => Some(EvictionReason::Missing),
                Some(resource) if resource.state != ResourceState::Healthy => {
                    Some(EvictionReason::State(resource.state))
                }
                Some(resource) if !resource.routing.is_routable() => {
                    Some(EvictionReason::Unroutable)
                }
                Some(_) => None,
            };
            if let Some(reason) = reason {
                changed.insert(slice.range);
                let urgent =
                    config.urgent_drain && reason == EvictionReason::State(ResourceState::Draining);
                trace.decisions.push(PolicyDecision::ResourceEvicted {
                    range: slice.range,
                    resource_id,
                    reason,
                    urgent,
                });
            } else {
                retained.push(resource_id);
            }
        }
        slice.resources = retained;
    }

    let required = config.balancing.min_replicas.min(eligible.len());
    for index in 0..slices.len() {
        while slices[index].resources.len() < required {
            let selected =
                coldest_available(slices, index, eligible, config.balancing.max_load_hint)
                    .ok_or(PolicyError::InternalCandidateFailure)?;
            slices[index].resources.push(selected.clone());
            slices[index].resources.sort();
            changed.insert(slices[index].range);
            trace.decisions.push(PolicyDecision::ReplicaAdded {
                range: slices[index].range,
                resource_id: selected,
                reason: ReplicaChangeReason::MinimumReplicaRepair,
            });
        }
        while slices[index].resources.len() > config.balancing.max_replicas {
            let loads = resource_loads(slices, eligible)?;
            let remove_at = slices[index]
                .resources
                .iter()
                .enumerate()
                .max_by(|(_, left), (_, right)| {
                    normalized(
                        loads.get(*left).copied().unwrap_or(0.0),
                        eligible,
                        left,
                        config.balancing.max_load_hint,
                    )
                    .total_cmp(&normalized(
                        loads.get(*right).copied().unwrap_or(0.0),
                        eligible,
                        right,
                        config.balancing.max_load_hint,
                    ))
                    .then_with(|| left.cmp(right))
                })
                .map(|(position, _)| position)
                .ok_or(PolicyError::InternalCandidateFailure)?;
            let removed = slices[index].resources.remove(remove_at);
            changed.insert(slices[index].range);
            trace.decisions.push(PolicyDecision::ReplicaRemoved {
                range: slices[index].range,
                resource_id: removed,
                reason: ReplicaChangeReason::MaximumReplicaRepair,
            });
        }
    }
    Ok(changed)
}

fn coldest_available(
    slices: &[WorkingSlice],
    slice_index: usize,
    eligible: &[&ResourceDescriptor],
    fallback_capacity: Option<Load>,
) -> Option<ResourceId> {
    let loads = resource_loads(slices, eligible).ok()?;
    eligible
        .iter()
        .filter(|resource| !slices[slice_index].resources.contains(&resource.id))
        .min_by(|left, right| {
            normalized(
                loads.get(&left.id).copied().unwrap_or(0.0),
                eligible,
                &left.id,
                fallback_capacity,
            )
            .total_cmp(&normalized(
                loads.get(&right.id).copied().unwrap_or(0.0),
                eligible,
                &right.id,
                fallback_capacity,
            ))
            .then_with(|| left.id.cmp(&right.id))
        })
        .map(|resource| resource.id.clone())
}

fn normalized(
    load: f64,
    eligible: &[&ResourceDescriptor],
    id: &ResourceId,
    fallback_capacity: Option<Load>,
) -> f64 {
    let capacity = eligible
        .iter()
        .find(|resource| &resource.id == id)
        .map_or(1.0, |resource| {
            effective_policy_capacity(resource, fallback_capacity)
        });
    load / capacity
}

fn effective_policy_capacity(resource: &ResourceDescriptor, fallback: Option<Load>) -> f64 {
    resource
        .capacity
        .max_load_hint()
        .or(fallback)
        .map_or(1.0, Load::get)
        * resource.capacity.multiplier()
}

fn resource_loads(
    slices: &[WorkingSlice],
    eligible: &[&ResourceDescriptor],
) -> Result<BTreeMap<ResourceId, f64>, PolicyError> {
    let mut loads = eligible
        .iter()
        .map(|resource| (resource.id.clone(), 0.0))
        .collect::<BTreeMap<_, _>>();
    for slice in slices {
        if slice.resources.is_empty() {
            continue;
        }
        let share = slice.load.get() / slice.resources.len() as f64;
        for id in &slice.resources {
            if let Some(load) = loads.get_mut(id) {
                *load += share;
                if !load.is_finite() {
                    return Err(PolicyError::InvalidCalculatedLoad);
                }
            }
        }
    }
    Ok(loads)
}

fn imbalance(
    slices: &[WorkingSlice],
    eligible: &[&ResourceDescriptor],
    observed_offsets: &BTreeMap<ResourceId, f64>,
    fallback_capacity: Option<Load>,
) -> Result<f64, PolicyError> {
    if eligible.is_empty() {
        return Ok(0.0);
    }
    let loads = resource_loads(slices, eligible)?;
    let normalized_loads = eligible
        .iter()
        .map(|resource| {
            (loads[&resource.id] + observed_offsets.get(&resource.id).copied().unwrap_or(0.0))
                .max(0.0)
                / effective_policy_capacity(resource, fallback_capacity)
        })
        .collect::<Vec<_>>();
    let mean = normalized_loads.iter().sum::<f64>() / normalized_loads.len() as f64;
    Ok(normalized_loads
        .into_iter()
        .map(|load| (load - mean).abs())
        .fold(0.0_f64, f64::max))
}

fn merge_cold_slices(
    slices: &mut Vec<WorkingSlice>,
    config: &PolicyConfig,
    trace: &mut DecisionTrace,
) -> Result<(), PolicyError> {
    let mut spent = 0.0;
    let mut index = 0;
    while index + 1 < slices.len() {
        let left = &slices[index];
        let right = &slices[index + 1];
        let combined_load = left
            .load
            .checked_add(right.load)
            .map_err(PolicyError::InvalidCalculatedLoadValue)?;
        let merged_range = left
            .range
            .merge(right.range)
            .map_err(PolicyError::InvalidGeneratedRange)?;
        let both_cold = left.load <= config.slice_policy.cold_load_threshold()
            && right.load <= config.slice_policy.cold_load_threshold()
            && combined_load <= config.slice_policy.cold_load_threshold()
            && merged_range.keyspace_fraction() <= config.slice_policy.max_merge_fraction()
            && left.metadata == right.metadata;
        if !both_cold {
            index += 1;
            continue;
        }

        let (resources, moved) = if left.resources == right.resources {
            (left.resources.clone(), None)
        } else {
            let move_right = right.range.keyspace_fraction() <= left.range.keyspace_fraction();
            let moved_range = if move_right { right.range } else { left.range };
            let cost = moved_range.keyspace_fraction();
            if spent + cost > config.defragmentation_churn_budget_fraction {
                index += 1;
                continue;
            }
            spent += cost;
            (
                if move_right {
                    left.resources.clone()
                } else {
                    right.resources.clone()
                },
                Some(moved_range),
            )
        };
        let old_left = left.range;
        let old_right = right.range;
        let metadata = left.metadata.clone();
        slices.splice(
            index..=index + 1,
            [WorkingSlice {
                range: merged_range,
                resources,
                load: combined_load,
                metadata,
            }],
        );
        trace.decisions.push(PolicyDecision::ColdSlicesMerged {
            left: old_left,
            right: old_right,
            moved,
        });
    }
    Ok(())
}

#[derive(Clone, Debug)]
struct Candidate {
    slice_index: usize,
    action: BalanceAction,
    after: f64,
    benefit: f64,
    cost: f64,
}

struct CandidateEvaluation<'a> {
    eligible: &'a [&'a ResourceDescriptor],
    before: f64,
    observed_offsets: &'a BTreeMap<ResourceId, f64>,
    fallback_capacity: Option<Load>,
}

fn balance_slices(
    slices: &mut [WorkingSlice],
    eligible: &[&ResourceDescriptor],
    observed_offsets: &BTreeMap<ResourceId, f64>,
    input: PolicyInput<'_>,
    trace: &mut DecisionTrace,
) -> Result<(), PolicyError> {
    let total_offered = total_offered_load(slices, input.load_report)?;
    if total_offered < input.config.minimum_load_for_balancing {
        trace.decisions.push(PolicyDecision::BalanceSuppressed {
            reason: BalanceSuppression::BelowRiskThreshold {
                offered: total_offered,
                threshold: input.config.minimum_load_for_balancing,
            },
        });
        return Ok(());
    }
    let mut before = imbalance(
        slices,
        eligible,
        observed_offsets,
        input.config.balancing.max_load_hint,
    )?;
    if before <= input.config.balancing.imbalance_tolerance {
        trace.decisions.push(PolicyDecision::BalanceSuppressed {
            reason: BalanceSuppression::WithinTolerance {
                imbalance: before,
                tolerance: input.config.balancing.imbalance_tolerance,
            },
        });
        return Ok(());
    }

    let budget = input.config.balancing.churn_budget_fraction;
    let required = input.config.balancing.min_replicas.min(eligible.len());
    let mut spent = 0.0;
    loop {
        let candidates = generate_candidates(
            slices,
            eligible,
            required,
            input.config.balancing.max_replicas,
            before,
            observed_offsets,
            input.config.balancing.max_load_hint,
        )?;
        let best = candidates
            .iter()
            .filter(|candidate| candidate.benefit > f64::EPSILON)
            .filter(|candidate| spent + candidate.cost <= budget + f64::EPSILON)
            .max_by(|left, right| {
                (left.benefit / left.cost)
                    .total_cmp(&(right.benefit / right.cost))
                    .then_with(|| left.benefit.total_cmp(&right.benefit))
                    .then_with(|| right.slice_index.cmp(&left.slice_index))
            });
        let Some(best) = best.cloned() else {
            let has_beneficial_move = candidates
                .iter()
                .any(|candidate| candidate.benefit > f64::EPSILON);
            for candidate in candidates {
                trace.decisions.push(PolicyDecision::BalanceMoveRejected {
                    range: slices[candidate.slice_index].range,
                    action: candidate.action,
                    reason: if candidate.benefit <= f64::EPSILON {
                        BalanceRejection::NoBenefit
                    } else {
                        BalanceRejection::ChurnBudget
                    },
                });
            }
            trace.decisions.push(PolicyDecision::BalanceSuppressed {
                reason: if has_beneficial_move {
                    BalanceSuppression::ChurnBudgetExhausted { spent, budget }
                } else {
                    BalanceSuppression::NoBeneficialMove
                },
            });
            break;
        };
        for candidate in &candidates {
            if candidate.slice_index == best.slice_index && candidate.action == best.action {
                continue;
            }
            let reason = if candidate.benefit <= f64::EPSILON {
                BalanceRejection::NoBenefit
            } else if spent + candidate.cost > budget + f64::EPSILON {
                BalanceRejection::ChurnBudget
            } else {
                BalanceRejection::LowerWeight
            };
            trace.decisions.push(PolicyDecision::BalanceMoveRejected {
                range: slices[candidate.slice_index].range,
                action: candidate.action.clone(),
                reason,
            });
        }
        apply_balance_action(&mut slices[best.slice_index], &best.action)?;
        let range = slices[best.slice_index].range;
        trace.decisions.push(PolicyDecision::BalanceMoveAccepted {
            range,
            action: best.action,
            imbalance_before: before,
            imbalance_after: best.after,
            churn: best.cost,
        });
        spent += best.cost;
        before = best.after;
        if before <= input.config.balancing.imbalance_tolerance {
            trace.decisions.push(PolicyDecision::BalanceSuppressed {
                reason: BalanceSuppression::WithinTolerance {
                    imbalance: before,
                    tolerance: input.config.balancing.imbalance_tolerance,
                },
            });
            break;
        }
    }
    Ok(())
}

fn observed_load_offsets(
    slices: &[WorkingSlice],
    eligible: &[&ResourceDescriptor],
    report: &LoadReport,
) -> Result<BTreeMap<ResourceId, f64>, PolicyError> {
    let estimated = resource_loads(slices, eligible)?;
    Ok(report
        .resources
        .iter()
        .filter_map(|reported| {
            estimated.get(reported.resource_id()).map(|estimate| {
                (
                    reported.resource_id().clone(),
                    (reported.offered().get() - estimate).max(0.0),
                )
            })
        })
        .collect())
}

fn total_offered_load(slices: &[WorkingSlice], report: &LoadReport) -> Result<Load, PolicyError> {
    let slice_total = slices.iter().map(|slice| slice.load.get()).sum::<f64>();
    let mut resource_loads = report.resources.iter().collect::<Vec<_>>();
    resource_loads.sort_by(|left, right| left.resource_id().cmp(right.resource_id()));
    let resource_total = resource_loads
        .into_iter()
        .map(|load| load.offered().get())
        .sum::<f64>();
    let total = slice_total.max(resource_total);
    Load::new(total).map_err(PolicyError::InvalidCalculatedLoadValue)
}

fn total_observed_load(slices: &[WorkingSlice], report: &LoadReport) -> Result<Load, PolicyError> {
    let aggregate_total = total_offered_load(slices, report)?.get();
    let mut sampled = report.sampled_keys.iter().collect::<Vec<_>>();
    sampled.sort_by_key(|sample| sample.key());
    let sampled_total = sampled
        .into_iter()
        .map(|sample| sample.offered().get())
        .sum::<f64>();
    Load::new(aggregate_total.max(sampled_total)).map_err(PolicyError::InvalidCalculatedLoadValue)
}

fn generate_candidates(
    slices: &[WorkingSlice],
    eligible: &[&ResourceDescriptor],
    required: usize,
    maximum: usize,
    before: f64,
    observed_offsets: &BTreeMap<ResourceId, f64>,
    fallback_capacity: Option<Load>,
) -> Result<Vec<Candidate>, PolicyError> {
    let mut candidates = Vec::new();
    let evaluation = CandidateEvaluation {
        eligible,
        before,
        observed_offsets,
        fallback_capacity,
    };
    for (slice_index, slice) in slices.iter().enumerate() {
        let cost = slice.range.keyspace_fraction();
        for from in &slice.resources {
            for to in eligible
                .iter()
                .filter(|resource| !slice.resources.contains(&resource.id))
            {
                push_candidate(
                    &mut candidates,
                    slices,
                    slice_index,
                    BalanceAction::Move {
                        from: from.clone(),
                        to: to.id.clone(),
                    },
                    cost,
                    &evaluation,
                )?;
            }
        }
        if slice.resources.len() < eligible.len() && slice.resources.len() < maximum {
            for resource in eligible
                .iter()
                .filter(|resource| !slice.resources.contains(&resource.id))
            {
                push_candidate(
                    &mut candidates,
                    slices,
                    slice_index,
                    BalanceAction::Add {
                        resource_id: resource.id.clone(),
                    },
                    cost,
                    &evaluation,
                )?;
            }
        }
        if slice.resources.len() > required {
            for resource_id in &slice.resources {
                push_candidate(
                    &mut candidates,
                    slices,
                    slice_index,
                    BalanceAction::Remove {
                        resource_id: resource_id.clone(),
                    },
                    cost,
                    &evaluation,
                )?;
            }
        }
    }
    Ok(candidates)
}

fn push_candidate(
    candidates: &mut Vec<Candidate>,
    slices: &[WorkingSlice],
    slice_index: usize,
    action: BalanceAction,
    cost: f64,
    evaluation: &CandidateEvaluation<'_>,
) -> Result<(), PolicyError> {
    let mut proposed = slices.to_vec();
    apply_balance_action(&mut proposed[slice_index], &action)?;
    let after = imbalance(
        &proposed,
        evaluation.eligible,
        evaluation.observed_offsets,
        evaluation.fallback_capacity,
    )?;
    candidates.push(Candidate {
        slice_index,
        action,
        after,
        benefit: evaluation.before - after,
        cost,
    });
    Ok(())
}

fn apply_balance_action(
    slice: &mut WorkingSlice,
    action: &BalanceAction,
) -> Result<(), PolicyError> {
    match action {
        BalanceAction::Move { from, to } => {
            let position = slice
                .resources
                .iter()
                .position(|resource| resource == from)
                .ok_or(PolicyError::InternalCandidateFailure)?;
            slice.resources[position] = to.clone();
        }
        BalanceAction::Add { resource_id } => slice.resources.push(resource_id.clone()),
        BalanceAction::Remove { resource_id } => {
            let position = slice
                .resources
                .iter()
                .position(|resource| resource == resource_id)
                .ok_or(PolicyError::InternalCandidateFailure)?;
            slice.resources.remove(position);
        }
    }
    slice.resources.sort();
    Ok(())
}

fn split_hot_slices(
    slices: &mut Vec<WorkingSlice>,
    report: &LoadReport,
    config: &PolicyConfig,
    trace: &mut DecisionTrace,
    warnings: &mut Vec<PolicyWarning>,
) -> Result<(), PolicyError> {
    if config.isolate_hot_keys {
        isolate_reported_hot_keys(slices, report, config, trace, warnings)?;
    }

    let original = std::mem::take(slices);
    let original_len = original.len();
    for (index, slice) in original.into_iter().enumerate() {
        if slice.load >= config.slice_policy.hot_load_threshold() && slice.range.size() > 1 {
            let unprocessed = original_len - index - 1;
            if slices.len() + unprocessed + 2 > config.max_slices {
                slices.push(slice);
                push_slice_limit_warning(warnings, config.max_slices);
                continue;
            }
            let point_value = slice.range.start().get() as u128 + slice.range.size() / 2;
            let point = SliceKey::new(
                u64::try_from(point_value)
                    .map_err(|_| PolicyError::InvalidSplitPoint(point_value))?,
            );
            let (left, right) = slice
                .range
                .split_at(point)
                .map_err(PolicyError::InvalidGeneratedRange)?;
            let original_range = slice.range;
            let (left_load, right_load) = distribute_load(slice.load, left, right)?;
            slices.push(WorkingSlice {
                range: left,
                resources: slice.resources.clone(),
                load: left_load,
                metadata: slice.metadata.clone(),
            });
            slices.push(WorkingSlice {
                range: right,
                resources: slice.resources,
                load: right_load,
                metadata: slice.metadata,
            });
            trace.decisions.push(PolicyDecision::SliceSplit {
                original: original_range,
                left,
                right,
            });
        } else {
            slices.push(slice);
        }
    }
    Ok(())
}

fn isolate_reported_hot_keys(
    slices: &mut Vec<WorkingSlice>,
    report: &LoadReport,
    config: &PolicyConfig,
    trace: &mut DecisionTrace,
    warnings: &mut Vec<PolicyWarning>,
) -> Result<(), PolicyError> {
    let mut hot_samples = report
        .sampled_keys
        .iter()
        .filter(|sample| sample.offered() >= config.slice_policy.hot_load_threshold())
        .collect::<Vec<_>>();
    hot_samples.sort_by(|left, right| {
        right
            .offered()
            .get()
            .total_cmp(&left.offered().get())
            .then_with(|| left.key().cmp(&right.key()))
    });

    let mut selected = BTreeMap::<SliceRange, Vec<(SliceKey, Load)>>::new();
    let mut added_slices = 0_usize;
    for sample in hot_samples {
        let original = slices
            .iter()
            .find(|slice| slice.range.contains(sample.key()))
            .ok_or(PolicyError::InternalCandidateFailure)?;
        if original.range.size() == 1 {
            continue;
        }

        let samples = selected.entry(original.range).or_default();
        let old_parts = isolation_part_count(original.range, samples);
        let mut proposed_samples = samples.clone();
        proposed_samples.push((sample.key(), sample.offered()));
        proposed_samples.sort_by_key(|(key, _)| *key);
        let new_parts = isolation_part_count(original.range, &proposed_samples);
        let additional = new_parts - old_parts;
        if slices
            .len()
            .saturating_add(added_slices)
            .saturating_add(additional)
            > config.max_slices
        {
            push_slice_limit_warning(warnings, config.max_slices);
        } else {
            *samples = proposed_samples;
            added_slices += additional;
        }
    }

    if selected.values().all(Vec::is_empty) {
        return Ok(());
    }

    let original_slices = std::mem::take(slices);
    for original in original_slices {
        match selected.remove(&original.range) {
            Some(samples) if !samples.is_empty() => {
                slices.extend(isolate_keys_in_slice(original, &samples, trace)?);
            }
            _ => slices.push(original),
        }
    }
    Ok(())
}

fn isolation_part_count(range: SliceRange, samples: &[(SliceKey, Load)]) -> usize {
    if samples.is_empty() {
        return 1;
    }
    let mut count = samples.len();
    let mut cursor = range.start().get() as u128;
    for (key, _) in samples {
        let key = key.get() as u128;
        count += usize::from(cursor < key);
        cursor = key + 1;
    }
    count + usize::from(cursor < range.end())
}

#[derive(Clone, Copy)]
enum IsolatedPart {
    Residual(SliceRange),
    Sampled {
        range: SliceRange,
        key: SliceKey,
        load: Load,
    },
}

fn isolate_keys_in_slice(
    original: WorkingSlice,
    samples: &[(SliceKey, Load)],
    trace: &mut DecisionTrace,
) -> Result<Vec<WorkingSlice>, PolicyError> {
    let mut parts = Vec::with_capacity(isolation_part_count(original.range, samples));
    let mut cursor = original.range.start().get() as u128;
    for (key, load) in samples {
        let key_value = key.get() as u128;
        if cursor < key_value {
            parts.push(IsolatedPart::Residual(range_from_bounds(
                cursor, key_value,
            )?));
        }
        let singleton =
            SliceRange::new(*key, key_value + 1).map_err(PolicyError::InvalidGeneratedRange)?;
        parts.push(IsolatedPart::Sampled {
            range: singleton,
            key: *key,
            load: *load,
        });
        cursor = key_value + 1;
    }
    if cursor < original.range.end() {
        parts.push(IsolatedPart::Residual(range_from_bounds(
            cursor,
            original.range.end(),
        )?));
    }

    let sampled_total = samples.iter().map(|(_, load)| load.get()).sum::<f64>();
    let remaining_load = Load::new((original.load.get() - sampled_total).max(0.0))
        .map_err(PolicyError::InvalidCalculatedLoadValue)?;
    let remaining_size = original.range.size() - samples.len() as u128;
    let residual_count = parts
        .iter()
        .filter(|part| matches!(part, IsolatedPart::Residual(_)))
        .count();
    let mut residual_seen = 0_usize;
    let mut distributed = 0.0;
    let mut replacements = Vec::with_capacity(parts.len());

    for part in parts {
        let (range, load) = match part {
            IsolatedPart::Sampled { range, key, load } => {
                trace.decisions.push(PolicyDecision::HotKeyIsolated {
                    original: original.range,
                    key,
                    isolated: range,
                });
                (range, load)
            }
            IsolatedPart::Residual(range) => {
                residual_seen += 1;
                let load = if residual_seen == residual_count {
                    Load::new((remaining_load.get() - distributed).max(0.0))
                } else {
                    remaining_load.checked_scale(range.size() as f64 / remaining_size as f64)
                }
                .map_err(PolicyError::InvalidCalculatedLoadValue)?;
                distributed += load.get();
                (range, load)
            }
        };
        replacements.push(WorkingSlice {
            range,
            resources: original.resources.clone(),
            load,
            metadata: original.metadata.clone(),
        });
    }
    Ok(replacements)
}

fn range_from_bounds(start: u128, end: u128) -> Result<SliceRange, PolicyError> {
    let start = u64::try_from(start).map_err(|_| PolicyError::InvalidSplitPoint(start))?;
    SliceRange::new(SliceKey::new(start), end).map_err(PolicyError::InvalidGeneratedRange)
}

fn distribute_load(
    load: Load,
    left: SliceRange,
    right: SliceRange,
) -> Result<(Load, Load), PolicyError> {
    let total = left.size() + right.size();
    let left_load = load
        .checked_scale(left.size() as f64 / total as f64)
        .map_err(PolicyError::InvalidCalculatedLoadValue)?;
    let right_load = Load::new((load.get() - left_load.get()).max(0.0))
        .map_err(PolicyError::InvalidCalculatedLoadValue)?;
    Ok((left_load, right_load))
}

fn push_slice_limit_warning(warnings: &mut Vec<PolicyWarning>, maximum: usize) {
    if !warnings
        .iter()
        .any(|warning| matches!(warning, PolicyWarning::SliceLimitReached { .. }))
    {
        warnings.push(PolicyWarning::SliceLimitReached { maximum });
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum PolicyError {
    InvalidBalancingHints(LoadError),
    InvalidDefragmentationBudget(f64),
    InvalidMaximumSlices,
    InvalidPreviousAssignment(String),
    DuplicateResource(ResourceId),
    InvalidEffectiveCapacity(ResourceId),
    UnknownLoadRange(SliceRange),
    DuplicateLoadRange(SliceRange),
    UnknownLoadResource(ResourceId),
    DuplicateLoadResource(ResourceId),
    DuplicateKeySample(SliceKey),
    GenerationExhausted,
    InvalidCalculatedLoad,
    InvalidCalculatedLoadValue(LoadError),
    InvalidGeneratedRange(SliceRangeError),
    InvalidSplitPoint(u128),
    InternalCandidateFailure,
    InvalidOutput(AssignmentValidationError),
}

impl fmt::Display for PolicyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidBalancingHints(error) => {
                write!(formatter, "invalid policy hints: {error}")
            }
            Self::InvalidDefragmentationBudget(value) => write!(
                formatter,
                "defragmentation budget must be finite and in 0..=1, got {value}"
            ),
            Self::InvalidMaximumSlices => write!(formatter, "maximum slices must be positive"),
            Self::InvalidPreviousAssignment(reason) => {
                write!(formatter, "invalid previous assignment: {reason}")
            }
            Self::DuplicateResource(id) => write!(formatter, "duplicate resource {id}"),
            Self::InvalidEffectiveCapacity(id) => write!(
                formatter,
                "effective capacity for resource {id} is not finite"
            ),
            Self::UnknownLoadRange(range) => {
                write!(formatter, "load reports unknown range {range}")
            }
            Self::DuplicateLoadRange(range) => {
                write!(formatter, "load reports range {range} twice")
            }
            Self::UnknownLoadResource(id) => {
                write!(formatter, "load reports unknown resource {id}")
            }
            Self::DuplicateLoadResource(id) => {
                write!(formatter, "load reports resource {id} twice")
            }
            Self::DuplicateKeySample(key) => write!(formatter, "load samples key {key} twice"),
            Self::GenerationExhausted => write!(formatter, "assignment generation is exhausted"),
            Self::InvalidCalculatedLoad => {
                write!(formatter, "calculated resource load is not finite")
            }
            Self::InvalidCalculatedLoadValue(error) => {
                write!(formatter, "invalid calculated load: {error}")
            }
            Self::InvalidGeneratedRange(error) => {
                write!(formatter, "policy generated invalid range: {error}")
            }
            Self::InvalidSplitPoint(point) => {
                write!(formatter, "split point {point} is outside SliceKey")
            }
            Self::InternalCandidateFailure => {
                write!(formatter, "policy could not select a legal candidate")
            }
            Self::InvalidOutput(error) => {
                write!(formatter, "policy produced invalid output: {error}")
            }
        }
    }
}

impl std::error::Error for PolicyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidBalancingHints(error) | Self::InvalidCalculatedLoadValue(error) => {
                Some(error)
            }
            Self::InvalidGeneratedRange(error) => Some(error),
            Self::InvalidOutput(error) => Some(error),
            _ => None,
        }
    }
}
