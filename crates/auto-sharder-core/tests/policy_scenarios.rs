use std::collections::BTreeMap;

use auto_sharder_core::{
    Assignment, AssignmentProvenance, BalanceAction, BalanceRejection, BalanceSuppression,
    BalancingHints, DecisionTrace, Generation, KEYSPACE_END, KeyLoadSample, Load, LoadReport,
    PolicyConfig, PolicyDecision, PolicyError, PolicyInput, PolicyWarning, ProviderKind,
    ReplicaConstraints, ResourceCapacity, ResourceDescriptor, ResourceId, ResourceLoad,
    ResourceState, RoutingAddress, Slice, SliceLoad, SlicePolicyHints, SliceRange, TargetId,
    ValidationMode, compare_assignments, reconcile,
};

fn resource(name: &str, state: ResourceState) -> ResourceDescriptor {
    ResourceDescriptor {
        id: ResourceId::new(name).unwrap(),
        provider: ProviderKind::KUBERNETES_POD,
        routing: RoutingAddress::dns(format!("{name}.pods"), 8080).unwrap(),
        state,
        capacity: ResourceCapacity::unit(),
    }
}

fn capacity_resource(name: &str, multiplier: f64) -> ResourceDescriptor {
    let mut descriptor = resource(name, ResourceState::Healthy);
    descriptor.capacity = ResourceCapacity::new(None, multiplier, Default::default()).unwrap();
    descriptor
}

fn slice(start: u64, end: u128, resources: &[&str], load: f64) -> Slice {
    Slice::new(
        SliceRange::new(start.into(), end).unwrap(),
        resources
            .iter()
            .map(|resource| ResourceId::new(resource).unwrap())
            .collect(),
        Load::new(load).unwrap(),
        BTreeMap::new(),
    )
}

fn assignment(generation: u64, slices: Vec<Slice>) -> Assignment {
    Assignment::new(
        TargetId::new("payments").unwrap(),
        Generation::new(generation),
        slices,
        AssignmentProvenance::default(),
    )
}

fn config(minimum: usize, maximum: usize) -> PolicyConfig {
    PolicyConfig {
        balancing: BalancingHints {
            max_load_hint: None,
            imbalance_tolerance: 1.0,
            min_replicas: minimum,
            max_replicas: maximum,
            uniform_load_reservation: None,
            churn_budget_fraction: 0.25,
        },
        slice_policy: SlicePolicyHints::new(Load::new(10.0).unwrap(), Load::new(0.1).unwrap(), 1.0)
            .unwrap(),
        minimum_load_for_balancing: Load::ZERO,
        defragmentation_churn_budget_fraction: 0.0,
        max_slices: 100,
        isolate_hot_keys: false,
        urgent_drain: false,
    }
}

fn run(
    previous: &Assignment,
    config: &PolicyConfig,
    resources: &[ResourceDescriptor],
    load_report: &LoadReport,
) -> auto_sharder_core::PolicyOutput {
    reconcile(PolicyInput {
        previous,
        config,
        resources,
        load_report,
    })
    .unwrap()
}

fn has_decision(trace: &DecisionTrace, predicate: impl Fn(&PolicyDecision) -> bool) -> bool {
    trace.decisions.iter().any(predicate)
}

#[test]
fn stable_input_is_a_generation_preserving_no_op() {
    let resources = [resource("a", ResourceState::Healthy)];
    let previous = assignment(7, vec![slice(0, KEYSPACE_END, &["a"], 1.0)]);
    let output = run(&previous, &config(1, 1), &resources, &LoadReport::default());

    assert_eq!(output.assignment, previous);
    assert!(has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::NoChange
    )));
}

#[test]
fn missing_draining_and_unroutable_resources_are_repaired() {
    let healthy = resource("healthy", ResourceState::Healthy);
    let draining = resource("draining", ResourceState::Draining);
    let mut unroutable = resource("unroutable", ResourceState::Healthy);
    unroutable.routing = RoutingAddress::UNAVAILABLE;
    let resources = [healthy, draining, unroutable];
    let previous = assignment(
        1,
        vec![slice(
            0,
            KEYSPACE_END,
            &["missing", "draining", "unroutable"],
            1.0,
        )],
    );
    let mut policy = config(2, 3);
    policy.urgent_drain = true;
    policy.balancing.churn_budget_fraction = 0.0;
    let output = run(&previous, &policy, &resources, &LoadReport::default());

    assert_eq!(
        output.assignment.slices()[0].assigned_resources(),
        &[ResourceId::new("healthy").unwrap()]
    );
    output
        .assignment
        .validate(&resources, policy.replicas(), ValidationMode::SteadyState)
        .unwrap();
    assert!(
        output
            .warnings
            .contains(&PolicyWarning::InsufficientEligibleResources {
                available: 1,
                requested: 2,
            })
    );
    assert!(matches!(
        output.warnings.last(),
        Some(PolicyWarning::SafetyChurnExceededBudget { .. })
    ));
    assert_eq!(
        output
            .trace
            .decisions
            .iter()
            .filter(|decision| matches!(
                decision,
                PolicyDecision::ResourceEvicted { urgent: true, .. }
            ))
            .count(),
        1
    );
}

#[test]
fn empty_cluster_returns_a_valid_unassigned_transition() {
    let previous = assignment(1, vec![slice(0, KEYSPACE_END, &["gone"], 1.0)]);
    let output = run(&previous, &config(1, 2), &[], &LoadReport::default());

    assert!(
        output.assignment.slices()[0]
            .assigned_resources()
            .is_empty()
    );
    output
        .assignment
        .validate(
            &[],
            ReplicaConstraints::new(1, 2),
            ValidationMode::SteadyState,
        )
        .unwrap();
}

#[test]
fn replica_minimum_and_maximum_are_repaired_deterministically() {
    let resources = [
        resource("a", ResourceState::Healthy),
        resource("b", ResourceState::Healthy),
        resource("c", ResourceState::Healthy),
    ];
    let under = assignment(1, vec![slice(0, KEYSPACE_END, &["a"], 1.0)]);
    let under_output = run(&under, &config(2, 2), &resources, &LoadReport::default());
    assert_eq!(under_output.assignment.slices()[0].replica_count(), 2);
    assert!(has_decision(&under_output.trace, |decision| matches!(
        decision,
        PolicyDecision::ReplicaAdded { .. }
    )));

    let over = assignment(1, vec![slice(0, KEYSPACE_END, &["a", "b", "c"], 1.0)]);
    let over_output = run(&over, &config(1, 2), &resources, &LoadReport::default());
    assert_eq!(over_output.assignment.slices()[0].replica_count(), 2);
    assert!(has_decision(&over_output.trace, |decision| matches!(
        decision,
        PolicyDecision::ReplicaRemoved { .. }
    )));
}

#[test]
fn compatible_cold_slices_merge_without_churn() {
    let half = KEYSPACE_END / 2;
    let resources = [resource("a", ResourceState::Healthy)];
    let previous = assignment(
        1,
        vec![
            slice(0, half, &["a"], 0.02),
            slice(half as u64, KEYSPACE_END, &["a"], 0.02),
        ],
    );
    let output = run(&previous, &config(1, 1), &resources, &LoadReport::default());

    assert_eq!(output.assignment.slices().len(), 1);
    assert!(has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::ColdSlicesMerged { moved: None, .. }
    )));
}

#[test]
fn cold_slice_can_move_within_the_separate_defragmentation_budget() {
    let half = KEYSPACE_END / 2;
    let resources = [
        resource("a", ResourceState::Healthy),
        resource("b", ResourceState::Healthy),
    ];
    let previous = assignment(
        1,
        vec![
            slice(0, half, &["a"], 0.02),
            slice(half as u64, KEYSPACE_END, &["b"], 0.02),
        ],
    );
    let mut policy = config(1, 1);
    policy.defragmentation_churn_budget_fraction = 0.5;
    let output = run(&previous, &policy, &resources, &LoadReport::default());

    assert_eq!(output.assignment.slices().len(), 1);
    assert!(has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::ColdSlicesMerged { moved: Some(_), .. }
    )));
}

#[test]
fn cold_non_adjacent_regions_do_not_merge_across_a_hot_slice() {
    let first = KEYSPACE_END / 3;
    let second = first * 2;
    let resources = [resource("a", ResourceState::Healthy)];
    let previous = assignment(
        1,
        vec![
            slice(0, first, &["a"], 0.01),
            slice(first as u64, second, &["a"], 1.0),
            slice(second as u64, KEYSPACE_END, &["a"], 0.01),
        ],
    );
    let output = run(&previous, &config(1, 1), &resources, &LoadReport::default());

    assert_eq!(output.assignment.slices().len(), 3);
    assert!(!has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::ColdSlicesMerged { .. }
    )));
}

#[test]
fn weighted_move_improves_balance_and_honors_churn_budget() {
    let quarter = KEYSPACE_END / 4;
    let resources = [
        resource("a", ResourceState::Healthy),
        resource("b", ResourceState::Healthy),
    ];
    let previous = assignment(
        1,
        (0..4)
            .map(|index| {
                let start = (index as u128 * quarter) as u64;
                let end = (index as u128 + 1) * quarter;
                slice(start, end, &["a"], 1.0)
            })
            .collect(),
    );
    let mut policy = config(1, 1);
    policy.balancing.imbalance_tolerance = 0.0;
    policy.balancing.churn_budget_fraction = 0.25;
    let output = run(&previous, &policy, &resources, &LoadReport::default());
    let movement = compare_assignments(&previous, &output.assignment).unwrap();

    assert!((movement.changed_keyspace_fraction - 0.25).abs() < 1e-12);
    assert!(has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::BalanceMoveAccepted {
            action: BalanceAction::Move { .. },
            imbalance_before,
            imbalance_after,
            ..
        } if imbalance_after < imbalance_before
    )));
    assert!(has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::BalanceMoveRejected {
            reason: BalanceRejection::LowerWeight,
            ..
        }
    )));
}

#[test]
fn resource_aggregate_load_identifies_the_hot_resource() {
    let half = KEYSPACE_END / 2;
    let resources = [
        resource("a", ResourceState::Healthy),
        resource("b", ResourceState::Healthy),
    ];
    let previous = assignment(
        1,
        vec![
            slice(0, half, &["a"], 0.1),
            slice(half as u64, KEYSPACE_END, &["a"], 0.1),
        ],
    );
    let report = LoadReport {
        resources: vec![
            ResourceLoad::new(
                ResourceId::new("a").unwrap(),
                Load::new(8.0).unwrap(),
                Load::new(10.0).unwrap(),
            )
            .unwrap(),
            ResourceLoad::new(ResourceId::new("b").unwrap(), Load::ZERO, Load::ZERO).unwrap(),
        ],
        ..LoadReport::default()
    };
    let mut policy = config(1, 1);
    policy.balancing.imbalance_tolerance = 0.0;
    policy.balancing.churn_budget_fraction = 0.5;
    let output = run(&previous, &policy, &resources, &report);

    assert!(
        output
            .assignment
            .slices()
            .iter()
            .any(|slice| { slice.assigned_resources() == [ResourceId::new("b").unwrap()] })
    );
}

#[test]
fn aggregate_load_offsets_are_anchored_before_lifecycle_moves() {
    let resources = [
        resource("a", ResourceState::Draining),
        resource("b", ResourceState::Healthy),
        resource("c", ResourceState::Healthy),
    ];
    let previous = assignment(1, vec![slice(0, KEYSPACE_END, &["a"], 10.0)]);
    let report = LoadReport {
        resources: vec![
            ResourceLoad::new(
                ResourceId::new("a").unwrap(),
                Load::new(10.0).unwrap(),
                Load::new(10.0).unwrap(),
            )
            .unwrap(),
            ResourceLoad::new(ResourceId::new("b").unwrap(), Load::ZERO, Load::ZERO).unwrap(),
            ResourceLoad::new(ResourceId::new("c").unwrap(), Load::ZERO, Load::ZERO).unwrap(),
        ],
        ..LoadReport::default()
    };
    let mut policy = config(1, 2);
    policy.balancing.imbalance_tolerance = 0.0;
    policy.balancing.churn_budget_fraction = 1.0;
    policy.slice_policy =
        SlicePolicyHints::new(Load::new(100.0).unwrap(), Load::new(0.1).unwrap(), 1.0).unwrap();

    let output = run(&previous, &policy, &resources, &report);

    assert_eq!(output.assignment.slices()[0].replica_count(), 2);
    assert_eq!(
        output.assignment.slices()[0].assigned_resources(),
        &[ResourceId::new("b").unwrap(), ResourceId::new("c").unwrap()]
    );
}

#[test]
fn balancing_normalizes_load_by_heterogeneous_capacity() {
    let quarter = KEYSPACE_END / 4;
    let resources = [
        capacity_resource("small", 1.0),
        capacity_resource("large", 3.0),
    ];
    let previous = assignment(
        1,
        (0..4)
            .map(|index| {
                slice(
                    (index as u128 * quarter) as u64,
                    (index as u128 + 1) * quarter,
                    &["small"],
                    1.0,
                )
            })
            .collect(),
    );
    let mut policy = config(1, 1);
    policy.balancing.imbalance_tolerance = 0.0;
    policy.balancing.churn_budget_fraction = 1.0;
    let output = run(&previous, &policy, &resources, &LoadReport::default());
    let large = ResourceId::new("large").unwrap();

    assert_eq!(
        output
            .assignment
            .slices()
            .iter()
            .filter(|slice| slice.assigned_resources() == [large.clone()])
            .count(),
        3
    );
}

#[test]
fn target_max_load_hint_scales_imbalance_tolerance() {
    let half = KEYSPACE_END / 2;
    let resources = [
        resource("a", ResourceState::Healthy),
        resource("b", ResourceState::Healthy),
    ];
    let previous = assignment(
        1,
        vec![
            slice(0, half, &["a"], 10.0),
            slice(half as u64, KEYSPACE_END, &["a"], 10.0),
        ],
    );
    let mut policy = config(1, 1);
    policy.balancing.max_load_hint = Some(Load::new(100.0).unwrap());
    policy.balancing.imbalance_tolerance = 0.15;
    policy.balancing.churn_budget_fraction = 1.0;
    policy.slice_policy =
        SlicePolicyHints::new(Load::new(100.0).unwrap(), Load::new(0.1).unwrap(), 1.0).unwrap();

    let output = run(&previous, &policy, &resources, &LoadReport::default());

    assert_eq!(output.assignment, previous);
    assert!(has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::BalanceSuppressed {
            reason: BalanceSuppression::WithinTolerance { imbalance, .. }
        } if (*imbalance - 0.1).abs() < f64::EPSILON
    )));
}

#[test]
fn balancing_can_add_a_replica_to_spread_a_hot_slice() {
    let resources = [
        resource("a", ResourceState::Healthy),
        resource("b", ResourceState::Healthy),
    ];
    let previous = assignment(1, vec![slice(0, KEYSPACE_END, &["a"], 4.0)]);
    let mut policy = config(1, 2);
    policy.balancing.imbalance_tolerance = 0.0;
    policy.balancing.churn_budget_fraction = 1.0;
    let output = run(&previous, &policy, &resources, &LoadReport::default());

    assert_eq!(output.assignment.slices()[0].replica_count(), 2);
    assert!(has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::BalanceMoveAccepted {
            action: BalanceAction::Add { .. },
            ..
        }
    )));
}

#[test]
fn low_risk_tolerance_and_limited_budget_suppress_optional_movement() {
    let resources = [
        resource("a", ResourceState::Healthy),
        resource("b", ResourceState::Healthy),
    ];
    let previous = assignment(1, vec![slice(0, KEYSPACE_END, &["a"], 1.0)]);

    let mut low_risk = config(1, 1);
    low_risk.minimum_load_for_balancing = Load::new(2.0).unwrap();
    let output = run(&previous, &low_risk, &resources, &LoadReport::default());
    assert!(has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::BalanceSuppressed {
            reason: BalanceSuppression::BelowRiskThreshold { .. }
        }
    )));

    let mut limited_budget = config(1, 1);
    limited_budget.balancing.imbalance_tolerance = 0.0;
    limited_budget.balancing.churn_budget_fraction = 0.1;
    let half = KEYSPACE_END / 2;
    let imbalanced = assignment(
        1,
        vec![
            slice(0, half, &["a"], 1.0),
            slice(half as u64, KEYSPACE_END, &["a"], 1.0),
        ],
    );
    let output = run(
        &imbalanced,
        &limited_budget,
        &resources,
        &LoadReport::default(),
    );
    assert!(has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::BalanceMoveRejected {
            reason: BalanceRejection::ChurnBudget,
            ..
        }
    )));
    assert!(has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::BalanceSuppressed {
            reason: BalanceSuppression::ChurnBudgetExhausted { .. }
        }
    )));
}

#[test]
fn uniform_reservation_and_capacity_shortfall_are_observable() {
    let resources = [
        resource("a", ResourceState::Healthy),
        resource("b", ResourceState::Healthy),
    ];
    let previous = assignment(1, vec![slice(0, KEYSPACE_END, &["a"], 0.0)]);
    let mut policy = config(1, 1);
    policy.balancing.uniform_load_reservation = Some(Load::new(3.0).unwrap());
    policy.balancing.max_load_hint = Some(Load::new(1.0).unwrap());
    policy.slice_policy =
        SlicePolicyHints::new(Load::new(10.0).unwrap(), Load::new(0.1).unwrap(), 1.0).unwrap();
    let output = run(&previous, &policy, &resources, &LoadReport::default());

    assert_eq!(output.assignment.slices()[0].load().get(), 3.0);
    assert!(has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::UniformLoadReserved { reserved, .. } if reserved.get() == 3.0
    )));
    assert!(
        output
            .warnings
            .contains(&PolicyWarning::InsufficientCapacity {
                offered: Load::new(3.0).unwrap(),
                configured_capacity: Load::new(2.0).unwrap(),
            })
    );
}

#[test]
fn lower_resource_aggregates_do_not_cancel_uniform_reservation() {
    let half = KEYSPACE_END / 2;
    let resources = [
        resource("a", ResourceState::Healthy),
        resource("b", ResourceState::Healthy),
    ];
    let previous = assignment(
        1,
        vec![
            slice(0, half, &["a"], 0.0),
            slice(half as u64, KEYSPACE_END, &["a"], 0.0),
        ],
    );
    let report = LoadReport {
        resources: vec![
            ResourceLoad::new(ResourceId::new("a").unwrap(), Load::ZERO, Load::ZERO).unwrap(),
            ResourceLoad::new(ResourceId::new("b").unwrap(), Load::ZERO, Load::ZERO).unwrap(),
        ],
        ..LoadReport::default()
    };
    let mut policy = config(1, 1);
    policy.balancing.uniform_load_reservation = Some(Load::new(4.0).unwrap());
    policy.balancing.imbalance_tolerance = 0.0;
    policy.balancing.churn_budget_fraction = 0.5;
    policy.slice_policy =
        SlicePolicyHints::new(Load::new(100.0).unwrap(), Load::new(0.1).unwrap(), 1.0).unwrap();

    let output = run(&previous, &policy, &resources, &report);

    assert_eq!(
        output
            .assignment
            .slices()
            .iter()
            .filter(|slice| slice.assigned_resources() == [ResourceId::new("b").unwrap()])
            .count(),
        1
    );
}

#[test]
fn cold_reports_merge_slices_after_a_load_spike_recedes() {
    let half = KEYSPACE_END / 2;
    let resources = [resource("a", ResourceState::Healthy)];
    let previous = assignment(
        1,
        vec![
            slice(0, half, &["a"], 10.0),
            slice(half as u64, KEYSPACE_END, &["a"], 10.0),
        ],
    );
    let report = LoadReport {
        slices: previous
            .slices()
            .iter()
            .map(|slice| {
                SliceLoad::new(
                    slice.range(),
                    Load::new(0.01).unwrap(),
                    Load::new(0.02).unwrap(),
                )
                .unwrap()
            })
            .collect(),
        ..LoadReport::default()
    };
    let output = run(&previous, &config(1, 1), &resources, &report);

    assert_eq!(output.assignment.slices().len(), 1);
    assert_eq!(output.assignment.slices()[0].load().get(), 0.04);
}

#[test]
fn hot_slices_split_without_changing_their_replica_set() {
    let resources = [resource("a", ResourceState::Healthy)];
    let previous = assignment(1, vec![slice(0, KEYSPACE_END, &["a"], 20.0)]);
    let mut policy = config(1, 1);
    policy.max_slices = 2;
    let output = run(&previous, &policy, &resources, &LoadReport::default());

    assert_eq!(output.assignment.slices().len(), 2);
    assert!(
        output
            .assignment
            .slices()
            .iter()
            .all(|slice| { slice.assigned_resources() == [ResourceId::new("a").unwrap()] })
    );
    assert!(has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::SliceSplit { .. }
    )));
}

#[test]
fn sampled_hot_key_is_isolated_as_a_singleton_range() {
    let resources = [resource("a", ResourceState::Healthy)];
    let previous = assignment(1, vec![slice(0, KEYSPACE_END, &["a"], 20.0)]);
    let key = 42_u64.into();
    let report = LoadReport {
        sampled_keys: vec![
            KeyLoadSample::new(key, Load::new(12.0).unwrap(), Load::new(15.0).unwrap()).unwrap(),
        ],
        ..LoadReport::default()
    };
    let mut policy = config(1, 1);
    policy.isolate_hot_keys = true;
    policy.max_slices = 3;
    let output = run(&previous, &policy, &resources, &report);

    let isolated = output.assignment.slice_for_key(key).unwrap();
    assert_eq!(isolated.range().size(), 1);
    assert_eq!(isolated.load().get(), 15.0);
    assert!(has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::HotKeyIsolated { key: isolated, .. } if *isolated == key
    )));
}

#[test]
fn load_report_collection_order_does_not_change_policy_output() {
    let resources = [
        resource("a", ResourceState::Healthy),
        resource("b", ResourceState::Healthy),
    ];
    let previous = assignment(1, vec![slice(0, KEYSPACE_END, &["a"], 30.0)]);
    let low_key = (KEYSPACE_END / 4) as u64;
    let high_key = (KEYSPACE_END * 3 / 4) as u64;
    let slice_load = SliceLoad::new(
        SliceRange::full(),
        Load::new(20.0).unwrap(),
        Load::new(30.0).unwrap(),
    )
    .unwrap();
    let a_load = ResourceLoad::new(
        ResourceId::new("a").unwrap(),
        Load::new(20.0).unwrap(),
        Load::new(30.0).unwrap(),
    )
    .unwrap();
    let b_load = ResourceLoad::new(ResourceId::new("b").unwrap(), Load::ZERO, Load::ZERO).unwrap();
    let low_sample = KeyLoadSample::new(
        low_key.into(),
        Load::new(10.0).unwrap(),
        Load::new(12.0).unwrap(),
    )
    .unwrap();
    let high_sample = KeyLoadSample::new(
        high_key.into(),
        Load::new(10.0).unwrap(),
        Load::new(12.0).unwrap(),
    )
    .unwrap();
    let ordered = LoadReport {
        slices: vec![slice_load.clone()],
        resources: vec![a_load.clone(), b_load.clone()],
        sampled_keys: vec![low_sample.clone(), high_sample.clone()],
    };
    let reversed = LoadReport {
        slices: vec![slice_load],
        resources: vec![b_load, a_load],
        sampled_keys: vec![high_sample, low_sample],
    };
    let mut policy = config(1, 1);
    policy.isolate_hot_keys = true;
    policy.max_slices = 3;
    policy.minimum_load_for_balancing = Load::new(100.0).unwrap();

    assert_eq!(
        run(&previous, &policy, &resources, &ordered),
        run(&previous, &policy, &resources, &reversed)
    );
}

#[test]
fn multiple_hot_key_samples_preserve_parent_load_without_order_artifacts() {
    let resources = [resource("a", ResourceState::Healthy)];
    let previous = assignment(1, vec![slice(0, KEYSPACE_END, &["a"], 100.0)]);
    let report = LoadReport {
        sampled_keys: vec![
            KeyLoadSample::new(
                ((KEYSPACE_END / 4) as u64).into(),
                Load::new(60.0).unwrap(),
                Load::new(60.0).unwrap(),
            )
            .unwrap(),
            KeyLoadSample::new(
                ((KEYSPACE_END * 3 / 4) as u64).into(),
                Load::new(40.0).unwrap(),
                Load::new(40.0).unwrap(),
            )
            .unwrap(),
        ],
        ..LoadReport::default()
    };
    let mut policy = config(1, 1);
    policy.isolate_hot_keys = true;
    policy.max_slices = 5;
    policy.minimum_load_for_balancing = Load::new(1_000.0).unwrap();

    let output = run(&previous, &policy, &resources, &report);
    let total = output
        .assignment
        .slices()
        .iter()
        .map(|slice| slice.load().get())
        .sum::<f64>();

    assert_eq!(output.assignment.slices().len(), 5);
    assert!((total - 100.0).abs() < f64::EPSILON);
}

#[test]
fn sampled_load_contributes_to_capacity_warnings() {
    let resources = [resource("a", ResourceState::Healthy)];
    let previous = assignment(1, vec![slice(0, KEYSPACE_END, &["a"], 0.0)]);
    let report = LoadReport {
        sampled_keys: vec![
            KeyLoadSample::new(
                42_u64.into(),
                Load::new(15.0).unwrap(),
                Load::new(15.0).unwrap(),
            )
            .unwrap(),
        ],
        ..LoadReport::default()
    };
    let mut policy = config(1, 1);
    policy.balancing.max_load_hint = Some(Load::new(1.0).unwrap());

    let output = run(&previous, &policy, &resources, &report);

    assert!(
        output
            .warnings
            .contains(&PolicyWarning::InsufficientCapacity {
                offered: Load::new(15.0).unwrap(),
                configured_capacity: Load::new(1.0).unwrap(),
            })
    );
}

#[test]
fn sampled_load_updates_an_existing_singleton_and_allows_cold_merge() {
    let key = 42_u64;
    let resources = [resource("a", ResourceState::Healthy)];
    let previous = assignment(
        1,
        vec![
            slice(0, key as u128, &["a"], 0.01),
            slice(key, key as u128 + 1, &["a"], 15.0),
            slice(key + 1, KEYSPACE_END, &["a"], 0.01),
        ],
    );
    let report = LoadReport {
        sampled_keys: vec![
            KeyLoadSample::new(
                key.into(),
                Load::new(0.01).unwrap(),
                Load::new(0.02).unwrap(),
            )
            .unwrap(),
        ],
        ..LoadReport::default()
    };
    let mut policy = config(1, 1);
    policy.isolate_hot_keys = true;
    policy.minimum_load_for_balancing = Load::new(100.0).unwrap();

    let output = run(&previous, &policy, &resources, &report);

    assert_eq!(output.assignment.slices().len(), 1);
    assert!((output.assignment.slices()[0].load().get() - 0.04).abs() < f64::EPSILON);
}

#[test]
fn an_isolated_hot_key_can_gain_a_replica_on_the_next_round() {
    let resources = [
        resource("a", ResourceState::Healthy),
        resource("b", ResourceState::Healthy),
    ];
    let previous = assignment(1, vec![slice(0, KEYSPACE_END, &["a"], 20.0)]);
    let key = 42_u64.into();
    let first_report = LoadReport {
        sampled_keys: vec![
            KeyLoadSample::new(key, Load::new(12.0).unwrap(), Load::new(15.0).unwrap()).unwrap(),
        ],
        ..LoadReport::default()
    };
    let mut first_policy = config(1, 2);
    first_policy.isolate_hot_keys = true;
    first_policy.max_slices = 3;
    first_policy.minimum_load_for_balancing = Load::new(100.0).unwrap();
    let first = run(&previous, &first_policy, &resources, &first_report);
    assert_eq!(
        first.assignment.slice_for_key(key).unwrap().replica_count(),
        1
    );

    let mut second_policy = config(1, 2);
    second_policy.balancing.imbalance_tolerance = 0.0;
    second_policy.balancing.churn_budget_fraction = 0.01;
    second_policy.balancing.max_load_hint = Some(Load::new(1.0).unwrap());
    second_policy.max_slices = 3;
    let second = run(
        &first.assignment,
        &second_policy,
        &resources,
        &LoadReport::default(),
    );

    assert_eq!(
        second
            .assignment
            .slice_for_key(key)
            .unwrap()
            .replica_count(),
        2
    );
}

#[test]
fn rolling_drains_evict_one_resource_at_a_time() {
    let half = KEYSPACE_END / 2;
    let previous = assignment(
        1,
        vec![
            slice(0, half, &["a"], 1.0),
            slice(half as u64, KEYSPACE_END, &["b"], 1.0),
        ],
    );
    let first_resources = [
        resource("a", ResourceState::Draining),
        resource("b", ResourceState::Healthy),
        resource("c", ResourceState::Healthy),
    ];
    let mut policy = config(1, 1);
    policy.minimum_load_for_balancing = Load::new(100.0).unwrap();
    let first = run(&previous, &policy, &first_resources, &LoadReport::default());
    assert!(first.assignment.slices().iter().all(|slice| {
        !slice
            .assigned_resources()
            .contains(&ResourceId::new("a").unwrap())
    }));

    let second_resources = [
        resource("a", ResourceState::Healthy),
        resource("b", ResourceState::Draining),
        resource("c", ResourceState::Healthy),
    ];
    let second = run(
        &first.assignment,
        &policy,
        &second_resources,
        &LoadReport::default(),
    );
    assert!(second.assignment.slices().iter().all(|slice| {
        !slice
            .assigned_resources()
            .contains(&ResourceId::new("b").unwrap())
    }));
}

#[test]
fn slice_limit_blocks_splitting_with_a_typed_warning() {
    let resources = [resource("a", ResourceState::Healthy)];
    let previous = assignment(1, vec![slice(0, KEYSPACE_END, &["a"], 20.0)]);
    let mut policy = config(1, 1);
    policy.max_slices = 1;
    let output = run(&previous, &policy, &resources, &LoadReport::default());

    assert_eq!(output.assignment, previous);
    assert_eq!(
        output.warnings,
        vec![PolicyWarning::SliceLimitReached { maximum: 1 }]
    );
}

#[test]
fn slice_limit_accounts_for_unprocessed_slices() {
    let half = KEYSPACE_END / 2;
    let resources = [resource("a", ResourceState::Healthy)];
    let previous = assignment(
        1,
        vec![
            slice(0, half, &["a"], 20.0),
            slice(half as u64, KEYSPACE_END, &["a"], 20.0),
        ],
    );
    let mut policy = config(1, 1);
    policy.max_slices = 2;
    let output = run(&previous, &policy, &resources, &LoadReport::default());

    assert_eq!(output.assignment.slices().len(), 2);
    assert_eq!(
        output.warnings,
        vec![PolicyWarning::SliceLimitReached { maximum: 2 }]
    );
}

#[test]
fn offered_slice_load_updates_assignment_and_drives_classification() {
    let resources = [resource("a", ResourceState::Healthy)];
    let previous = assignment(1, vec![slice(0, KEYSPACE_END, &["a"], 1.0)]);
    let report = LoadReport {
        slices: vec![
            SliceLoad::new(
                SliceRange::full(),
                Load::new(8.0).unwrap(),
                Load::new(20.0).unwrap(),
            )
            .unwrap(),
        ],
        ..LoadReport::default()
    };
    let output = run(&previous, &config(1, 1), &resources, &report);

    assert_eq!(output.assignment.generation(), Generation::new(2));
    assert_eq!(output.assignment.slices().len(), 2);
    assert!(has_decision(&output.trace, |decision| matches!(
        decision,
        PolicyDecision::LoadUpdated { offered, .. } if offered.get() == 20.0
    )));
}

#[test]
fn malformed_policy_inputs_return_typed_errors() {
    let descriptor = resource("a", ResourceState::Healthy);
    let previous = assignment(1, vec![slice(0, KEYSPACE_END, &["a"], 1.0)]);

    let mut invalid_config = config(1, 1);
    invalid_config.defragmentation_churn_budget_fraction = f64::NAN;
    assert!(matches!(
        reconcile(PolicyInput {
            previous: &previous,
            config: &invalid_config,
            resources: std::slice::from_ref(&descriptor),
            load_report: &LoadReport::default(),
        }),
        Err(PolicyError::InvalidDefragmentationBudget(_))
    ));

    let duplicate_report = LoadReport {
        slices: vec![
            SliceLoad::new(SliceRange::full(), Load::ZERO, Load::ZERO).unwrap(),
            SliceLoad::new(SliceRange::full(), Load::ZERO, Load::ZERO).unwrap(),
        ],
        ..LoadReport::default()
    };
    assert!(matches!(
        reconcile(PolicyInput {
            previous: &previous,
            config: &config(1, 1),
            resources: std::slice::from_ref(&descriptor),
            load_report: &duplicate_report,
        }),
        Err(PolicyError::DuplicateLoadRange(_))
    ));

    assert!(matches!(
        reconcile(PolicyInput {
            previous: &previous,
            config: &config(1, 1),
            resources: &[descriptor.clone(), descriptor],
            load_report: &LoadReport::default(),
        }),
        Err(PolicyError::DuplicateResource(_))
    ));

    let mut overflowing_capacity = resource("overflow", ResourceState::Healthy);
    overflowing_capacity.capacity =
        ResourceCapacity::new(None, f64::MAX, Default::default()).unwrap();
    let mut overflow_config = config(1, 1);
    overflow_config.balancing.max_load_hint = Some(Load::new(f64::MAX).unwrap());
    assert!(matches!(
        reconcile(PolicyInput {
            previous: &previous,
            config: &overflow_config,
            resources: &[overflowing_capacity],
            load_report: &LoadReport::default(),
        }),
        Err(PolicyError::InvalidEffectiveCapacity(_))
    ));
}
