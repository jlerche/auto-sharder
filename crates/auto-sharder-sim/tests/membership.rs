use auto_sharder_sim::MembershipSimulation;

#[test]
fn membership_steps_are_finite_and_repeatable() {
    let expected = vec![vec![], vec![]];
    let simulation = MembershipSimulation::new(expected.clone());
    assert_eq!(simulation.collect::<Vec<_>>(), expected);
}
