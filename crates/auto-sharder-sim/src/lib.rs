//! Small deterministic simulation primitives.

use auto_sharder_core::ResourceDescriptor;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct MembershipSimulation {
    steps: Vec<Vec<ResourceDescriptor>>,
    next_step: usize,
}

impl MembershipSimulation {
    pub fn new(steps: Vec<Vec<ResourceDescriptor>>) -> Self {
        Self {
            steps,
            next_step: 0,
        }
    }
}

impl Iterator for MembershipSimulation {
    type Item = Vec<ResourceDescriptor>;

    fn next(&mut self) -> Option<Self::Item> {
        let step = self.steps.get(self.next_step).cloned();
        self.next_step += usize::from(step.is_some());
        step
    }
}
