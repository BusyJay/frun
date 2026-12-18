use super::*;

impl Executor {
    /// Start the workers. Zero workers is invalid.
    pub fn new(workers: usize, policy: Policy) -> io::Result<Self> {
        Self::build(workers, policy)
    }
}
