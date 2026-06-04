#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SchedulerLimits {
    pub max_parallel_tables: usize,
    pub max_parallel_independent_tables: usize,
    pub max_parallel_chunks: usize,
}

impl SchedulerLimits {
    pub const fn bounded(self) -> bool {
        self.max_parallel_tables > 0 && self.max_parallel_chunks > 0
    }
}