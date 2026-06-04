#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValidationKind {
    Count,
    MappingCompleteness,
    RelationIntegrity,
    OrphanCheck,
    Aggregate,
}