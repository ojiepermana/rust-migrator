//! Dependency planner for the migrator.

use std::collections::{BTreeMap, BTreeSet};

use migrator_config::MigrationConfig;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanNode {
    pub label: String,
    pub members: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecutionPlan {
    pub total_tables: usize,
    pub total_dependency_edges: usize,
    pub total_stages: usize,
    pub detected_cycles: Vec<Vec<String>>,
    pub migration_groups: usize,
    pub resource_summary: BTreeMap<String, usize>,
    pub stages: Vec<Vec<PlanNode>>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PlanSummary {
    pub total_tables: usize,
    pub total_stages: usize,
    pub detected_cycles: usize,
}

/// Operator-facing classification of every table's runnability.
///
/// The lists are sorted for deterministic output. `ready`/`blocked`/`cyclic`
/// partition the tables (a table is in exactly one), while `grouped` is an
/// orthogonal tag for tables collapsed into a migration group.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunnabilitySummary {
    /// Tables that can start immediately (members of the first stage).
    pub ready: Vec<String>,
    /// Tables that must wait for a dependency (members of a later stage).
    pub blocked: Vec<String>,
    /// Tables that cannot run because they sit in a dependency cycle.
    pub cyclic: Vec<String>,
    /// Tables collapsed into a declared migration group.
    pub grouped: Vec<String>,
    /// `(table, dependency)` pairs naming a dependency that is not a known table.
    /// Empty for any config that loaded, since config rejects dangling
    /// `depends_on`; reported for parity with the Go planner summary.
    pub missing_dependencies: Vec<(String, String)>,
    /// Count of tables per resource class.
    pub resource_summary: BTreeMap<String, usize>,
}

impl ExecutionPlan {
    #[must_use]
    pub fn runnable(&self) -> bool {
        self.detected_cycles.is_empty()
    }

    #[must_use]
    pub fn summary(&self) -> PlanSummary {
        PlanSummary {
            total_tables: self.total_tables,
            total_stages: self.total_stages,
            detected_cycles: self.detected_cycles.len(),
        }
    }

    /// Classify every table for operator triage: ready, blocked on a dependency,
    /// stuck in a cycle, collapsed into a group, plus any dangling dependency and
    /// the per-resource-class counts.
    #[must_use]
    pub fn runnability(&self, config: &MigrationConfig) -> RunnabilitySummary {
        // Members of stage 0 can start now; members of later stages are blocked.
        let mut ready = Vec::new();
        let mut blocked = Vec::new();
        for (index, stage) in self.stages.iter().enumerate() {
            let target = if index == 0 { &mut ready } else { &mut blocked };
            for node in stage {
                target.extend(node.members.iter().cloned());
            }
        }

        // Any table the topological sort could not place is part of a cycle.
        let placed: BTreeSet<&String> = self
            .stages
            .iter()
            .flatten()
            .flat_map(|node| node.members.iter())
            .collect();
        let mut cyclic: Vec<String> = config
            .tables
            .keys()
            .filter(|table| !placed.contains(*table))
            .cloned()
            .collect();

        let mut grouped: Vec<String> = config
            .migration_groups
            .values()
            .flat_map(|group| group.tables.iter().cloned())
            .collect();

        let mut missing_dependencies = Vec::new();
        for (table_name, table) in &config.tables {
            for dependency in &table.depends_on {
                if !config.tables.contains_key(dependency) {
                    missing_dependencies.push((table_name.clone(), dependency.clone()));
                }
            }
        }

        ready.sort();
        blocked.sort();
        cyclic.sort();
        grouped.sort();
        grouped.dedup();
        missing_dependencies.sort();

        RunnabilitySummary {
            ready,
            blocked,
            cyclic,
            grouped,
            missing_dependencies,
            resource_summary: self.resource_summary.clone(),
        }
    }
}

impl PlanSummary {
    pub const fn runnable(self) -> bool {
        self.detected_cycles == 0
    }
}

#[must_use]
pub fn build_plan(config: &MigrationConfig) -> ExecutionPlan {
    let node_members = build_node_members(config);
    let table_to_node = build_table_to_node(&node_members);
    let node_labels = node_members.keys().cloned().collect::<Vec<_>>();

    let mut resource_summary = BTreeMap::new();
    for table in config.tables.values() {
        *resource_summary.entry(table.resource_class.clone()).or_insert(0) += 1;
    }

    let mut outgoing = BTreeMap::<String, BTreeSet<String>>::new();
    let mut in_degree = BTreeMap::<String, usize>::new();
    for label in &node_labels {
        outgoing.insert(label.clone(), BTreeSet::new());
        in_degree.insert(label.clone(), 0);
    }

    for (table_name, table) in &config.tables {
        let node = table_to_node.get(table_name).expect("table node must exist");
        for dependency in &table.depends_on {
            let dependency_node = table_to_node
                .get(dependency)
                .expect("validated dependency must exist");
            if dependency_node == node {
                continue;
            }
            let edges = outgoing.get_mut(dependency_node).expect("edge source must exist");
            if edges.insert(node.clone()) {
                *in_degree.get_mut(node).expect("edge target must exist") += 1;
            }
        }
    }

    let total_dependency_edges = outgoing.values().map(BTreeSet::len).sum();
    let mut stages = Vec::new();
    let mut ready = in_degree
        .iter()
        .filter_map(|(label, degree)| (*degree == 0).then_some(label.clone()))
        .collect::<BTreeSet<_>>();
    let mut remaining = in_degree.keys().cloned().collect::<BTreeSet<_>>();
    let node_lookup = build_node_lookup(node_members);

    while !ready.is_empty() {
        let current_stage = ready.into_iter().collect::<Vec<_>>();
        let mut stage_nodes = Vec::with_capacity(current_stage.len());
        let mut next_ready = BTreeSet::new();

        for label in current_stage {
            remaining.remove(&label);
            stage_nodes.push(node_lookup.get(&label).expect("node must exist").clone());
            if let Some(children) = outgoing.get(&label) {
                for child in children {
                    let degree = in_degree.get_mut(child).expect("child must exist");
                    *degree -= 1;
                    if *degree == 0 {
                        next_ready.insert(child.clone());
                    }
                }
            }
        }

        stages.push(stage_nodes);
        ready = next_ready;
    }

    let detected_cycles = detect_cycles(&remaining, &outgoing);
    let total_stages = stages.len();

    ExecutionPlan {
        total_tables: config.tables.len(),
        total_dependency_edges,
        total_stages,
        detected_cycles,
        migration_groups: config.migration_groups.len(),
        resource_summary,
        stages,
    }
}

fn build_node_members(config: &MigrationConfig) -> BTreeMap<String, Vec<String>> {
    let mut node_members = BTreeMap::new();
    let mut assigned = BTreeSet::new();

    for (group_name, group) in &config.migration_groups {
        let mut members = group.tables.clone();
        members.sort();
        for member in &members {
            assigned.insert(member.clone());
        }
        node_members.insert(group_label(group_name, &members), members);
    }

    for table_name in config.tables.keys() {
        if !assigned.contains(table_name) {
            node_members.insert(table_name.clone(), vec![table_name.clone()]);
        }
    }

    node_members
}

fn build_table_to_node(node_members: &BTreeMap<String, Vec<String>>) -> BTreeMap<String, String> {
    let mut table_to_node = BTreeMap::new();
    for (label, members) in node_members {
        for member in members {
            table_to_node.insert(member.clone(), label.clone());
        }
    }
    table_to_node
}

fn build_node_lookup(node_members: BTreeMap<String, Vec<String>>) -> BTreeMap<String, PlanNode> {
    node_members
        .into_iter()
        .map(|(label, members)| {
            (
                label.clone(),
                PlanNode {
                    label,
                    members,
                },
            )
        })
        .collect()
}

fn group_label(group_name: &str, members: &[String]) -> String {
    format!("group:{group_name}{{[{}]}}", members.join(" "))
}

fn detect_cycles(
    remaining: &BTreeSet<String>,
    outgoing: &BTreeMap<String, BTreeSet<String>>,
) -> Vec<Vec<String>> {
    let mut visited = BTreeSet::new();
    let mut stack = Vec::<String>::new();
    let mut on_stack = BTreeMap::<String, usize>::new();
    let mut seen_cycles = BTreeSet::new();
    let mut cycles = Vec::new();

    for node in remaining {
        if !visited.contains(node) {
            dfs_cycle(
                node,
                remaining,
                outgoing,
                &mut visited,
                &mut stack,
                &mut on_stack,
                &mut seen_cycles,
                &mut cycles,
            );
        }
    }

    cycles
}

fn dfs_cycle(
    node: &str,
    remaining: &BTreeSet<String>,
    outgoing: &BTreeMap<String, BTreeSet<String>>,
    visited: &mut BTreeSet<String>,
    stack: &mut Vec<String>,
    on_stack: &mut BTreeMap<String, usize>,
    seen_cycles: &mut BTreeSet<String>,
    cycles: &mut Vec<Vec<String>>,
) {
    visited.insert(node.to_string());
    on_stack.insert(node.to_string(), stack.len());
    stack.push(node.to_string());

    if let Some(children) = outgoing.get(node) {
        for child in children {
            if !remaining.contains(child) {
                continue;
            }
            if !visited.contains(child) {
                dfs_cycle(
                    child,
                    remaining,
                    outgoing,
                    visited,
                    stack,
                    on_stack,
                    seen_cycles,
                    cycles,
                );
            } else if let Some(start) = on_stack.get(child).copied() {
                let mut cycle = stack[start..].to_vec();
                cycle.push(child.clone());
                let key = canonical_cycle_key(&cycle);
                if seen_cycles.insert(key) {
                    cycles.push(cycle);
                }
            }
        }
    }

    stack.pop();
    on_stack.remove(node);
}

fn canonical_cycle_key(cycle: &[String]) -> String {
    if cycle.len() <= 2 {
        return cycle.join("->");
    }

    let ring = &cycle[..cycle.len() - 1];
    let mut rotations = Vec::with_capacity(ring.len());
    for index in 0..ring.len() {
        let mut rotated = ring[index..].to_vec();
        rotated.extend_from_slice(&ring[..index]);
        rotated.push(rotated[0].clone());
        rotations.push(rotated.join("->"));
    }
    rotations.sort();
    rotations.into_iter().next().unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use migrator_config::load_config_str;

    #[test]
    fn builds_parallel_stages_for_acyclic_plan() {
        let config = load_config_str(
            r#"
project: { name: demo }
runtime: { max_parallel_tables: 2 }
resource_classes:
  small: { max_parallel_tables: 2, max_parallel_chunks: 1 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
tables:
  users:
    source_table: users
    target_table: users
    mode: direct_copy
    resource_class: small
    columns: [{ source: id, target: id, kind: direct }]
  items:
    source_table: items
    target_table: items
    mode: direct_copy
    resource_class: small
    columns: [{ source: id, target: id, kind: direct }]
  transactions:
    source_table: transactions
    target_table: transactions
    mode: direct_copy
    resource_class: small
    depends_on: [users]
    columns: [{ source: id, target: id, kind: direct }]
  transaction_items:
    source_table: transaction_items
    target_table: transaction_items
    mode: direct_copy
    resource_class: small
    depends_on: [transactions, items]
    columns: [{ source: id, target: id, kind: direct }]
"#,
        )
        .expect("config must load");

        let plan = build_plan(&config);

        assert!(plan.runnable());
        assert_eq!(plan.total_stages, 3);
        assert_eq!(plan.stages[0].iter().map(|node| node.label.as_str()).collect::<Vec<_>>(), vec!["items", "users"]);
        assert_eq!(plan.stages[1].iter().map(|node| node.label.as_str()).collect::<Vec<_>>(), vec!["transactions"]);
        assert_eq!(plan.stages[2].iter().map(|node| node.label.as_str()).collect::<Vec<_>>(), vec!["transaction_items"]);
    }

    #[test]
    fn collapses_declared_migration_group() {
        let config = load_config_str(
            r#"
project: { name: demo }
runtime: { max_parallel_tables: 2 }
resource_classes:
  medium: { max_parallel_tables: 2, max_parallel_chunks: 2 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
tables:
  employee:
    source_table: employee
    target_table: employee
    mode: child_with_mapping
    resource_class: medium
    depends_on: [employee_profile]
    primary_key: { source: id_employee, target: id }
    mapping: { table: migration.map_employee, old_column: old_id_employee, new_column: new_employee_id }
    chunk: { type: id_range, column: id_employee, size: 100 }
    columns: [{ source: id_employee, target: id, kind: primary_key_mapping }]
  employee_profile:
    source_table: employee_profile
    target_table: employee_profile
    mode: child_with_mapping
    resource_class: medium
    depends_on: [employee]
    primary_key: { source: id_profile, target: id }
    mapping: { table: migration.map_employee_profile, old_column: old_id_profile, new_column: new_employee_profile_id }
    chunk: { type: id_range, column: id_profile, size: 100 }
    columns: [{ source: id_profile, target: id, kind: primary_key_mapping }]
migration_groups:
  employee_group:
    strategy: load_all_mapping_first
    tables: [employee, employee_profile]
"#,
        )
        .expect("config must load");

        let plan = build_plan(&config);

        assert!(plan.runnable());
        assert_eq!(plan.total_stages, 1);
        assert_eq!(plan.stages[0][0].label, "group:employee_group{[employee employee_profile]}");
    }

    #[test]
    fn reports_cycle_when_no_group_exists() {
        let config = load_config_str(
            r#"
project: { name: demo }
runtime: { max_parallel_tables: 2 }
resource_classes:
  medium: { max_parallel_tables: 2, max_parallel_chunks: 2 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
tables:
  a:
    source_table: a
    target_table: a
    mode: direct_copy
    resource_class: medium
    depends_on: [b]
    columns: [{ source: id, target: id, kind: direct }]
  b:
    source_table: b
    target_table: b
    mode: direct_copy
    resource_class: medium
    depends_on: [a]
    columns: [{ source: id, target: id, kind: direct }]
"#,
        )
        .expect("config must load");

        let plan = build_plan(&config);

        assert!(!plan.runnable());
        assert_eq!(plan.detected_cycles.len(), 1);
        assert_eq!(plan.detected_cycles[0], vec!["a".to_string(), "b".to_string(), "a".to_string()]);
    }

    #[test]
    fn runnability_classifies_ready_blocked_and_resource_summary() {
        let config = load_config_str(
            r#"
project: { name: demo }
runtime: { max_parallel_tables: 2 }
resource_classes:
  small: { max_parallel_tables: 2, max_parallel_chunks: 1 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
tables:
  users:
    source_table: users
    target_table: users
    mode: direct_copy
    resource_class: small
    columns: [{ source: id, target: id, kind: direct }]
  items:
    source_table: items
    target_table: items
    mode: direct_copy
    resource_class: small
    columns: [{ source: id, target: id, kind: direct }]
  transactions:
    source_table: transactions
    target_table: transactions
    mode: direct_copy
    resource_class: small
    depends_on: [users]
    columns: [{ source: id, target: id, kind: direct }]
  transaction_items:
    source_table: transaction_items
    target_table: transaction_items
    mode: direct_copy
    resource_class: small
    depends_on: [transactions, items]
    columns: [{ source: id, target: id, kind: direct }]
"#,
        )
        .expect("config must load");

        let summary = build_plan(&config).runnability(&config);

        assert_eq!(summary.ready, vec!["items", "users"]);
        assert_eq!(summary.blocked, vec!["transaction_items", "transactions"]);
        assert!(summary.cyclic.is_empty());
        assert!(summary.grouped.is_empty());
        assert!(summary.missing_dependencies.is_empty());
        assert_eq!(summary.resource_summary.get("small"), Some(&4));
    }

    #[test]
    fn runnability_lists_grouped_tables_as_ready() {
        let config = load_config_str(
            r#"
project: { name: demo }
runtime: { max_parallel_tables: 2 }
resource_classes:
  medium: { max_parallel_tables: 2, max_parallel_chunks: 2 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
tables:
  employee:
    source_table: employee
    target_table: employee
    mode: child_with_mapping
    resource_class: medium
    depends_on: [employee_profile]
    primary_key: { source: id_employee, target: id }
    mapping: { table: migration.map_employee, old_column: old_id_employee, new_column: new_employee_id }
    chunk: { type: id_range, column: id_employee, size: 100 }
    columns: [{ source: id_employee, target: id, kind: primary_key_mapping }]
  employee_profile:
    source_table: employee_profile
    target_table: employee_profile
    mode: child_with_mapping
    resource_class: medium
    depends_on: [employee]
    primary_key: { source: id_profile, target: id }
    mapping: { table: migration.map_employee_profile, old_column: old_id_profile, new_column: new_employee_profile_id }
    chunk: { type: id_range, column: id_profile, size: 100 }
    columns: [{ source: id_profile, target: id, kind: primary_key_mapping }]
migration_groups:
  employee_group:
    strategy: load_all_mapping_first
    tables: [employee, employee_profile]
"#,
        )
        .expect("config must load");

        let summary = build_plan(&config).runnability(&config);

        assert_eq!(summary.grouped, vec!["employee", "employee_profile"]);
        // The group collapses the internal cycle into one stage-0 node.
        assert_eq!(summary.ready, vec!["employee", "employee_profile"]);
        assert!(summary.cyclic.is_empty());
    }

    #[test]
    fn runnability_reports_cyclic_tables() {
        let config = load_config_str(
            r#"
project: { name: demo }
runtime: { max_parallel_tables: 2 }
resource_classes:
  medium: { max_parallel_tables: 2, max_parallel_chunks: 2 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
tables:
  a:
    source_table: a
    target_table: a
    mode: direct_copy
    resource_class: medium
    depends_on: [b]
    columns: [{ source: id, target: id, kind: direct }]
  b:
    source_table: b
    target_table: b
    mode: direct_copy
    resource_class: medium
    depends_on: [a]
    columns: [{ source: id, target: id, kind: direct }]
"#,
        )
        .expect("config must load");

        let summary = build_plan(&config).runnability(&config);

        assert_eq!(summary.cyclic, vec!["a", "b"]);
        assert!(summary.ready.is_empty());
        assert!(summary.blocked.is_empty());
    }
}