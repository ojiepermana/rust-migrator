//! Bounded scheduling helpers for selecting ready tables without exceeding runtime limits.

use std::collections::BTreeMap;

use migrator_config::MigrationConfig;
use thiserror::Error;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SchedulerLimits {
    pub max_parallel_tables: usize,
    pub max_parallel_independent_tables: usize,
    pub max_parallel_chunks: usize,
}

impl SchedulerLimits {
    #[must_use]
    pub const fn bounded(self) -> bool {
        self.max_parallel_tables > 0 && self.max_parallel_chunks > 0
    }

    /// Build global scheduler limits from validated runtime and resource-class config.
    ///
    /// # Errors
    ///
    /// Returns [`SchedulerError`] when runtime limits are missing.
    pub fn from_config(config: &MigrationConfig) -> Result<Self, SchedulerError> {
        let runtime = config
            .runtime
            .as_ref()
            .ok_or(SchedulerError::MissingRuntimeConfig)?;
        let max_parallel_tables = runtime
            .max_parallel_tables
            .ok_or(SchedulerError::MissingMaxParallelTables)? as usize;
        let max_parallel_independent_tables = match runtime.max_parallel_independent_tables.unwrap_or(-1) {
            -1 => max_parallel_tables,
            value if value >= 0 => value as usize,
            _ => 0,
        };
        let max_parallel_chunks = config
            .resource_classes
            .values()
            .filter_map(|class| class.max_parallel_chunks)
            .max()
            .unwrap_or(0) as usize;

        Ok(Self {
            max_parallel_tables,
            max_parallel_independent_tables,
            max_parallel_chunks,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerCandidate {
    pub table: String,
    pub resource_class: String,
    pub independent: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleDecision {
    pub selected: Vec<String>,
    pub blocked_global: Vec<String>,
    pub blocked_independent: Vec<String>,
    pub blocked_resource_class: Vec<String>,
    pub class_usage: BTreeMap<String, usize>,
}

impl ScheduleDecision {
    #[must_use]
    pub fn blocked(&self) -> Vec<String> {
        let mut blocked = self.blocked_global.clone();
        blocked.extend(self.blocked_independent.clone());
        blocked.extend(self.blocked_resource_class.clone());
        blocked
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SchedulerError {
    #[error("runtime config is required for scheduler limits")]
    MissingRuntimeConfig,
    #[error("runtime.max_parallel_tables is required for scheduler limits")]
    MissingMaxParallelTables,
    #[error("unknown resource class `{resource_class}`")]
    UnknownResourceClass { resource_class: String },
}

/// Select ready tables without exceeding global, independent, or per-class limits.
///
/// # Errors
///
/// Returns [`SchedulerError`] when a candidate references an unknown resource class.
pub fn schedule_ready_tables(
    config: &MigrationConfig,
    limits: SchedulerLimits,
    candidates: &[SchedulerCandidate],
) -> Result<ScheduleDecision, SchedulerError> {
    let mut selected = Vec::new();
    let mut blocked_global = Vec::new();
    let mut blocked_independent = Vec::new();
    let mut blocked_resource_class = Vec::new();
    let mut class_usage = BTreeMap::new();
    let mut independent_selected = 0usize;

    for candidate in candidates {
        let class_limit = config
            .resource_classes
            .get(&candidate.resource_class)
            .ok_or_else(|| SchedulerError::UnknownResourceClass {
                resource_class: candidate.resource_class.clone(),
            })?
            .max_parallel_tables
            .unwrap_or(0) as usize;
        let class_used = class_usage.get(&candidate.resource_class).copied().unwrap_or(0);

        if selected.len() >= limits.max_parallel_tables {
            blocked_global.push(candidate.table.clone());
            continue;
        }
        if candidate.independent && independent_selected >= limits.max_parallel_independent_tables {
            blocked_independent.push(candidate.table.clone());
            continue;
        }
        if class_limit > 0 && class_used >= class_limit {
            blocked_resource_class.push(candidate.table.clone());
            continue;
        }

        selected.push(candidate.table.clone());
        *class_usage.entry(candidate.resource_class.clone()).or_insert(0) += 1;
        if candidate.independent {
            independent_selected += 1;
        }
    }

    Ok(ScheduleDecision {
        selected,
        blocked_global,
        blocked_independent,
        blocked_resource_class,
        class_usage,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use migrator_config::load_config_str;

    #[test]
    fn builds_limits_from_runtime_and_resource_classes() -> Result<(), Box<dyn std::error::Error>> {
        let config = load_config_str(
            r#"
project: { name: demo }
runtime:
  max_parallel_tables: 4
  max_parallel_independent_tables: 2
resource_classes:
  small: { max_parallel_tables: 2, max_parallel_chunks: 1 }
  huge: { max_parallel_tables: 1, max_parallel_chunks: 8 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
tables:
    users:
        source_table: users
        target_table: users
        mysql_source: default
        mode: direct_copy
        resource_class: small
        columns: [{ source: id, target: id, kind: direct }]
"#,
        )?;

        let limits = SchedulerLimits::from_config(&config)?;
        assert_eq!(limits.max_parallel_tables, 4);
        assert_eq!(limits.max_parallel_independent_tables, 2);
        assert_eq!(limits.max_parallel_chunks, 8);
        assert!(limits.bounded());
        Ok(())
    }

    #[test]
    fn respects_global_independent_and_class_limits() -> Result<(), Box<dyn std::error::Error>> {
                let config = migrator_config::MigrationConfig {
                        runtime: Some(migrator_config::RuntimeConfig {
                                max_parallel_tables: Some(3),
                                max_parallel_independent_tables: Some(1),
                                ..Default::default()
                        }),
                        resource_classes: std::collections::BTreeMap::from([
                                (
                                        "small".to_string(),
                                        migrator_config::ResourceClassConfig {
                                                max_parallel_tables: Some(1),
                                                max_parallel_chunks: Some(1),
                                        },
                                ),
                                (
                                        "medium".to_string(),
                                        migrator_config::ResourceClassConfig {
                                                max_parallel_tables: Some(2),
                                                max_parallel_chunks: Some(2),
                                        },
                                ),
                        ]),
                        ..Default::default()
                };

        let decision = schedule_ready_tables(
            &config,
            SchedulerLimits::from_config(&config)?,
            &[
                SchedulerCandidate {
                    table: "countries".to_string(),
                    resource_class: "small".to_string(),
                    independent: true,
                },
                SchedulerCandidate {
                    table: "users".to_string(),
                    resource_class: "small".to_string(),
                    independent: true,
                },
                SchedulerCandidate {
                    table: "transactions".to_string(),
                    resource_class: "medium".to_string(),
                    independent: false,
                },
                SchedulerCandidate {
                    table: "items".to_string(),
                    resource_class: "medium".to_string(),
                    independent: false,
                },
            ],
        )?;

        assert_eq!(decision.selected, vec!["countries", "transactions", "items"]);
        assert_eq!(decision.blocked_independent, vec!["users"]);
        assert!(decision.blocked_global.is_empty());
        assert!(decision.blocked_resource_class.is_empty());
        assert_eq!(decision.class_usage.get("small"), Some(&1));
        assert_eq!(decision.class_usage.get("medium"), Some(&2));
        Ok(())
    }
}