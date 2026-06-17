//! Validation planning for source/target consistency checks.

use migrator_config::{ColumnConfig, ColumnKind, MigrationConfig, TableConfig};
use migrator_sqlbuilder::{quote_mysql_identifier, quote_postgres_identifier, SqlBuilderError};
use thiserror::Error;

const DEFAULT_MAPPING_SCHEMA: &str = "migration";
const DEFAULT_TARGET_SCHEMA: &str = "public";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValidationKind {
    Count,
    MappingCompleteness,
    RelationIntegrity,
    OrphanCheck,
    Aggregate,
}

impl ValidationKind {
    #[must_use]
    pub const fn check_name(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::MappingCompleteness => "mapping_completeness",
            Self::RelationIntegrity => "relation_integrity",
            Self::OrphanCheck => "orphan_check",
            Self::Aggregate => "aggregate",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableValidationPlan {
    pub table: String,
    pub report_table: String,
    pub checks: Vec<ValidationCheck>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValidationCheck {
    Count(CountValidationPlan),
    MappingCompleteness(MappingCompletenessPlan),
    RelationIntegrity(RelationIntegrityPlan),
    OrphanCheck(OrphanCheckPlan),
    Aggregate(AggregateValidationPlan),
}

impl ValidationCheck {
    #[must_use]
    pub const fn kind(&self) -> ValidationKind {
        match self {
            Self::Count(_) => ValidationKind::Count,
            Self::MappingCompleteness(_) => ValidationKind::MappingCompleteness,
            Self::RelationIntegrity(_) => ValidationKind::RelationIntegrity,
            Self::OrphanCheck(_) => ValidationKind::OrphanCheck,
            Self::Aggregate(_) => ValidationKind::Aggregate,
        }
    }

    #[must_use]
    pub fn report_name(&self) -> &str {
        match self {
            Self::Count(plan) => &plan.report_name,
            Self::MappingCompleteness(plan) => &plan.report_name,
            Self::RelationIntegrity(plan) => &plan.report_name,
            Self::OrphanCheck(plan) => &plan.report_name,
            Self::Aggregate(plan) => &plan.report_name,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CountValidationPlan {
    pub report_name: String,
    pub source_sql: String,
    pub target_sql: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappingCompletenessPlan {
    pub report_name: String,
    pub source_sql: String,
    pub target_sql: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationIntegrityPlan {
    pub report_name: String,
    pub target_sql: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrphanCheckPlan {
    pub report_name: String,
    pub target_sql: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggregateValidationPlan {
    pub report_name: String,
    pub source_sql: String,
    pub target_sql: String,
}

#[derive(Debug, Error)]
pub enum ValidatorError {
    #[error("unknown table `{table}`")]
    UnknownTable { table: String },
    #[error(transparent)]
    Sql(#[from] SqlBuilderError),
}

/// Build the validation plan for a single table.
///
/// # Errors
///
/// Returns [`ValidatorError`] when the table is missing or identifiers are unsafe.
pub fn build_table_validation_plan(
    config: &MigrationConfig,
    table_name: &str,
) -> Result<TableValidationPlan, ValidatorError> {
    let Some(table) = config.tables.get(table_name) else {
        return Err(ValidatorError::UnknownTable {
            table: table_name.to_string(),
        });
    };

    let mapping_schema = table
        .mapping_schema
        .as_deref()
        .or_else(|| {
            config
                .defaults
                .as_ref()
                .and_then(|defaults| defaults.mapping_schema.as_deref())
        })
        .unwrap_or(DEFAULT_MAPPING_SCHEMA);
    let target_schema = table
        .target_schema
        .as_deref()
        .or_else(|| {
            config
                .defaults
                .as_ref()
                .and_then(|defaults| defaults.target_schema.as_deref())
        })
        .unwrap_or(DEFAULT_TARGET_SCHEMA);
    let target_table = format!("{target_schema}.{}", table.target_table);
    let source_count_sql = build_source_count_sql(&table.source_table, table.source_filter.as_deref())?;
    let mut checks = Vec::with_capacity(3 + table.foreign_keys.len() + table.columns.len());

    checks.push(ValidationCheck::Count(CountValidationPlan {
        report_name: ValidationKind::Count.check_name().to_string(),
        source_sql: source_count_sql.clone(),
        target_sql: build_target_count_sql(&target_table)?,
    }));

    if let Some(mapping) = &table.mapping {
        checks.push(ValidationCheck::MappingCompleteness(MappingCompletenessPlan {
            report_name: ValidationKind::MappingCompleteness.check_name().to_string(),
            source_sql: source_count_sql.clone(),
            target_sql: build_target_count_sql(&mapping.table)?,
        }));

        if let Some(primary_key) = &table.primary_key {
            checks.push(ValidationCheck::RelationIntegrity(RelationIntegrityPlan {
                report_name: ValidationKind::RelationIntegrity.check_name().to_string(),
                target_sql: build_relation_integrity_sql(
                    &target_table,
                    &primary_key.target,
                    &mapping.table,
                    &mapping.new_column,
                )?,
            }));
        }
    }

    for foreign_key in &table.foreign_keys {
        checks.push(ValidationCheck::OrphanCheck(OrphanCheckPlan {
            report_name: format!(
                "{}.{}",
                ValidationKind::OrphanCheck.check_name(),
                foreign_key.target_column
            ),
            target_sql: build_orphan_check_sql(
                &target_table,
                &foreign_key.target_column,
                &foreign_key.mapping_table,
                &foreign_key.mapping_new_column,
            )?,
        }));
    }

    for column in aggregate_columns(table) {
        let Some(source_column) = column.source.as_deref() else {
            continue;
        };

        checks.push(ValidationCheck::Aggregate(AggregateValidationPlan {
            report_name: format!(
                "{}.sum.{}",
                ValidationKind::Aggregate.check_name(),
                column.target
            ),
            source_sql: build_source_sum_sql(
                &table.source_table,
                table.source_filter.as_deref(),
                source_column,
            )?,
            target_sql: build_target_sum_sql(&target_table, &column.target)?,
        }));
    }

    Ok(TableValidationPlan {
        table: table_name.to_string(),
        report_table: format!("{mapping_schema}.validation_report"),
        checks,
    })
}

/// Build a `COUNT(*)` query for the configured MySQL source table.
///
/// # Errors
///
/// Returns [`SqlBuilderError`] when the table identifier is unsafe.
pub fn build_source_count_sql(
    source_table: &str,
    source_filter: Option<&str>,
) -> Result<String, SqlBuilderError> {
    let source_table = quote_mysql_identifier(source_table)?;
    let mut sql = format!("SELECT COUNT(*) FROM {source_table} AS src");
    if let Some(source_filter) = source_filter {
        sql.push_str(" WHERE (");
        sql.push_str(source_filter);
        sql.push(')');
    }
    Ok(sql)
}

/// Build a `COUNT(*)` query for the configured PostgreSQL target table.
///
/// # Errors
///
/// Returns [`SqlBuilderError`] when the table identifier is unsafe.
pub fn build_target_count_sql(target_table: &str) -> Result<String, SqlBuilderError> {
    Ok(format!(
        "SELECT COUNT(*) FROM {}",
        quote_postgres_identifier(target_table)?
    ))
}

fn build_relation_integrity_sql(
    target_table: &str,
    target_primary_key: &str,
    mapping_table: &str,
    mapping_new_column: &str,
) -> Result<String, SqlBuilderError> {
    let target_table = quote_postgres_identifier(target_table)?;
    let target_primary_key = quote_postgres_identifier(target_primary_key)?;
    let mapping_table = quote_postgres_identifier(mapping_table)?;
    let mapping_new_column = quote_postgres_identifier(mapping_new_column)?;

    Ok(format!(
        "SELECT COUNT(*) FROM {target_table} AS tgt LEFT JOIN {mapping_table} AS map ON tgt.{target_primary_key} = map.{mapping_new_column} WHERE map.{mapping_new_column} IS NULL"
    ))
}

fn build_orphan_check_sql(
    target_table: &str,
    target_column: &str,
    mapping_table: &str,
    mapping_new_column: &str,
) -> Result<String, SqlBuilderError> {
    let target_table = quote_postgres_identifier(target_table)?;
    let target_column = quote_postgres_identifier(target_column)?;
    let mapping_table = quote_postgres_identifier(mapping_table)?;
    let mapping_new_column = quote_postgres_identifier(mapping_new_column)?;

    Ok(format!(
        "SELECT COUNT(*) FROM {target_table} AS tgt LEFT JOIN {mapping_table} AS map ON tgt.{target_column} = map.{mapping_new_column} WHERE tgt.{target_column} IS NOT NULL AND map.{mapping_new_column} IS NULL"
    ))
}

fn build_source_sum_sql(
    source_table: &str,
    source_filter: Option<&str>,
    source_column: &str,
) -> Result<String, SqlBuilderError> {
    let source_table = quote_mysql_identifier(source_table)?;
    let source_column = quote_mysql_identifier(source_column)?;
    let mut sql = format!(
        "SELECT CAST(COALESCE(SUM(src.{source_column}), 0) AS CHAR) FROM {source_table} AS src"
    );
    if let Some(source_filter) = source_filter {
        sql.push_str(" WHERE (");
        sql.push_str(source_filter);
        sql.push(')');
    }
    Ok(sql)
}

fn build_target_sum_sql(target_table: &str, target_column: &str) -> Result<String, SqlBuilderError> {
    let target_table = quote_postgres_identifier(target_table)?;
    let target_column = quote_postgres_identifier(target_column)?;
    Ok(format!(
        "SELECT CAST(COALESCE(SUM(tgt.{target_column}), 0) AS TEXT) FROM {target_table} AS tgt"
    ))
}

fn aggregate_columns(table: &TableConfig) -> impl Iterator<Item = &ColumnConfig> {
    table.columns.iter().filter(|column| {
        column.source.is_some()
            && matches!(column.kind, None | Some(ColumnKind::Direct))
            && is_numeric_target_type(column.target_type.as_deref())
    })
}

fn is_numeric_target_type(target_type: Option<&str>) -> bool {
    target_type.is_some_and(|target_type| {
        let normalized = target_type.trim().to_ascii_uppercase();
        [
            "INT",
            "INTEGER",
            "SMALLINT",
            "BIGINT",
            "DECIMAL",
            "NUMERIC",
            "REAL",
            "DOUBLE",
            "FLOAT",
        ]
        .iter()
        .any(|needle| normalized.contains(needle))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use migrator_config::load_config_str;

    #[test]
    fn builds_table_validation_plan_for_count_check() -> Result<(), Box<dyn std::error::Error>> {
        let config = load_config_str(
            r#"
project: { name: demo }
runtime: { max_parallel_tables: 1 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
defaults:
  mapping_schema: migration
  target_schema: public
resource_classes:
  small: { max_parallel_tables: 1, max_parallel_chunks: 1 }
tables:
  users:
    source_table: users
    target_table: users
    mysql_source: default
    mode: direct_copy
    resource_class: small
    source_filter: is_deleted = 0
    columns:
      - { source: id_user, target: id, kind: direct }
"#,
        )?;

        let plan = build_table_validation_plan(&config, "users")?;

        assert_eq!(plan.table, "users");
        assert_eq!(plan.report_table, "migration.validation_report");
        assert_eq!(plan.checks.len(), 1);
        let ValidationCheck::Count(count) = &plan.checks[0] else {
            panic!("expected count validation check");
        };
        assert_eq!(count.report_name, "count");
        assert_eq!(count.source_sql, "SELECT COUNT(*) FROM `users` AS src WHERE (is_deleted = 0)");
        assert_eq!(count.target_sql, "SELECT COUNT(*) FROM \"public\".\"users\"");
        assert_eq!(plan.checks[0].kind().check_name(), "count");
        assert_eq!(plan.checks[0].report_name(), "count");
        Ok(())
    }

    #[test]
    fn builds_mapping_relation_orphan_and_aggregate_checks() -> Result<(), Box<dyn std::error::Error>> {
        let config = load_config_str(
            r#"
project: { name: demo }
runtime: { max_parallel_tables: 1 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
resource_classes:
  small: { max_parallel_tables: 1, max_parallel_chunks: 1 }
tables:
  users:
    source_table: users
    target_table: users
    mysql_source: default
    mode: parent_with_mapping
    resource_class: small
    primary_key: { source: id_user, target: id }
    mapping: { table: migration.map_users, old_column: old_id_user, new_column: new_user_id }
    columns:
      - { source: id_user, target: id, kind: primary_key_mapping }
      - { source: name, target: name, kind: direct }
  transactions:
    source_table: transactions
    target_table: transactions
    mysql_source: default
    mode: parent_with_mapping
    resource_class: small
    primary_key: { source: id_transaction, target: id }
    mapping: { table: migration.map_transactions, old_column: old_id_transaction, new_column: new_transaction_id }
    foreign_keys:
      - { source_column: id_user, target_column: user_id, mapping_table: migration.map_users, mapping_old_column: old_id_user, mapping_new_column: new_user_id, nullable: false }
    columns:
      - { source: id_transaction, target: id, kind: primary_key_mapping }
      - { source: amount, target: amount, kind: expression, target_type: NUMERIC, expression: 'ROUND({source})::integer' }
  transaction_items:
    source_table: transaction_items
    target_table: transaction_items
    mysql_source: default
    mode: detail_with_mapping
    resource_class: small
    primary_key: { source: id_transaction_item, target: id }
    mapping: { table: migration.map_transaction_items, old_column: old_id_transaction_item, new_column: new_transaction_item_id }
    foreign_keys:
      - { source_column: id_transaction, target_column: transaction_id, mapping_table: migration.map_transactions, mapping_old_column: old_id_transaction, mapping_new_column: new_transaction_id, nullable: false }
    columns:
      - { source: id_transaction_item, target: id, kind: primary_key_mapping }
      - { source: qty, target: qty, kind: direct, target_type: INTEGER }
"#,
        )?;

        let users = build_table_validation_plan(&config, "users")?;
        let user_names = users
            .checks
            .iter()
            .map(|check| check.report_name().to_string())
            .collect::<Vec<_>>();
        assert_eq!(
            user_names,
            vec![
                "count".to_string(),
                "mapping_completeness".to_string(),
                "relation_integrity".to_string(),
            ]
        );

        let transactions = build_table_validation_plan(&config, "transactions")?;
        let transaction_names = transactions
            .checks
            .iter()
            .map(|check| check.report_name().to_string())
            .collect::<Vec<_>>();
        assert!(transaction_names.contains(&"mapping_completeness".to_string()));
        assert!(transaction_names.contains(&"relation_integrity".to_string()));
        assert!(transaction_names.contains(&"orphan_check.user_id".to_string()));
        assert!(
            !transaction_names
                .iter()
                .any(|name| name.starts_with(ValidationKind::Aggregate.check_name()))
        );

        let items = build_table_validation_plan(&config, "transaction_items")?;
        let aggregate = items
            .checks
            .iter()
            .find(|check| check.report_name() == "aggregate.sum.qty")
            .expect("aggregate check for qty should exist");
        let ValidationCheck::Aggregate(aggregate) = aggregate else {
            panic!("expected aggregate check");
        };
        assert_eq!(
            aggregate.source_sql,
            "SELECT CAST(COALESCE(SUM(src.`qty`), 0) AS CHAR) FROM `transaction_items` AS src"
        );
        assert_eq!(
            aggregate.target_sql,
            "SELECT CAST(COALESCE(SUM(tgt.\"qty\"), 0) AS TEXT) FROM \"public\".\"transaction_items\" AS tgt"
        );

        let orphan = items
            .checks
            .iter()
            .find(|check| check.report_name() == "orphan_check.transaction_id")
            .expect("orphan check should exist");
        let ValidationCheck::OrphanCheck(orphan) = orphan else {
            panic!("expected orphan check");
        };
        assert_eq!(
            orphan.target_sql,
            "SELECT COUNT(*) FROM \"public\".\"transaction_items\" AS tgt LEFT JOIN \"migration\".\"map_transactions\" AS map ON tgt.\"transaction_id\" = map.\"new_transaction_id\" WHERE tgt.\"transaction_id\" IS NOT NULL AND map.\"new_transaction_id\" IS NULL"
        );
        Ok(())
    }

    #[test]
    fn rejects_unknown_table() {
        let config = MigrationConfig::default();
        let error = build_table_validation_plan(&config, "missing").unwrap_err();

        assert!(matches!(error, ValidatorError::UnknownTable { table } if table == "missing"));
    }
}