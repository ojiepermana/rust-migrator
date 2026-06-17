//! JSONL CDC event contracts and summaries.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use migrator_config::{CdcDeletePolicy, ColumnKind, MigrationConfig, TableConfig, TableMode};
use migrator_postgres_target::{build_cdc_apply_contract, build_table_plan, resolve_postgres_connection, StagingColumn};
use migrator_sqlbuilder::quote_postgres_identifier;
use postgres::{Client, NoTls};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    Insert,
    Update,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventEnvelope {
    pub table: String,
    pub kind: EventKind,
    pub source_key: String,
    #[serde(default)]
    pub payload: serde_json::Value,
    #[serde(default)]
    pub ordering_key: Option<String>,
    #[serde(default)]
    pub source_timestamp: Option<String>,
    #[serde(default)]
    pub source_id: Option<String>,
    #[serde(default)]
    pub mapping_aware: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventSummary {
    pub total_events: usize,
    pub table_counts: BTreeMap<String, usize>,
    pub inserts: usize,
    pub updates: usize,
    pub deletes: usize,
    pub mapping_aware_events: usize,
    pub delete_anomalies: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayAction {
    Upsert,
    Delete,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReplayOperation {
    pub source_key: String,
    pub action: ReplayAction,
    pub payload: serde_json::Value,
    pub ordering_key: Option<String>,
    pub source_timestamp: Option<String>,
    pub source_id: Option<String>,
    pub mapping_aware: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableReplayPlan {
    pub table: String,
    pub source_table: String,
    pub target_table: String,
    pub operations: Vec<ReplayOperation>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReplayPlan {
    pub total_events: usize,
    pub replayable_events: usize,
    pub planned_operations: usize,
    pub deduplicated_events: usize,
    pub blocked_deletes: usize,
    pub unmanaged_events: usize,
    pub table_plans: Vec<TableReplayPlan>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ApplyPlan {
    pub replay: ReplayPlan,
    pub table_plans: Vec<TableApplyPlan>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableApplyPlan {
    pub table: String,
    pub source_table: String,
    pub target_table: String,
    pub staging_table: String,
    pub mapping_table: Option<String>,
    pub mapping_old_column: Option<String>,
    pub mapping_new_column: Option<String>,
    pub source_key_column: Option<String>,
    pub target_key_column: String,
    pub conflict_columns: Vec<String>,
    pub staging_columns: Vec<StagingColumn>,
    pub ensure_staging_sql: String,
    pub ensure_mapping_sql: Option<String>,
    pub mapping_upsert_sql: Option<String>,
    pub upsert_sql: String,
    pub truncate_staging_sql: String,
    pub operations: Vec<ReplayOperation>,
    pub upsert_operations: Vec<ReplayOperation>,
    pub delete_operations: Vec<ReplayOperation>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyReport {
    pub total_events: usize,
    pub replayable_events: usize,
    pub applied_tables: usize,
    pub applied_operations: usize,
    pub deduplicated_events: usize,
    pub blocked_deletes: usize,
    pub unmanaged_events: usize,
}

#[derive(Debug, Error)]
pub enum CdcError {
    #[error("failed to read CDC event file {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse CDC event at {path}:{line}: {source}")]
    Parse {
        path: PathBuf,
        line: usize,
        #[source]
        source: serde_json::Error,
    },
    #[error("failed to build postgres apply contract: {source}")]
    Target {
        #[from]
        source: migrator_postgres_target::TargetPlanError,
    },
    #[error("failed to render postgres identifier or sql fragment: {source}")]
    Sql {
        #[from]
        source: migrator_sqlbuilder::SqlBuilderError,
    },
    #[error("failed to connect postgres for table `{table}`: {source}")]
    PostgresConnect {
        table: String,
        #[source]
        source: postgres::Error,
    },
    #[error("failed to execute postgres sql for table `{table}`: {source}")]
    PostgresExecute {
        table: String,
        #[source]
        source: postgres::Error,
    },
    #[error("cdc event for table `{table}` key `{source_key}` must contain an object payload")]
    InvalidPayloadObject { table: String, source_key: String },
    #[error("cdc event for table `{table}` key `{source_key}` is missing payload field `{column}`")]
    MissingPayloadField {
        table: String,
        source_key: String,
        column: String,
    },
    #[error("cdc apply plan for table `{table}` is missing a target conflict column")]
    MissingConflictColumn { table: String },
    #[error("failed to serialize payload value for table `{table}` key `{source_key}`: {source}")]
    SerializePayload {
        table: String,
        source_key: String,
        #[source]
        source: serde_json::Error,
    },
}

/// Read a JSONL CDC event file into typed envelopes.
///
/// # Errors
///
/// Returns [`CdcError`] when the file cannot be read or a line is not valid JSON.
pub fn read_event_file(path: impl AsRef<Path>) -> Result<Vec<EventEnvelope>, CdcError> {
    let path = path.as_ref();
    let file = File::open(path).map_err(|source| CdcError::Read {
        path: path.to_path_buf(),
        source,
    })?;

    let mut events = Vec::new();
    for (line_index, line) in BufReader::new(file).lines().enumerate() {
        let line = line.map_err(|source| CdcError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        if line.trim().is_empty() {
            continue;
        }

        let event = serde_json::from_str::<EventEnvelope>(&line).map_err(|source| CdcError::Parse {
            path: path.to_path_buf(),
            line: line_index + 1,
            source,
        })?;
        events.push(event);
    }

    Ok(events)
}

/// Summarize event mix, table counts, and delete anomalies for operator reporting.
#[must_use]
pub fn summarize_events(events: &[EventEnvelope]) -> EventSummary {
    let mut table_counts = BTreeMap::new();
    let mut inserts = 0usize;
    let mut updates = 0usize;
    let mut deletes = 0usize;
    let mut mapping_aware_events = 0usize;
    let mut delete_anomalies = 0usize;

    for event in events {
        *table_counts.entry(event.table.clone()).or_insert(0) += 1;
        if event.mapping_aware {
            mapping_aware_events += 1;
        }
        match event.kind {
            EventKind::Insert => inserts += 1,
            EventKind::Update => updates += 1,
            EventKind::Delete => {
                deletes += 1;
                delete_anomalies += 1;
            }
        }
    }

    EventSummary {
        total_events: events.len(),
        table_counts,
        inserts,
        updates,
        deletes,
        mapping_aware_events,
        delete_anomalies,
    }
}

/// Canonicalize CDC events into an idempotent replay plan for `cdc_apply` tables.
///
/// Insert and update events become deterministic upserts keyed by `(table, source_key)`.
/// Delete events are blocked as anomalies by default until an explicit delete policy exists.
#[must_use]
pub fn build_replay_plan(config: &MigrationConfig, events: &[EventEnvelope]) -> ReplayPlan {
    let replay_specs = replay_table_specs(config);
    let mut replayable_events = 0usize;
    let mut blocked_deletes = 0usize;
    let mut unmanaged_events = 0usize;
    let mut table_operations = BTreeMap::<String, TableReplayAccumulator>::new();

    for event in events {
        let Some(spec) = replay_specs.get(&event.table) else {
            unmanaged_events += 1;
            continue;
        };

        let Some(action) = replay_action(spec, event) else {
            blocked_deletes += 1;
            continue;
        };

        replayable_events += 1;
        let accumulator = table_operations
            .entry(spec.table.clone())
            .or_insert_with(|| TableReplayAccumulator {
                spec: spec.clone(),
                operations: BTreeMap::new(),
            });
        accumulator.operations.insert(
            event.source_key.clone(),
            ReplayOperation {
                source_key: event.source_key.clone(),
                action,
                payload: event.payload.clone(),
                ordering_key: event.ordering_key.clone(),
                source_timestamp: event.source_timestamp.clone(),
                source_id: event.source_id.clone(),
                mapping_aware: event.mapping_aware,
            },
        );
    }

    let table_plans = table_operations
        .into_values()
        .map(|accumulator| TableReplayPlan {
            table: accumulator.spec.table,
            source_table: accumulator.spec.source_table,
            target_table: accumulator.spec.target_table,
            operations: accumulator.operations.into_values().collect(),
        })
        .collect::<Vec<_>>();
    let planned_operations = table_plans
        .iter()
        .map(|plan| plan.operations.len())
        .sum::<usize>();

    ReplayPlan {
        total_events: events.len(),
        replayable_events,
        planned_operations,
        deduplicated_events: replayable_events.saturating_sub(planned_operations),
        blocked_deletes,
        unmanaged_events,
        table_plans,
    }
}

/// Build the SQL apply plan used to replay CDC events into PostgreSQL.
///
/// # Errors
///
/// Returns [`CdcError`] when the target-side apply contract cannot be built.
pub fn build_apply_plan(config: &MigrationConfig, events: &[EventEnvelope]) -> Result<ApplyPlan, CdcError> {
    let replay = build_replay_plan(config, events);
    let mut table_plans = Vec::with_capacity(replay.table_plans.len());

    for replay_table in &replay.table_plans {
        let target_plan = build_table_plan(config, &replay_table.table)?;
        let apply_contract = build_cdc_apply_contract(config, &replay_table.table)?;
        let ensure_staging_sql = target_plan
            .operations
            .iter()
            .find_map(|operation| match operation {
                migrator_postgres_target::TargetOperation::EnsureStagingTable { sql, .. } => Some(sql.clone()),
                _ => None,
            })
            .unwrap_or_default();
        let mapping_table = target_plan.mapping_contract.as_ref().map(|contract| contract.table.clone());
        let mapping_old_column = target_plan
            .mapping_contract
            .as_ref()
            .map(|contract| contract.old_id_column.clone());
        let mapping_new_column = target_plan
            .mapping_contract
            .as_ref()
            .map(|contract| contract.new_id_column.clone());
        let ensure_mapping_sql = target_plan.mapping_contract.as_ref().map(|contract| contract.create_sql.clone());
        let mapping_upsert_sql = target_plan.mapping_contract.as_ref().map(|contract| contract.upsert_sql.clone());
        let source_key_column = config
            .tables
            .get(&replay_table.table)
            .and_then(source_key_column);
        let target_key_column = apply_contract
            .conflict_columns
            .first()
            .cloned()
            .ok_or_else(|| CdcError::MissingConflictColumn {
                table: replay_table.table.clone(),
            })?;
        let (upsert_operations, delete_operations) = split_operations(&replay_table.operations);

        table_plans.push(TableApplyPlan {
            table: replay_table.table.clone(),
            source_table: replay_table.source_table.clone(),
            target_table: target_plan.target_table.clone(),
            staging_table: target_plan.staging_table.clone(),
            mapping_table,
            mapping_old_column,
            mapping_new_column,
            source_key_column,
            target_key_column,
            conflict_columns: apply_contract.conflict_columns,
            staging_columns: target_plan.staging_columns,
            ensure_staging_sql,
            ensure_mapping_sql,
            mapping_upsert_sql,
            upsert_sql: apply_contract.sql,
            truncate_staging_sql: format!(
                "TRUNCATE TABLE {}",
                quote_postgres_identifier(&target_plan.staging_table)?
            ),
            operations: replay_table.operations.clone(),
            upsert_operations,
            delete_operations,
        });
    }

    Ok(ApplyPlan { replay, table_plans })
}

/// Apply CDC events to PostgreSQL in-place using existing mapping tables.
///
/// # Errors
///
/// Returns [`CdcError`] when the apply plan cannot be built or PostgreSQL execution fails.
pub fn apply_events(config: &MigrationConfig, events: &[EventEnvelope]) -> Result<ApplyReport, CdcError> {
    let plan = build_apply_plan(config, events)?;
    apply_plan(config, &plan)
}

/// Execute a pre-rendered apply plan against PostgreSQL.
///
/// # Errors
///
/// Returns [`CdcError`] when PostgreSQL execution fails or event payloads are incomplete.
pub fn apply_plan(config: &MigrationConfig, plan: &ApplyPlan) -> Result<ApplyReport, CdcError> {
    if plan.table_plans.is_empty() {
        return Ok(ApplyReport {
            total_events: plan.replay.total_events,
            replayable_events: plan.replay.replayable_events,
            applied_tables: 0,
            applied_operations: 0,
            deduplicated_events: plan.replay.deduplicated_events,
            blocked_deletes: plan.replay.blocked_deletes,
            unmanaged_events: plan.replay.unmanaged_events,
        });
    }

    let connection = resolve_postgres_connection(config)?;
    let mut client = Client::connect(&connection.dsn, NoTls).map_err(|source| CdcError::PostgresConnect {
        table: "cdc_apply".to_string(),
        source,
    })?;

    for table_plan in &plan.table_plans {
        apply_table_plan(&mut client, table_plan)?;
    }

    Ok(ApplyReport {
        total_events: plan.replay.total_events,
        replayable_events: plan.replay.replayable_events,
        applied_tables: plan.table_plans.len(),
        applied_operations: plan.replay.planned_operations,
        deduplicated_events: plan.replay.deduplicated_events,
        blocked_deletes: plan.replay.blocked_deletes,
        unmanaged_events: plan.replay.unmanaged_events,
    })
}

#[derive(Debug, Clone)]
struct ReplayTableSpec {
    table: String,
    source_table: String,
    target_table: String,
    delete_policy: CdcDeletePolicy,
}

#[derive(Debug, Clone)]
struct TableReplayAccumulator {
    spec: ReplayTableSpec,
    operations: BTreeMap<String, ReplayOperation>,
}

fn replay_table_specs(config: &MigrationConfig) -> BTreeMap<String, ReplayTableSpec> {
    let mut source_counts = BTreeMap::<String, usize>::new();
    for table in config.tables.values() {
        if matches!(table.mode, Some(TableMode::CdcApply)) {
            *source_counts.entry(table.source_table.clone()).or_insert(0) += 1;
        }
    }

    let mut specs = BTreeMap::new();
    for (table_name, table) in &config.tables {
        let Some(spec) = replay_table_spec(table_name, table) else {
            continue;
        };

        specs.insert(table_name.clone(), spec.clone());
        if source_counts.get(&spec.source_table) == Some(&1usize) {
            specs.entry(spec.source_table.clone()).or_insert(spec);
        }
    }

    specs
}

fn replay_table_spec(table_name: &str, table: &TableConfig) -> Option<ReplayTableSpec> {
    if !matches!(table.mode, Some(TableMode::CdcApply)) {
        return None;
    }

    Some(ReplayTableSpec {
        table: table_name.to_string(),
        source_table: table.source_table.clone(),
        target_table: table.target_table.clone(),
        delete_policy: table.cdc_delete_policy(),
    })
}

fn replay_action(spec: &ReplayTableSpec, event: &EventEnvelope) -> Option<ReplayAction> {
    match event.kind {
        EventKind::Insert | EventKind::Update => Some(ReplayAction::Upsert),
        EventKind::Delete => match spec.delete_policy {
            CdcDeletePolicy::Block => None,
            CdcDeletePolicy::Apply => Some(ReplayAction::Delete),
        },
    }
}

fn apply_table_plan(client: &mut Client, table_plan: &TableApplyPlan) -> Result<(), CdcError> {
    ensure_schema_for_relation(client, &table_plan.table, &table_plan.staging_table)?;
    if let Some(mapping_table) = &table_plan.mapping_table {
        ensure_schema_for_relation(client, &table_plan.table, mapping_table)?;
    }
    execute_sql(client, &table_plan.table, &table_plan.ensure_staging_sql)?;
    if let Some(sql) = &table_plan.ensure_mapping_sql {
        execute_sql(client, &table_plan.table, sql)?;
    }
    execute_sql(client, &table_plan.table, &table_plan.truncate_staging_sql)?;

    if let Some(insert_sql) = build_staging_insert_sql(table_plan)? {
        execute_sql(client, &table_plan.table, &insert_sql)?;
        if let Some(sql) = &table_plan.mapping_upsert_sql {
            execute_sql(client, &table_plan.table, sql)?;
        }
        execute_sql(client, &table_plan.table, &table_plan.upsert_sql)?;
        execute_sql(client, &table_plan.table, &table_plan.truncate_staging_sql)?;
    }

    for delete_sql in build_delete_sqls(table_plan)? {
        execute_sql(client, &table_plan.table, &delete_sql)?;
    }

    Ok(())
}

fn ensure_schema_for_relation(client: &mut Client, table: &str, relation: &str) -> Result<(), CdcError> {
    let Some((schema, _)) = relation.split_once('.') else {
        return Ok(());
    };
    let sql = format!("CREATE SCHEMA IF NOT EXISTS {}", quote_postgres_identifier(schema)?);
    execute_sql(client, table, &sql)
}

pub fn build_staging_insert_sql(table_plan: &TableApplyPlan) -> Result<Option<String>, CdcError> {
    if table_plan.upsert_operations.is_empty() {
        return Ok(None);
    }

    let table = quote_postgres_identifier(&table_plan.staging_table)?;
    let columns = table_plan
        .staging_columns
        .iter()
        .map(|column| quote_postgres_identifier(&column.source_name))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    let values = table_plan
        .upsert_operations
        .iter()
        .map(|operation| build_staging_row_sql(table_plan, operation))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");

    Ok(Some(format!("INSERT INTO {table} ({columns}) VALUES {values}")))
}

pub fn build_delete_sqls(table_plan: &TableApplyPlan) -> Result<Vec<String>, CdcError> {
    table_plan
        .delete_operations
        .iter()
        .map(|operation| build_delete_sql(table_plan, operation))
        .collect()
}

fn build_staging_row_sql(table_plan: &TableApplyPlan, operation: &ReplayOperation) -> Result<String, CdcError> {
    let payload = operation.payload.as_object().ok_or_else(|| CdcError::InvalidPayloadObject {
        table: table_plan.table.clone(),
        source_key: operation.source_key.clone(),
    })?;
    let values = table_plan
        .staging_columns
        .iter()
        .map(|column| {
            if let Some(value) = payload.get(&column.source_name) {
                return sql_literal_for_value(&table_plan.table, &operation.source_key, value);
            }
            if table_plan.source_key_column.as_deref() == Some(column.source_name.as_str()) {
                return Ok(sql_literal_for_text(&operation.source_key));
            }
            Err(CdcError::MissingPayloadField {
                table: table_plan.table.clone(),
                source_key: operation.source_key.clone(),
                column: column.source_name.clone(),
            })
        })
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");

    Ok(format!("({values})"))
}

fn build_delete_sql(table_plan: &TableApplyPlan, operation: &ReplayOperation) -> Result<String, CdcError> {
    let target_table = quote_postgres_identifier(&table_plan.target_table)?;
    let target_key_column = quote_postgres_identifier(&table_plan.target_key_column)?;

    if let (Some(mapping_table), Some(mapping_old_column), Some(mapping_new_column)) = (
        &table_plan.mapping_table,
        &table_plan.mapping_old_column,
        &table_plan.mapping_new_column,
    ) {
        let mapping_table = quote_postgres_identifier(mapping_table)?;
        let mapping_old_column = quote_postgres_identifier(mapping_old_column)?;
        let mapping_new_column = quote_postgres_identifier(mapping_new_column)?;
        return Ok(format!(
            "DELETE FROM {target_table} AS target USING {mapping_table} AS map WHERE map.{mapping_old_column} = {} AND target.{target_key_column} = map.{mapping_new_column}",
            sql_literal_for_text(&operation.source_key)
        ));
    }

    Ok(format!(
        "DELETE FROM {target_table} AS target WHERE target.{target_key_column} = {}",
        sql_literal_for_text(&operation.source_key)
    ))
}

fn sql_literal_for_value(table: &str, source_key: &str, value: &serde_json::Value) -> Result<String, CdcError> {
    match value {
        serde_json::Value::Null => Ok("NULL".to_string()),
        serde_json::Value::Bool(value) => Ok(if *value { "TRUE".to_string() } else { "FALSE".to_string() }),
        serde_json::Value::Number(value) => Ok(value.to_string()),
        serde_json::Value::String(value) => Ok(sql_literal_for_text(value)),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => serde_json::to_string(value)
            .map(|value| sql_literal_for_text(&value))
            .map_err(|source| CdcError::SerializePayload {
                table: table.to_string(),
                source_key: source_key.to_string(),
                source,
            }),
    }
}

fn sql_literal_for_text(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn execute_sql(client: &mut Client, table: &str, sql: &str) -> Result<(), CdcError> {
    client.batch_execute(sql).map_err(|source| CdcError::PostgresExecute {
        table: table.to_string(),
        source,
    })
}

fn source_key_column(table: &TableConfig) -> Option<String> {
    table
        .primary_key
        .as_ref()
        .map(|primary_key| primary_key.source.clone())
        .or_else(|| {
            table
                .columns
                .iter()
                .find(|column| matches!(column.kind, Some(ColumnKind::PrimaryKeyMapping)))
                .and_then(|column| column.source.clone())
        })
}

fn split_operations(operations: &[ReplayOperation]) -> (Vec<ReplayOperation>, Vec<ReplayOperation>) {
    let mut upsert_operations = Vec::new();
    let mut delete_operations = Vec::new();

    for operation in operations {
        match operation.action {
            ReplayAction::Upsert => upsert_operations.push(operation.clone()),
            ReplayAction::Delete => delete_operations.push(operation.clone()),
        }
    }

    (upsert_operations, delete_operations)
}

#[cfg(test)]
mod tests {
    use super::*;
    use migrator_config::CdcDeletePolicy;
    use migrator_config::MigrationConfig;
    use migrator_config::TableConfig;
    use migrator_config::TableMode;
    use std::fs;

    #[test]
    fn reads_and_summarizes_jsonl_events() -> Result<(), Box<dyn std::error::Error>> {
        let root = std::env::temp_dir().join(format!(
            "migrator-cdc-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |duration| duration.as_nanos())
        ));
        fs::create_dir_all(&root)?;
        let path = root.join("events.jsonl");
        fs::write(
            &path,
            concat!(
                "{\"table\":\"users\",\"kind\":\"insert\",\"source_key\":\"1\",\"payload\":{\"id\":1},\"source_timestamp\":\"2024-01-01T00:00:00Z\",\"mapping_aware\":true}\n",
                "{\"table\":\"transactions\",\"kind\":\"update\",\"source_key\":\"10\",\"payload\":{\"amount\":20},\"ordering_key\":\"binlog:1\",\"mapping_aware\":true}\n",
                "{\"table\":\"transactions\",\"kind\":\"delete\",\"source_key\":\"11\",\"payload\":{},\"source_id\":\"mysql-primary\",\"mapping_aware\":false}\n"
            ),
        )?;

        let events = read_event_file(&path)?;
        let summary = summarize_events(&events);

        assert_eq!(events.len(), 3);
        assert_eq!(summary.total_events, 3);
        assert_eq!(summary.table_counts.get("transactions"), Some(&2));
        assert_eq!(summary.inserts, 1);
        assert_eq!(summary.updates, 1);
        assert_eq!(summary.deletes, 1);
        assert_eq!(summary.mapping_aware_events, 2);
        assert_eq!(summary.delete_anomalies, 1);

        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn reports_line_number_for_invalid_json() -> Result<(), Box<dyn std::error::Error>> {
        let root = std::env::temp_dir().join(format!(
            "migrator-cdc-invalid-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |duration| duration.as_nanos())
        ));
        fs::create_dir_all(&root)?;
        let path = root.join("events.jsonl");
        fs::write(&path, "{\"table\":\"users\",\"kind\":\"insert\",\"source_key\":\"1\"}\nnot-json\n")?;

        let error = read_event_file(&path).expect_err("invalid json should fail");
        assert!(matches!(error, CdcError::Parse { line: 2, .. }));

        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn builds_idempotent_replay_plan_for_cdc_apply_tables() {
        let config = cdc_apply_config();
        let events = vec![
            EventEnvelope {
                table: "users".to_string(),
                kind: EventKind::Insert,
                source_key: "1".to_string(),
                payload: serde_json::json!({"id": 1}),
                ordering_key: None,
                source_timestamp: None,
                source_id: None,
                mapping_aware: true,
            },
            EventEnvelope {
                table: "users".to_string(),
                kind: EventKind::Update,
                source_key: "1".to_string(),
                payload: serde_json::json!({"id": 1, "name": "B"}),
                ordering_key: Some("binlog:2".to_string()),
                source_timestamp: None,
                source_id: None,
                mapping_aware: true,
            },
            EventEnvelope {
                table: "users".to_string(),
                kind: EventKind::Delete,
                source_key: "2".to_string(),
                payload: serde_json::json!({}),
                ordering_key: Some("binlog:3".to_string()),
                source_timestamp: None,
                source_id: None,
                mapping_aware: false,
            },
            EventEnvelope {
                table: "audit_log".to_string(),
                kind: EventKind::Insert,
                source_key: "9".to_string(),
                payload: serde_json::json!({"id": 9}),
                ordering_key: None,
                source_timestamp: None,
                source_id: None,
                mapping_aware: false,
            },
        ];

        let plan = build_replay_plan(&config, &events);

        assert_eq!(plan.total_events, 4);
        assert_eq!(plan.replayable_events, 2);
        assert_eq!(plan.planned_operations, 1);
        assert_eq!(plan.deduplicated_events, 1);
        assert_eq!(plan.blocked_deletes, 1);
        assert_eq!(plan.unmanaged_events, 1);
        assert_eq!(plan.table_plans.len(), 1);
        assert_eq!(plan.table_plans[0].table, "users_apply");
        assert_eq!(plan.table_plans[0].source_table, "users");
        assert_eq!(plan.table_plans[0].target_table, "users_target");
        assert_eq!(plan.table_plans[0].operations.len(), 1);
        assert_eq!(plan.table_plans[0].operations[0].action, ReplayAction::Upsert);
        assert_eq!(plan.table_plans[0].operations[0].source_key, "1");
        assert_eq!(plan.table_plans[0].operations[0].payload, serde_json::json!({"id": 1, "name": "B"}));
    }

    #[test]
    fn replaying_same_batch_twice_keeps_same_operations() {
        let config = cdc_apply_config();
        let events = vec![
            EventEnvelope {
                table: "users".to_string(),
                kind: EventKind::Insert,
                source_key: "1".to_string(),
                payload: serde_json::json!({"id": 1}),
                ordering_key: None,
                source_timestamp: None,
                source_id: None,
                mapping_aware: true,
            },
            EventEnvelope {
                table: "users".to_string(),
                kind: EventKind::Update,
                source_key: "1".to_string(),
                payload: serde_json::json!({"id": 1, "name": "B"}),
                ordering_key: Some("binlog:2".to_string()),
                source_timestamp: None,
                source_id: None,
                mapping_aware: true,
            },
        ];
        let mut duplicated = events.clone();
        duplicated.extend(events.clone());

        let single_plan = build_replay_plan(&config, &events);
        let duplicated_plan = build_replay_plan(&config, &duplicated);

        assert_eq!(single_plan.table_plans, duplicated_plan.table_plans);
        assert_eq!(single_plan.planned_operations, duplicated_plan.planned_operations);
        assert!(duplicated_plan.deduplicated_events > single_plan.deduplicated_events);
    }

    #[test]
    fn applies_delete_when_policy_explicitly_allows_it() {
        let config = cdc_apply_delete_config();
        let events = vec![EventEnvelope {
            table: "users".to_string(),
            kind: EventKind::Delete,
            source_key: "1".to_string(),
            payload: serde_json::json!({}),
            ordering_key: Some("binlog:3".to_string()),
            source_timestamp: None,
            source_id: None,
            mapping_aware: true,
        }];

        let replay = build_replay_plan(&config, &events);
        let apply = build_apply_plan(&config, &events).expect("delete apply plan should build");
        let delete_sqls = build_delete_sqls(&apply.table_plans[0]).expect("delete sqls should build");

        assert_eq!(replay.blocked_deletes, 0);
        assert_eq!(replay.replayable_events, 1);
        assert_eq!(replay.table_plans[0].operations[0].action, ReplayAction::Delete);
        assert!(build_staging_insert_sql(&apply.table_plans[0]).expect("staging insert should render").is_none());
        assert_eq!(delete_sqls.len(), 1);
        assert!(delete_sqls[0].contains("DELETE FROM \"public\".\"users_target\" AS target USING \"migration\".\"map_users\" AS map"));
        assert!(delete_sqls[0].contains("map.\"old_id_user\" = '1'"));
    }

    #[test]
    fn builds_apply_plan_with_upsert_contracts() -> Result<(), Box<dyn std::error::Error>> {
        let config = cdc_apply_config();
        let events = vec![EventEnvelope {
            table: "users".to_string(),
            kind: EventKind::Insert,
            source_key: "1".to_string(),
            payload: serde_json::json!({"id_user": 1, "name": "Alice"}),
            ordering_key: None,
            source_timestamp: None,
            source_id: None,
            mapping_aware: true,
        }];

        let plan = build_apply_plan(&config, &events)?;

        assert_eq!(plan.table_plans.len(), 1);
        assert_eq!(plan.table_plans[0].source_key_column.as_deref(), Some("id_user"));
        assert_eq!(plan.table_plans[0].target_key_column, "id");
        assert_eq!(plan.table_plans[0].conflict_columns, vec!["id"]);
        assert_eq!(plan.table_plans[0].upsert_operations.len(), 1);
        assert!(plan.table_plans[0].delete_operations.is_empty());
        assert!(plan.table_plans[0].ensure_staging_sql.contains("CREATE UNLOGGED TABLE IF NOT EXISTS \"staging\".\"users_target\""));
        assert!(plan.table_plans[0].mapping_upsert_sql.as_ref().is_some_and(|sql| sql.contains("uuidv7()")));
        assert!(plan.table_plans[0].upsert_sql.contains("ON CONFLICT (\"id\") DO UPDATE SET \"name\" = EXCLUDED.\"name\""));
        Ok(())
    }

    #[test]
    fn child_event_with_unmapped_parent_is_held_via_inner_join() -> Result<(), Box<dyn std::error::Error>> {
        let config = cdc_apply_child_config();
        // A child event whose parent (id_transaction=99) has no mapping row yet.
        let events = vec![EventEnvelope {
            table: "transaction_items".to_string(),
            kind: EventKind::Insert,
            source_key: "5".to_string(),
            payload: serde_json::json!({"id_item": 5, "id_transaction": 99, "qty": 2}),
            ordering_key: None,
            source_timestamp: None,
            source_id: None,
            mapping_aware: true,
        }];

        let plan = build_apply_plan(&config, &events)?;

        assert_eq!(plan.table_plans.len(), 1);
        let upsert = &plan.table_plans[0].upsert_sql;
        // A required parent FK is INNER JOINed against the parent mapping, so a
        // child/detail event whose parent is not yet mapped is dropped by the
        // join (held) instead of being applied with a NULL/incorrect FK. The
        // event remains in the source stream and applies once the parent maps.
        assert!(
            upsert.contains("INNER JOIN \"migration\".\"map_transactions\""),
            "expected parent mapping to be INNER JOINed, got: {upsert}"
        );
        assert!(!upsert.contains("LEFT JOIN \"migration\".\"map_transactions\""));
        Ok(())
    }

    fn cdc_apply_child_config() -> MigrationConfig {
        let mut config = MigrationConfig::default();
        config.tables.insert(
            "transaction_items_apply".to_string(),
            TableConfig {
                source_table: "transaction_items".to_string(),
                target_table: "transaction_items_target".to_string(),
                mode: Some(TableMode::CdcApply),
                resource_class: "small".to_string(),
                primary_key: Some(migrator_config::PrimaryKeyConfig {
                    source: "id_item".to_string(),
                    target: "id".to_string(),
                    source_type: None,
                    target_type: None,
                    strategy: None,
                }),
                mapping: Some(migrator_config::MappingConfig {
                    table: "migration.map_transaction_items".to_string(),
                    old_column: "old_id_item".to_string(),
                    new_column: "new_item_id".to_string(),
                }),
                foreign_keys: vec![migrator_config::ForeignKeyConfig {
                    source_column: "id_transaction".to_string(),
                    target_column: "transaction_id".to_string(),
                    mapping_table: "migration.map_transactions".to_string(),
                    mapping_old_column: "old_id_transaction".to_string(),
                    mapping_new_column: "new_transaction_id".to_string(),
                    nullable: false,
                }],
                columns: vec![
                    migrator_config::ColumnConfig {
                        source: Some("id_item".to_string()),
                        target: "id".to_string(),
                        kind: Some(ColumnKind::PrimaryKeyMapping),
                        target_type: None,
                        expression: None,
                    },
                    migrator_config::ColumnConfig {
                        source: Some("qty".to_string()),
                        target: "qty".to_string(),
                        kind: Some(ColumnKind::Direct),
                        target_type: None,
                        expression: None,
                    },
                ],
                ..TableConfig::default()
            },
        );
        config
    }

    fn cdc_apply_config() -> MigrationConfig {
        let mut config = MigrationConfig::default();
        config.tables.insert(
            "users_apply".to_string(),
            TableConfig {
                source_table: "users".to_string(),
                target_table: "users_target".to_string(),
                mode: Some(TableMode::CdcApply),
                resource_class: "small".to_string(),
                primary_key: Some(migrator_config::PrimaryKeyConfig {
                    source: "id_user".to_string(),
                    target: "id".to_string(),
                    source_type: None,
                    target_type: None,
                    strategy: None,
                }),
                mapping: Some(migrator_config::MappingConfig {
                    table: "migration.map_users".to_string(),
                    old_column: "old_id_user".to_string(),
                    new_column: "new_user_id".to_string(),
                }),
                columns: vec![
                    migrator_config::ColumnConfig {
                        source: Some("id_user".to_string()),
                        target: "id".to_string(),
                        kind: Some(ColumnKind::PrimaryKeyMapping),
                        target_type: None,
                        expression: None,
                    },
                    migrator_config::ColumnConfig {
                        source: Some("name".to_string()),
                        target: "name".to_string(),
                        kind: Some(ColumnKind::Direct),
                        target_type: None,
                        expression: None,
                    },
                ],
                ..TableConfig::default()
            },
        );
        config.tables.insert(
            "audit".to_string(),
            TableConfig {
                source_table: "audit_log".to_string(),
                target_table: "audit_log".to_string(),
                mode: Some(TableMode::DirectCopy),
                resource_class: "small".to_string(),
                ..TableConfig::default()
            },
        );
        config
    }

    fn cdc_apply_delete_config() -> MigrationConfig {
        let mut config = cdc_apply_config();
        config
            .tables
            .get_mut("users_apply")
            .expect("users_apply config should exist")
            .cdc
            .delete_policy = CdcDeletePolicy::Apply;
        config
    }
}