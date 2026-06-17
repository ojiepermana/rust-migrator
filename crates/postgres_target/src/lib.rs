//! Target-side planning for PostgreSQL bootstrap, mapping, and load phases.

use std::env;

use migrator_config::{ColumnKind, MigrationConfig, TableConfig, TableMode};
use migrator_sqlbuilder::{
	build_copy_into_staging_sql, build_create_mapping_table_sql, build_create_staging_table_sql,
	build_load_into_target_sql, build_mapping_upsert_sql, build_upsert_into_target_sql,
	CopyIntoStagingSpec, LoadColumnSpec, LoadIntoTargetSpec, LoadValueExpression, MappingTableSpec,
	MappingUpsertSpec, SqlBuilderError, StagingColumnSpec, StagingTableSpec, UpsertIntoTargetSpec,
};
use thiserror::Error;

const DEFAULT_COPY_BATCH_SIZE: u32 = 50_000;
const DEFAULT_POSTGRES_MAX_OPEN_CONNECTIONS: u32 = 8;
const DEFAULT_POSTGRES_MAX_IDLE_CONNECTIONS: u32 = 4;

pub const UUIDV7_SQL: &str = migrator_sqlbuilder::UUIDV7_SQL;
pub const MAPPING_CONTRACT: &str = "INSERT ... SELECT uuidv7() ... ON CONFLICT DO NOTHING";
pub const TARGET_LOAD_CONTRACT: &str = "INSERT INTO target SELECT ... JOIN mapping";

/// Resolved runtime connection settings for PostgreSQL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresConnectionSpec {
	pub dsn_env: String,
	pub dsn: String,
	pub max_open_connections: u32,
	pub max_idle_connections: u32,
	pub copy_batch_size: u32,
}

/// Runtime bootstrap bundle that includes resolved connection settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeBootstrapPlan {
	pub bootstrap: BootstrapPlan,
	pub connection: PostgresConnectionSpec,
}

/// Copy staging contract used by the migration engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyContract {
	pub table: String,
	pub columns: Vec<String>,
	pub batch_size: u32,
	pub format: CopyFormat,
	pub sql: String,
}

/// Mapping table contract used by parent/child/detail flows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappingContract {
	pub table: String,
	pub old_id_column: String,
	pub new_id_column: String,
	pub create_sql: String,
	pub upsert_sql: String,
}

/// Target-load contract used by the migration engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadContract {
	pub mode: String,
	pub staging_table: String,
	pub target_table: String,
	pub mapping_table: Option<String>,
	pub staging_columns: Vec<String>,
	pub target_columns: Vec<String>,
	pub requires_mapping: bool,
	pub analyze_after_load: bool,
	/// Target columns used for the idempotent `ON CONFLICT (..) DO NOTHING`
	/// guard on the final load (empty when the table has no primary key).
	pub conflict_columns: Vec<String>,
	pub sql: String,
}

/// Target-side upsert contract used by CDC replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcApplyContract {
	pub staging_table: String,
	pub target_table: String,
	pub conflict_columns: Vec<String>,
	pub sql: String,
}

/// Copy format contract for PostgreSQL bulk loads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyFormat {
	Text,
}

/// Staging column metadata carried into SQL builders.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagingColumn {
	pub source_name: String,
	pub kind: StagingColumnKind,
	pub sql_type: String,
}

/// Staging column kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagingColumnKind {
	Direct,
	PrimaryKeyMapping,
	ForeignKeyMapping,
	Expression,
}

/// High-level target bootstrap steps needed before any table runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapPlan {
	pub project: String,
	pub staging_schema: String,
	pub mapping_schema: String,
	pub target_schema: String,
	pub checkpoint_table: String,
	pub validation_report_table: String,
	pub operations: Vec<BootstrapOperation>,
}

/// Target-side table execution plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableTargetPlan {
	pub table: String,
	pub staging_table: String,
	pub target_table: String,
	pub mapping_table: Option<String>,
	pub requires_mapping: bool,
	pub staging_columns: Vec<StagingColumn>,
	pub mapping_contract: Option<MappingContract>,
	pub copy_contract: CopyContract,
	pub load_contract: LoadContract,
	pub operations: Vec<TargetOperation>,
}

/// Bootstrap operations executed before table jobs start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BootstrapOperation {
	EnsureInternalSchema { schema: String },
	EnsureStagingSchema { schema: String },
	EnsureMappingRegistry,
	EnsureCheckpointTables,
	EnsureValidationReport,
	EnsureRunLog,
}

/// Table-scoped target operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TargetOperation {
	EnsureStagingTable {
		table: String,
		columns: Vec<StagingColumn>,
		sql: String,
	},
	EnsureMappingTable {
		table: String,
		old_id_column: String,
		new_id_column: String,
		contract: &'static str,
		sql: String,
	},
	CopyIntoStaging { contract: CopyContract },
	LoadTarget { contract: LoadContract },
	AnalyzeTarget { table: String },
}

/// Errors returned while building target-side execution plans.
#[derive(Debug, Error)]
pub enum TargetPlanError {
	#[error("unknown table `{table}`")]
	UnknownTable { table: String },
	#[error("table `{table}` is missing a target conflict key for cdc_apply")]
	MissingCdcConflictKey { table: String },
	#[error("postgres block is missing from config")]
	MissingPostgres,
	#[error("postgres.dsn_env is missing")]
	MissingDsnEnv,
	#[error("environment variable `{env_name}` for postgres is not set")]
	MissingDsnValue { env_name: String },
	#[error(transparent)]
	Sql(#[from] SqlBuilderError),
}

/// Resolve the configured PostgreSQL connection from the current environment.
///
/// # Errors
///
/// Returns [`TargetPlanError`] when the postgres config or DSN env is missing.
pub fn resolve_postgres_connection(config: &MigrationConfig) -> Result<PostgresConnectionSpec, TargetPlanError> {
	let postgres = config.postgres.as_ref().ok_or(TargetPlanError::MissingPostgres)?;
	let dsn_env = postgres.dsn_env.clone().ok_or(TargetPlanError::MissingDsnEnv)?;
	let dsn = env::var(&dsn_env).map_err(|_| TargetPlanError::MissingDsnValue {
		env_name: dsn_env.clone(),
	})?;

	Ok(PostgresConnectionSpec {
		dsn_env,
		dsn,
		max_open_connections: postgres
			.max_open_connections
			.unwrap_or(DEFAULT_POSTGRES_MAX_OPEN_CONNECTIONS),
		max_idle_connections: postgres
			.max_idle_connections
			.unwrap_or(DEFAULT_POSTGRES_MAX_IDLE_CONNECTIONS),
		copy_batch_size: postgres.copy_batch_size.unwrap_or(DEFAULT_COPY_BATCH_SIZE),
	})
}

/// Build the runtime bootstrap plan including the resolved connection.
///
/// # Errors
///
/// Returns [`TargetPlanError`] when the postgres connection cannot be resolved.
pub fn build_runtime_bootstrap_plan(config: &MigrationConfig) -> Result<RuntimeBootstrapPlan, TargetPlanError> {
	Ok(RuntimeBootstrapPlan {
		bootstrap: build_bootstrap_plan(config),
		connection: resolve_postgres_connection(config)?,
	})
}

/// Build the bootstrap plan for a migration project.
#[must_use]
pub fn build_bootstrap_plan(config: &MigrationConfig) -> BootstrapPlan {
	let defaults = config.defaults.as_ref();
	let mapping_schema = defaults
		.and_then(|defaults| defaults.mapping_schema.clone())
		.unwrap_or_else(|| "migration".to_string());

	BootstrapPlan {
		project: config
			.project
			.as_ref()
			.map(|project| project.name.clone())
			.unwrap_or_else(|| "unknown".to_string()),
		staging_schema: defaults
			.and_then(|defaults| defaults.staging_schema.clone())
			.unwrap_or_else(|| "staging".to_string()),
		mapping_schema: mapping_schema.clone(),
		target_schema: defaults
			.and_then(|defaults| defaults.target_schema.clone())
			.unwrap_or_else(|| "public".to_string()),
		checkpoint_table: format!("{mapping_schema}.job_checkpoint"),
		validation_report_table: format!("{mapping_schema}.validation_report"),
		operations: vec![
			BootstrapOperation::EnsureInternalSchema {
				schema: mapping_schema,
			},
			BootstrapOperation::EnsureStagingSchema {
				schema: defaults
					.and_then(|defaults| defaults.staging_schema.clone())
					.unwrap_or_else(|| "staging".to_string()),
			},
			BootstrapOperation::EnsureMappingRegistry,
			BootstrapOperation::EnsureCheckpointTables,
			BootstrapOperation::EnsureValidationReport,
			BootstrapOperation::EnsureRunLog,
		],
	}
}

/// Build a table-scoped target plan.
///
/// # Errors
///
/// Returns [`TargetPlanError`] when the table does not exist.
pub fn build_table_plan(config: &MigrationConfig, table_name: &str) -> Result<TableTargetPlan, TargetPlanError> {
	let Some(table) = config.tables.get(table_name) else {
		return Err(TargetPlanError::UnknownTable {
			table: table_name.to_string(),
		});
	};

	let staging_schema = table.staging_schema.as_deref().unwrap_or("staging");
	let target_schema = table.target_schema.as_deref().unwrap_or("public");
	let mapping_schema = table.mapping_schema.as_deref().unwrap_or("migration");
	let staging_table = format!("{staging_schema}.{}", table.target_table);
	let target_table = format!("{target_schema}.{}", table.target_table);
	let requires_mapping = requires_mapping(table);
	let staging_columns = staging_columns(table);
	let mapping_table = table
		.mapping
		.as_ref()
		.map(|mapping| mapping.table.clone())
		.or_else(|| requires_mapping.then(|| format!("{mapping_schema}.map_{table_name}")));
	let staging_sql = build_create_staging_table_sql(&StagingTableSpec {
		table: staging_table.clone(),
		columns: staging_columns
			.iter()
			.map(|column| StagingColumnSpec {
				name: column.source_name.clone(),
				sql_type: column.sql_type.clone(),
			})
			.collect(),
	})?;
	let mapping_contract = mapping_table
		.as_ref()
		.map(|mapping_table| -> Result<MappingContract, TargetPlanError> {
		let old_id_column = mapping_old_column(table);
		let new_id_column = mapping_new_column(table);
		let source_column = mapping_source_column(table);
		Ok(MappingContract {
			table: mapping_table.clone(),
			old_id_column: old_id_column.clone(),
			new_id_column: new_id_column.clone(),
			create_sql: build_create_mapping_table_sql(&MappingTableSpec {
				table: mapping_table.clone(),
				old_id_column: old_id_column.clone(),
				new_id_column: new_id_column.clone(),
			})?,
			upsert_sql: build_mapping_upsert_sql(&MappingUpsertSpec {
				staging_table: staging_table.clone(),
				mapping_table: mapping_table.clone(),
				source_column,
				old_id_column,
				new_id_column,
			})?,
		})
		})
		.transpose()?;
	let copy_contract = CopyContract {
		table: staging_table.clone(),
		columns: staging_columns
			.iter()
			.map(|column| column.source_name.clone())
			.collect(),
		batch_size: config
			.postgres
			.as_ref()
			.and_then(|postgres| postgres.copy_batch_size)
			.unwrap_or(DEFAULT_COPY_BATCH_SIZE),
		format: CopyFormat::Text,
		sql: build_copy_into_staging_sql(&CopyIntoStagingSpec {
			table: staging_table.clone(),
			columns: staging_columns
				.iter()
				.map(|column| column.source_name.clone())
				.collect(),
		})?,
	};
	let load_columns = load_columns(table, mapping_contract.as_ref());
	let conflict_columns = target_conflict_columns(table);
	let load_contract = LoadContract {
		mode: table_mode_label(table.mode.as_ref()).to_string(),
		staging_table: staging_table.clone(),
		target_table: target_table.clone(),
		mapping_table: mapping_table.clone(),
		staging_columns: copy_contract.columns.clone(),
		target_columns: load_columns
			.iter()
			.map(|column| column.target_column.clone())
			.collect(),
		requires_mapping,
		analyze_after_load: true,
		conflict_columns: conflict_columns.clone(),
		sql: build_load_into_target_sql(&LoadIntoTargetSpec {
			staging_table: staging_table.clone(),
			target_table: target_table.clone(),
			columns: load_columns,
			conflict_columns,
		})?,
	};

	let mut operations = vec![TargetOperation::EnsureStagingTable {
		table: staging_table.clone(),
		columns: staging_columns.clone(),
		sql: staging_sql,
	}];
	if let Some(mapping_contract) = &mapping_contract {
		operations.push(TargetOperation::EnsureMappingTable {
			table: mapping_contract.table.clone(),
			old_id_column: mapping_contract.old_id_column.clone(),
			new_id_column: mapping_contract.new_id_column.clone(),
			contract: MAPPING_CONTRACT,
			sql: mapping_contract.create_sql.clone(),
		});
	}
	operations.push(TargetOperation::CopyIntoStaging {
		contract: copy_contract.clone(),
	});
	operations.push(TargetOperation::LoadTarget {
		contract: load_contract.clone(),
	});
	operations.push(TargetOperation::AnalyzeTarget {
		table: target_table.clone(),
	});

	Ok(TableTargetPlan {
		table: table_name.to_string(),
		staging_table,
		target_table,
		mapping_table,
		requires_mapping,
		staging_columns,
		mapping_contract,
		copy_contract,
		load_contract,
		operations,
	})
}

/// Build the target upsert contract used by CDC replay for a table.
///
/// # Errors
///
/// Returns [`TargetPlanError`] when the table is unknown or lacks a usable conflict key.
pub fn build_cdc_apply_contract(config: &MigrationConfig, table_name: &str) -> Result<CdcApplyContract, TargetPlanError> {
	let Some(table) = config.tables.get(table_name) else {
		return Err(TargetPlanError::UnknownTable {
			table: table_name.to_string(),
		});
	};
	let target_plan = build_table_plan(config, table_name)?;
	let conflict_columns = cdc_conflict_columns(table)
		.into_iter()
		.collect::<Vec<_>>();
	if conflict_columns.is_empty() {
		return Err(TargetPlanError::MissingCdcConflictKey {
			table: table_name.to_string(),
		});
	}

	Ok(CdcApplyContract {
		staging_table: target_plan.staging_table.clone(),
		target_table: target_plan.target_table.clone(),
		conflict_columns: conflict_columns.clone(),
		sql: build_upsert_into_target_sql(&UpsertIntoTargetSpec {
			staging_table: target_plan.staging_table,
			target_table: target_plan.target_table,
			columns: load_columns(table, target_plan.mapping_contract.as_ref()),
			conflict_columns,
		})?,
	})
}

fn staging_columns(table: &TableConfig) -> Vec<StagingColumn> {
	let mut columns = Vec::new();

	if let Some(primary_key) = &table.primary_key {
		push_staging_column(
			&mut columns,
			StagingColumn {
				source_name: primary_key.source.clone(),
				kind: StagingColumnKind::PrimaryKeyMapping,
				sql_type: primary_key
					.source_type
					.clone()
					.or_else(|| primary_key.target_type.clone())
					.unwrap_or_else(|| "TEXT".to_string()),
			},
		);
	}
	for column in &table.columns {
		if let Some(source) = &column.source {
			let kind = match column.kind {
				Some(ColumnKind::PrimaryKeyMapping) => StagingColumnKind::PrimaryKeyMapping,
				Some(ColumnKind::ForeignKeyMapping) => StagingColumnKind::ForeignKeyMapping,
				Some(ColumnKind::Expression) => StagingColumnKind::Expression,
				_ => StagingColumnKind::Direct,
			};
			push_staging_column(
				&mut columns,
				StagingColumn {
					source_name: source.clone(),
					kind,
					sql_type: column.target_type.clone().unwrap_or_else(|| "TEXT".to_string()),
				},
			);
		}
	}
	for foreign_key in &table.foreign_keys {
		push_staging_column(
			&mut columns,
			StagingColumn {
				source_name: foreign_key.source_column.clone(),
				kind: StagingColumnKind::ForeignKeyMapping,
				sql_type: "TEXT".to_string(),
			},
		);
	}
	if let Some(chunk) = &table.chunk {
		if let Some(column) = &chunk.column {
			push_staging_column(
				&mut columns,
				StagingColumn {
					source_name: column.clone(),
					kind: StagingColumnKind::Direct,
					sql_type: "TEXT".to_string(),
				},
			);
		}
		if let Some(parent_join_column) = &chunk.parent_join_column {
			push_staging_column(
				&mut columns,
				StagingColumn {
					source_name: parent_join_column.clone(),
					kind: StagingColumnKind::ForeignKeyMapping,
					sql_type: "TEXT".to_string(),
				},
			);
		}
	}

	columns
}

fn load_columns(table: &TableConfig, mapping_contract: Option<&MappingContract>) -> Vec<LoadColumnSpec> {
	let mut columns = Vec::new();

	for column in &table.columns {
		let expression = match column.kind {
			Some(ColumnKind::PrimaryKeyMapping) => mapping_contract.map(|mapping_contract| {
				LoadValueExpression::PrimaryKeyMapping {
					mapping_table: mapping_contract.table.clone(),
					source_column: column
						.source
						.clone()
						.or_else(|| table.primary_key.as_ref().map(|primary_key| primary_key.source.clone()))
						.unwrap_or_else(|| mapping_contract.old_id_column.clone()),
					mapping_old_column: mapping_contract.old_id_column.clone(),
					mapping_new_column: mapping_contract.new_id_column.clone(),
				}
			}),
			Some(ColumnKind::Expression) => Some(LoadValueExpression::RawExpression {
				sql: column.expression.clone().unwrap_or_else(|| "NULL".to_string()),
				source_column: column.source.clone(),
			}),
			Some(ColumnKind::ForeignKeyMapping) => None,
			_ => column.source.clone().map(|source| LoadValueExpression::StagingColumn {
				source_column: source,
			}),
		}
		.or_else(|| {
			column.expression.clone().map(|sql| LoadValueExpression::RawExpression {
				sql,
				source_column: column.source.clone(),
			})
		});

		if let Some(expression) = expression {
			push_load_column(
				&mut columns,
				LoadColumnSpec {
					target_column: column.target.clone(),
					expression,
				},
			);
		}
	}

	for foreign_key in &table.foreign_keys {
		push_load_column(
			&mut columns,
			LoadColumnSpec {
				target_column: foreign_key.target_column.clone(),
				expression: LoadValueExpression::ForeignKeyMapping {
					mapping_table: foreign_key.mapping_table.clone(),
					source_column: foreign_key.source_column.clone(),
					mapping_old_column: foreign_key.mapping_old_column.clone(),
					mapping_new_column: foreign_key.mapping_new_column.clone(),
					nullable: foreign_key.nullable,
				},
			},
		);
	}

	columns
}

/// Target columns used for the idempotency `ON CONFLICT` guard on the final
/// load: the target primary key when the table declares one (covers every
/// mapped mode and direct_copy tables that opt in via `primary_key`), otherwise
/// none so non-keyed tables append no clause.
fn target_conflict_columns(table: &TableConfig) -> Vec<String> {
	table
		.primary_key
		.as_ref()
		.map(|primary_key| vec![primary_key.target.clone()])
		.or_else(|| {
			table
				.columns
				.iter()
				.find(|column| matches!(column.kind, Some(ColumnKind::PrimaryKeyMapping)))
				.map(|column| vec![column.target.clone()])
		})
		.unwrap_or_default()
}

fn mapping_source_column(table: &TableConfig) -> String {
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
		.unwrap_or_else(|| mapping_old_column(table))
}

fn cdc_conflict_columns(table: &TableConfig) -> Vec<String> {
	table
		.primary_key
		.as_ref()
		.map(|primary_key| vec![primary_key.target.clone()])
		.or_else(|| {
			table
				.columns
				.iter()
				.find(|column| matches!(column.kind, Some(ColumnKind::PrimaryKeyMapping)))
				.map(|column| vec![column.target.clone()])
		})
		.unwrap_or_default()
}

fn mapping_old_column(table: &TableConfig) -> String {
	table
		.mapping
		.as_ref()
		.map(|mapping| mapping.old_column.clone())
		.or_else(|| table.primary_key.as_ref().map(|primary_key| primary_key.source.clone()))
		.unwrap_or_else(|| "old_id".to_string())
}

fn mapping_new_column(table: &TableConfig) -> String {
	table
		.mapping
		.as_ref()
		.map(|mapping| mapping.new_column.clone())
		.or_else(|| table.primary_key.as_ref().map(|primary_key| primary_key.target.clone()))
		.unwrap_or_else(|| "new_id".to_string())
}

fn push_staging_column(columns: &mut Vec<StagingColumn>, candidate: StagingColumn) {
	if !columns
		.iter()
		.any(|column| column.source_name == candidate.source_name)
	{
		columns.push(candidate);
	}
}


fn push_load_column(columns: &mut Vec<LoadColumnSpec>, candidate: LoadColumnSpec) {
	if !columns
		.iter()
		.any(|column| column.target_column == candidate.target_column)
	{
		columns.push(candidate);
	}
}

fn requires_mapping(table: &TableConfig) -> bool {
	matches!(
		table.mode,
		Some(TableMode::ParentWithMapping)
			| Some(TableMode::ChildWithMapping)
			| Some(TableMode::DetailWithMapping)
			| Some(TableMode::HugeTable)
	)
}

fn table_mode_label(mode: Option<&TableMode>) -> &'static str {
	match mode {
		Some(TableMode::DirectCopy) => "direct_copy",
		Some(TableMode::ReferenceTable) => "reference_table",
		Some(TableMode::ParentWithMapping) => "parent_with_mapping",
		Some(TableMode::ChildWithMapping) => "child_with_mapping",
		Some(TableMode::DetailWithMapping) => "detail_with_mapping",
		Some(TableMode::HugeTable) => "huge_table",
		Some(TableMode::CdcApply) => "cdc_apply",
		None => "unknown",
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use migrator_config::load_config_str;
	use std::sync::{Mutex, OnceLock};

	fn env_lock() -> &'static Mutex<()> {
		static ENV_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
		ENV_LOCK.get_or_init(|| Mutex::new(()))
	}

	#[test]
	fn builds_bootstrap_plan_from_defaults() -> Result<(), Box<dyn std::error::Error>> {
		let config = load_config_str(&base_config(
			r#"
  users:
    source_table: users
    target_table: users
    mysql_source: default
    mode: direct_copy
    resource_class: small
    columns: [{ source: id, target: id, kind: direct }]
"#,
		))?;

		let plan = build_bootstrap_plan(&config);

		assert_eq!(plan.staging_schema, "staging");
		assert_eq!(plan.mapping_schema, "migration");
		assert_eq!(plan.checkpoint_table, "migration.job_checkpoint");
		assert_eq!(plan.validation_report_table, "migration.validation_report");
		// migration schema, staging schema, mapping_registry, checkpoint,
		// validation_report, run_log.
		assert_eq!(plan.operations.len(), 6);
		assert!(matches!(plan.operations[1], BootstrapOperation::EnsureStagingSchema { .. }));
		Ok(())
	}

	#[test]
	fn builds_mapping_target_plan_for_parent_mapping_table() -> Result<(), Box<dyn std::error::Error>> {
		let config = load_config_str(&base_config(
			r#"
  users:
    source_table: users
    target_table: users
    mysql_source: default
    mode: parent_with_mapping
    resource_class: small
    primary_key: { source: id_user, target: id }
    mapping: { table: migration.map_users, old_column: old_id_user, new_column: new_user_id }
    columns: [{ source: id_user, target: id, kind: primary_key_mapping }]
"#,
		))?;

		let plan = build_table_plan(&config, "users")?;

		assert!(plan.requires_mapping);
		assert_eq!(plan.mapping_table.as_deref(), Some("migration.map_users"));
		assert_eq!(plan.mapping_contract.as_ref().map(|contract| contract.table.as_str()), Some("migration.map_users"));
		assert!(plan.mapping_contract.as_ref().is_some_and(|contract| contract.create_sql.contains("CREATE TABLE IF NOT EXISTS \"migration\".\"map_users\"")));
		assert!(plan.mapping_contract.as_ref().is_some_and(|contract| contract.upsert_sql.contains("uuidv7()")));
		assert_eq!(plan.copy_contract.columns, vec!["id_user"]);
		assert_eq!(plan.copy_contract.sql, "COPY \"staging\".\"users\" (\"id_user\") FROM STDIN WITH (FORMAT text)");
		assert_eq!(plan.load_contract.mode, "parent_with_mapping");
		assert!(plan.load_contract.sql.contains("LEFT JOIN \"migration\".\"map_users\" AS pk_map_0"));
		assert!(plan.operations.iter().any(|operation| matches!(
			operation,
			TargetOperation::EnsureMappingTable { contract, .. } if *contract == MAPPING_CONTRACT
		)));
		assert!(plan.operations.iter().any(|operation| matches!(
			operation,
			TargetOperation::CopyIntoStaging { contract } if contract.batch_size == DEFAULT_COPY_BATCH_SIZE
		)));
		Ok(())
	}

	#[test]
	fn builds_cdc_apply_contract_with_on_conflict_sql() -> Result<(), Box<dyn std::error::Error>> {
		let config = load_config_str(&base_config(
			r#"
  users_apply:
    source_table: users
    target_table: users
    mysql_source: default
    mode: cdc_apply
    resource_class: small
    primary_key: { source: id_user, target: id }
    mapping: { table: migration.map_users, old_column: old_id_user, new_column: new_user_id }
    columns:
      - { source: id_user, target: id, kind: primary_key_mapping }
      - { source: name, target: name, kind: direct }
"#,
		))?;

		let contract = build_cdc_apply_contract(&config, "users_apply")?;

		assert_eq!(contract.conflict_columns, vec!["id"]);
		assert!(contract.sql.contains("ON CONFLICT (\"id\") DO UPDATE SET \"name\" = EXCLUDED.\"name\""));
		assert!(contract.sql.contains("LEFT JOIN \"migration\".\"map_users\" AS pk_map_0"));
		Ok(())
	}

	#[test]
	fn builds_direct_copy_plan_without_mapping() -> Result<(), Box<dyn std::error::Error>> {
		let config = load_config_str(&base_config(
			r#"
  countries:
    source_table: countries
    target_table: countries
    mysql_source: default
    mode: direct_copy
    resource_class: small
    columns: [{ source: id_country, target: id_country, kind: direct }]
"#,
		))?;

		let plan = build_table_plan(&config, "countries")?;

		assert!(!plan.requires_mapping);
		assert!(plan.mapping_table.is_none());
		assert!(plan.mapping_contract.is_none());
		assert_eq!(plan.copy_contract.format, CopyFormat::Text);
		assert_eq!(plan.copy_contract.sql, "COPY \"staging\".\"countries\" (\"id_country\") FROM STDIN WITH (FORMAT text)");
		assert_eq!(plan.load_contract.target_columns, vec!["id_country"]);
		assert_eq!(plan.load_contract.sql, "INSERT INTO \"public\".\"countries\" (\"id_country\") SELECT staging.\"id_country\" AS \"id_country\" FROM \"staging\".\"countries\" AS staging");
		assert!(plan
			.operations
			.iter()
			.all(|operation| !matches!(operation, TargetOperation::EnsureMappingTable { .. })));
		Ok(())
	}

	#[test]
	fn resolves_postgres_connection_from_env() -> Result<(), Box<dyn std::error::Error>> {
		let _guard = env_lock().lock().expect("env lock");
		std::env::set_var("POSTGRES_DSN", "postgres://demo");

		let config = load_config_str(&base_config(
			r#"
  countries:
    source_table: countries
    target_table: countries
    mysql_source: default
    mode: direct_copy
    resource_class: small
    columns: [{ source: id_country, target: id_country, kind: direct }]
"#,
		))?;

		let connection = resolve_postgres_connection(&config)?;

		assert_eq!(connection.dsn, "postgres://demo");
		assert_eq!(connection.copy_batch_size, DEFAULT_COPY_BATCH_SIZE);

		std::env::remove_var("POSTGRES_DSN");
		Ok(())
	}

	#[test]
	fn builds_runtime_bootstrap_plan_with_connection() -> Result<(), Box<dyn std::error::Error>> {
		let _guard = env_lock().lock().expect("env lock");
		std::env::set_var("POSTGRES_DSN", "postgres://demo");

		let config = load_config_str(&base_config(
			r#"
  countries:
    source_table: countries
    target_table: countries
    mysql_source: default
    mode: direct_copy
    resource_class: small
    columns: [{ source: id_country, target: id_country, kind: direct }]
"#,
		))?;

		let runtime = build_runtime_bootstrap_plan(&config)?;

		assert_eq!(runtime.connection.dsn, "postgres://demo");
		assert_eq!(runtime.bootstrap.validation_report_table, "migration.validation_report");

		std::env::remove_var("POSTGRES_DSN");
		Ok(())
	}

	fn base_config(tables: &str) -> String {
		format!(
			r#"
project: {{ name: demo }}
runtime: {{ max_parallel_tables: 2 }}
mysql: {{ dsn_env: MYSQL_DSN }}
postgres: {{ dsn_env: POSTGRES_DSN }}
resource_classes:
  small: {{ max_parallel_tables: 2, max_parallel_chunks: 1 }}
tables:
{tables}
"#
		)
	}
}