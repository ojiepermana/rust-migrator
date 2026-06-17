//! Execution orchestration that ties together planner, jobs, source, and target plans.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::hash::{Hash, Hasher};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use migrator_cdc::{build_apply_plan, build_delete_sqls, build_staging_insert_sql, EventEnvelope, TableApplyPlan};
use migrator_config::MigrationConfig;
use migrator_jobs::{FileJobsRepository, JobRun, JobsError, JobsRepository, Status, StatusSnapshot, TableJob, TableJobSeed};
use migrator_mysql_source::{
    build_source_plans, discover_runtime_source_plans, MySqlConnectionSpec, RuntimeSourceChunk,
    SourcePlanError, SourceTablePlan,
};
use migrator_planner::ExecutionPlan;
use migrator_postgres_target::{
    build_bootstrap_plan, build_table_plan, resolve_postgres_connection, BootstrapOperation,
    BootstrapPlan, TableTargetPlan, TargetOperation, TargetPlanError,
};
use migrator_sqlbuilder::{quote_postgres_identifier, SqlBuilderError};
use migrator_validator::{
    build_table_validation_plan, TableValidationPlan, ValidationCheck, ValidatorError,
};
use mysql::{prelude::Queryable, Opts, Pool, Value as MySqlValue};
use postgres::{Client, NoTls};
use thiserror::Error;

/// Backends available for executing planned SQL work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionMode {
    Record,
    Live,
}

impl ExecutionMode {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Record => "record",
            Self::Live => "live",
        }
    }
}

impl FromStr for ExecutionMode {
    type Err = ParseExecutionModeError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "record" => Ok(Self::Record),
            "live" => Ok(Self::Live),
            _ => Err(ParseExecutionModeError {
                value: value.to_string(),
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("unknown execution mode `{value}`")]
pub struct ParseExecutionModeError {
    value: String,
}

/// Ordered table phases executed by the engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TablePhase {
    Prepare,
    Staging,
    Mapping,
    TargetLoad,
    Validate,
}

impl TablePhase {
    #[must_use]
    pub const fn next(self) -> Option<Self> {
        match self {
            Self::Prepare => Some(Self::Staging),
            Self::Staging => Some(Self::Mapping),
            Self::Mapping => Some(Self::TargetLoad),
            Self::TargetLoad => Some(Self::Validate),
            Self::Validate => None,
        }
    }

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Prepare => "prepare",
            Self::Staging => "staging",
            Self::Mapping => "mapping",
            Self::TargetLoad => "target_load",
            Self::Validate => "validate",
        }
    }
}

/// Operator-facing summary returned by `prepare`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparationReport {
    pub repository_path: PathBuf,
    pub bootstrap: BootstrapPlan,
    pub tables: Vec<PreparedTable>,
    pub snapshot: StatusSnapshot,
}

/// Operator-facing summary returned by `run` and `resume`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunReport {
    pub repository_path: PathBuf,
    pub execution_mode: ExecutionMode,
    pub execution_log_path: PathBuf,
    pub executed_tables: Vec<String>,
    pub blocked_tables: Vec<String>,
    pub executed_chunks: usize,
    pub snapshot: StatusSnapshot,
}

/// Operator-facing summary returned by CDC replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcRunReport {
    pub repository_path: PathBuf,
    pub execution_mode: ExecutionMode,
    pub execution_log_path: PathBuf,
    pub replay_tables: usize,
    pub replay_operations: usize,
    pub applied_tables: usize,
    pub applied_operations: usize,
    pub blocked_deletes: usize,
    pub unmanaged_events: usize,
    pub executed_tables: Vec<String>,
    pub blocked_tables: Vec<String>,
    pub snapshot: StatusSnapshot,
}

/// Operator-facing summary returned by `status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineStatusReport {
    pub repository_path: PathBuf,
    pub snapshot: StatusSnapshot,
}

/// Summary of a prepared table plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedTable {
    pub table: String,
    pub node: String,
    pub chunks: usize,
    pub requires_mapping: bool,
    pub staging_table: String,
    pub target_table: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TableExecutionPlan {
    table: String,
    node: String,
    resource_class: String,
    dependencies: Vec<String>,
    source: SourceTablePlan,
    source_connection: Option<MySqlConnectionSpec>,
    source_chunks: Vec<RuntimeSourceChunk>,
    target: TableTargetPlan,
    validation: TableValidationPlan,
}

/// Orchestrates checkpointed migration execution.
#[derive(Debug, Clone)]
pub struct MigrationEngine {
    repository: FileJobsRepository,
    execution_mode: ExecutionMode,
}

impl MigrationEngine {
    #[must_use]
    pub fn new(repository_path: impl AsRef<Path>) -> Self {
        Self::new_with_mode(repository_path, ExecutionMode::Record)
    }

    #[must_use]
    pub fn new_with_mode(repository_path: impl AsRef<Path>, execution_mode: ExecutionMode) -> Self {
        Self {
            repository: FileJobsRepository::new(repository_path),
            execution_mode,
        }
    }

    #[must_use]
    pub fn repository_path(&self) -> &Path {
        self.repository.path()
    }

    #[must_use]
    pub const fn execution_mode(&self) -> ExecutionMode {
        self.execution_mode
    }

    #[must_use]
    pub fn execution_log_path(&self) -> PathBuf {
        let repository_path = self.repository.path();
        let stem = repository_path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .unwrap_or("migration");
        repository_path.with_file_name(format!("{stem}.execution.log"))
    }

    /// Create or refresh the checkpoint repository and materialize source/target plans.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError`] when source/target planning or repository I/O fails.
    pub fn prepare(&self, config: &MigrationConfig, plan: &ExecutionPlan) -> Result<PreparationReport, EngineError> {
        let table_plans = build_table_execution_plans(config, plan, self.execution_mode)?;
        let mut run = self.load_or_prepare_run(config, &table_plans)?;
        run.refresh_waiting_tables();
        self.repository.save(&run)?;

        let mut tables = table_plans
            .values()
            .map(|table| PreparedTable {
                table: table.table.clone(),
                node: table.node.clone(),
                chunks: table.source_chunks.len(),
                requires_mapping: table.target.requires_mapping,
                staging_table: table.target.staging_table.clone(),
                target_table: table.target.target_table.clone(),
            })
            .collect::<Vec<_>>();
        tables.sort_by(|left, right| left.table.cmp(&right.table));

        Ok(PreparationReport {
            repository_path: self.repository.path().to_path_buf(),
            bootstrap: build_bootstrap_plan(config),
            tables,
            snapshot: run.snapshot(),
        })
    }

    /// Run every currently ready table in planner order.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError`] when the planner is not runnable or execution
    /// state cannot be persisted.
    pub fn run(&self, config: &MigrationConfig, plan: &ExecutionPlan) -> Result<RunReport, EngineError> {
        self.run_internal(config, plan, None, false)
    }

    /// Run a single table if it is ready.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError`] when the table is missing, blocked, or repository
    /// operations fail.
    pub fn run_table(
        &self,
        config: &MigrationConfig,
        plan: &ExecutionPlan,
        table_name: &str,
    ) -> Result<RunReport, EngineError> {
        if !config.tables.contains_key(table_name) {
            return Err(EngineError::UnknownTable {
                table: table_name.to_string(),
            });
        }
        self.run_internal(config, plan, Some(table_name), false)
    }

    /// Resume a previously checkpointed run by re-queuing retryable failures.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError`] when checkpoint state cannot be read or updated.
    pub fn resume(&self, config: &MigrationConfig, plan: &ExecutionPlan) -> Result<RunReport, EngineError> {
        self.run_internal(config, plan, None, true)
    }

    /// Load the current checkpoint snapshot.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError`] when source/target planning or repository I/O fails.
    pub fn status(&self, config: &MigrationConfig, plan: &ExecutionPlan) -> Result<EngineStatusReport, EngineError> {
        let table_plans = build_table_execution_plans(config, plan, self.execution_mode)?;
        let run = self.load_or_prepare_run(config, &table_plans)?;
        Ok(EngineStatusReport {
            repository_path: self.repository.path().to_path_buf(),
            snapshot: run.snapshot(),
        })
    }

    /// Apply a batch of CDC events using the shared checkpoint lifecycle.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError`] when the CDC apply plan cannot be built,
    /// checkpoint state cannot be updated, or PostgreSQL execution fails.
    pub fn cdc_apply(
        &self,
        config: &MigrationConfig,
        plan: &ExecutionPlan,
        events: &[EventEnvelope],
    ) -> Result<CdcRunReport, EngineError> {
        if !plan.runnable() {
            return Err(EngineError::PlanNotRunnable);
        }

        let apply_plan = build_apply_plan(config, events)?;
        let seeds = build_cdc_job_seeds(config, plan, &apply_plan);
        let mut run = self.repository.load_or_initialize(project_name(config), seeds.clone())?;
        reconcile_cdc_run(&mut run, &seeds);
        prepare_cdc_run(&mut run, &seeds);
        self.repository.save(&run)?;

        if self.execution_mode == ExecutionMode::Live {
            self.execute_bootstrap(config)?;
        }

        let mut executed_tables = Vec::new();
        let mut blocked_tables = BTreeSet::new();
        let mut applied_tables = 0usize;
        let mut applied_operations = 0usize;
        let table_lookup = apply_plan
            .table_plans
            .iter()
            .map(|table_plan| (table_plan.table.clone(), table_plan))
            .collect::<BTreeMap<_, _>>();

        let mut live_client = if self.execution_mode == ExecutionMode::Live {
            let connection = resolve_postgres_connection(config)?;
            Some(Client::connect(&connection.dsn, NoTls).map_err(|source| EngineError::Postgres {
                table: "cdc_apply".to_string(),
                source,
            })?)
        } else {
            None
        };

        for stage in &plan.stages {
            for node in stage {
                for table_name in &node.members {
                    let Some(table_plan) = table_lookup.get(table_name) else {
                        continue;
                    };
                    let Some(job) = run.tables.get(table_name) else {
                        continue;
                    };
                    if matches!(job.status, Status::Done | Status::Skipped | Status::FailedFatal) {
                        continue;
                    }
                    if job.status != Status::Ready {
                        blocked_tables.insert(table_name.clone());
                        continue;
                    }

                    let execution = match self.execution_mode {
                        ExecutionMode::Record => self.execute_record_cdc_table(&mut run, table_plan),
                        ExecutionMode::Live => self.execute_live_cdc_table(
                            &mut run,
                            live_client
                                .as_mut()
                                .expect("live client must exist when executing in live mode"),
                            table_plan,
                        ),
                    };

                    match execution {
                        Ok(applied_operation_count) => {
                            executed_tables.push(table_name.clone());
                            applied_tables += 1;
                            applied_operations += applied_operation_count;
                        }
                        Err(error) => {
                            mark_cdc_failure(&mut run, table_name, &cdc_chunk_key(table_name), &error.to_string())?;
                            self.repository.save(&run)?;
                            return Err(error);
                        }
                    }
                }
            }
        }

        self.repository.save(&run)?;

        Ok(CdcRunReport {
            repository_path: self.repository.path().to_path_buf(),
            execution_mode: self.execution_mode,
            execution_log_path: self.execution_log_path(),
            replay_tables: apply_plan.table_plans.len(),
            replay_operations: apply_plan.replay.planned_operations,
            applied_tables,
            applied_operations,
            blocked_deletes: apply_plan.replay.blocked_deletes,
            unmanaged_events: apply_plan.replay.unmanaged_events,
            executed_tables,
            blocked_tables: blocked_tables.into_iter().collect(),
            snapshot: run.snapshot(),
        })
    }

    fn run_internal(
        &self,
        config: &MigrationConfig,
        plan: &ExecutionPlan,
        table_filter: Option<&str>,
        resume: bool,
    ) -> Result<RunReport, EngineError> {
        if !plan.runnable() {
            return Err(EngineError::PlanNotRunnable);
        }

        let table_plans = build_table_execution_plans(config, plan, self.execution_mode)?;
        let mut run = self.load_or_prepare_run(config, &table_plans)?;
        if resume {
            run.reset_retryable();
            self.repository.save(&run)?;
        }

        if self.execution_mode == ExecutionMode::Live {
            self.execute_bootstrap(config)?;
        }

        let mut executed_tables = Vec::new();
        let mut blocked_tables = BTreeSet::new();
        let mut executed_chunks = 0usize;

        for stage in &plan.stages {
            for node in stage {
                for table_name in &node.members {
                    if table_filter.is_some_and(|expected| expected != table_name) {
                        continue;
                    }

                    let Some(job) = run.tables.get(table_name) else {
                        continue;
                    };
                    if matches!(job.status, Status::Done | Status::Skipped | Status::FailedFatal) {
                        continue;
                    }
                    if job.status != Status::Ready {
                        blocked_tables.insert(table_name.clone());
                        continue;
                    }

                    let table_plan = table_plans.get(table_name).expect("table plan must exist");
                    self.execute_table(&mut run, config, table_plan)?;
                    executed_chunks += table_plan.source_chunks.len();
                    executed_tables.push(table_name.clone());
                }
            }
        }

        self.repository.save(&run)?;

        Ok(RunReport {
            repository_path: self.repository.path().to_path_buf(),
            execution_mode: self.execution_mode,
            execution_log_path: self.execution_log_path(),
            executed_tables,
            blocked_tables: blocked_tables.into_iter().collect(),
            executed_chunks,
            snapshot: run.snapshot(),
        })
    }

    fn execute_table(
        &self,
        run: &mut JobRun,
        config: &MigrationConfig,
        table_plan: &TableExecutionPlan,
    ) -> Result<(), EngineError> {
        match self.execution_mode {
            ExecutionMode::Record => self.execute_record_table(run, table_plan),
            ExecutionMode::Live => self.execute_live_table(run, config, table_plan),
        }
    }

    fn execute_record_table(&self, run: &mut JobRun, table_plan: &TableExecutionPlan) -> Result<(), EngineError> {
        self.record_table_setup(table_plan)?;
        run.transition_table(&table_plan.table, Status::Running, None)?;
        self.repository.save(run)?;

        for chunk in &table_plan.source_chunks {
            run.transition_chunk(&table_plan.table, &chunk.key.0, Status::Running, None)?;
            self.repository.save(run)?;
            let rendered_sql = render_mysql_sql(&chunk.read_contract.sql, &chunk.parameters);
            self.record_chunk_source_read(table_plan, &chunk.key.0, &rendered_sql)?;
            self.record_chunk_staging_load(table_plan, &chunk.key.0)?;
            run.transition_chunk(&table_plan.table, &chunk.key.0, Status::StagingLoaded, None)?;
            self.repository.save(run)?;
            if table_plan.target.requires_mapping {
                self.record_chunk_mapping(table_plan, &chunk.key.0)?;
                run.transition_chunk(&table_plan.table, &chunk.key.0, Status::MappingGenerated, None)?;
                self.repository.save(run)?;
            }
            self.record_chunk_target_load(table_plan, &chunk.key.0)?;
            run.transition_chunk(&table_plan.table, &chunk.key.0, Status::TargetLoaded, None)?;
            self.repository.save(run)?;
            self.record_chunk_validation(table_plan, &chunk.key.0)?;
            run.transition_chunk(&table_plan.table, &chunk.key.0, Status::Validated, None)?;
            self.repository.save(run)?;
            run.transition_chunk(&table_plan.table, &chunk.key.0, Status::Done, None)?;
            self.repository.save(run)?;
        }

        run.transition_table(&table_plan.table, Status::StagingLoaded, None)?;
        self.repository.save(run)?;
        if table_plan.target.requires_mapping {
            run.transition_table(&table_plan.table, Status::MappingGenerated, None)?;
            self.repository.save(run)?;
        }
        run.transition_table(&table_plan.table, Status::TargetLoaded, None)?;
        self.repository.save(run)?;
        self.record_table_validation(table_plan)?;
        run.transition_table(&table_plan.table, Status::Validated, None)?;
        self.repository.save(run)?;
        run.transition_table(&table_plan.table, Status::Done, None)?;
        self.repository.save(run)?;
        Ok(())
    }

    fn execute_live_table(
        &self,
        run: &mut JobRun,
        config: &MigrationConfig,
        table_plan: &TableExecutionPlan,
    ) -> Result<(), EngineError> {
        let mut executor = LiveTableExecutor::connect(config, table_plan)?;
        self.record_table_setup(table_plan)?;
        executor.ensure_table_setup(table_plan)?;

        run.transition_table(&table_plan.table, Status::Running, None)?;
        self.repository.save(run)?;

        for chunk in &table_plan.source_chunks {
            let rendered_sql = render_mysql_sql(&chunk.read_contract.sql, &chunk.parameters);

            run.transition_chunk(&table_plan.table, &chunk.key.0, Status::Running, None)?;
            self.repository.save(run)?;

            self.record_chunk_source_read(table_plan, &chunk.key.0, &rendered_sql)?;
            executor.truncate_staging(table_plan)?;
            self.record_chunk_staging_load(table_plan, &chunk.key.0)?;
            executor.copy_chunk_into_staging(table_plan, chunk, &rendered_sql)?;
            run.transition_chunk(&table_plan.table, &chunk.key.0, Status::StagingLoaded, None)?;
            self.repository.save(run)?;

            if table_plan.target.requires_mapping {
                self.record_chunk_mapping(table_plan, &chunk.key.0)?;
                executor.execute_postgres_sql(
                    &table_plan.table,
                    &table_plan
                        .target
                        .mapping_contract
                        .as_ref()
                        .expect("mapping contract should exist")
                        .upsert_sql,
                )?;
                run.transition_chunk(&table_plan.table, &chunk.key.0, Status::MappingGenerated, None)?;
                self.repository.save(run)?;
            }

            self.record_chunk_target_load(table_plan, &chunk.key.0)?;
            executor.execute_postgres_sql(&table_plan.table, &table_plan.target.load_contract.sql)?;
            run.transition_chunk(&table_plan.table, &chunk.key.0, Status::TargetLoaded, None)?;
            self.repository.save(run)?;

            self.record_chunk_validation(table_plan, &chunk.key.0)?;
            executor.execute_postgres_sql(
                &table_plan.table,
                &format!("ANALYZE {}", table_plan.target.target_table),
            )?;
            run.transition_chunk(&table_plan.table, &chunk.key.0, Status::Validated, None)?;
            self.repository.save(run)?;
            run.transition_chunk(&table_plan.table, &chunk.key.0, Status::Done, None)?;
            self.repository.save(run)?;
        }

        run.transition_table(&table_plan.table, Status::StagingLoaded, None)?;
        self.repository.save(run)?;
        if table_plan.target.requires_mapping {
            run.transition_table(&table_plan.table, Status::MappingGenerated, None)?;
            self.repository.save(run)?;
        }
        run.transition_table(&table_plan.table, Status::TargetLoaded, None)?;
        self.repository.save(run)?;
        self.record_table_validation(table_plan)?;
        if let Err(error) = self.execute_table_validation(config, &mut executor, table_plan) {
            run.transition_table(&table_plan.table, Status::FailedFatal, Some(&error.to_string()))?;
            self.repository.save(run)?;
            return Err(error);
        }
        run.transition_table(&table_plan.table, Status::Validated, None)?;
        self.repository.save(run)?;
        run.transition_table(&table_plan.table, Status::Done, None)?;
        self.repository.save(run)?;
        Ok(())
    }

    fn execute_record_cdc_table(
        &self,
        run: &mut JobRun,
        table_plan: &TableApplyPlan,
    ) -> Result<usize, EngineError> {
        let chunk_key = cdc_chunk_key(&table_plan.table);
        self.record_cdc_table_setup(table_plan)?;
        run.transition_table(&table_plan.table, Status::Running, None)?;
        self.repository.save(run)?;
        run.transition_chunk(&table_plan.table, &chunk_key, Status::Running, None)?;
        self.repository.save(run)?;

        if let Some(insert_sql) = build_staging_insert_sql(table_plan)? {
            self.record_execution(TablePhase::Staging, &table_plan.table, Some(&chunk_key), "postgres", &insert_sql)?;
            run.transition_chunk(&table_plan.table, &chunk_key, Status::StagingLoaded, None)?;
            self.repository.save(run)?;
            if let Some(sql) = &table_plan.mapping_upsert_sql {
                self.record_execution(TablePhase::Mapping, &table_plan.table, Some(&chunk_key), "postgres", sql)?;
                run.transition_chunk(&table_plan.table, &chunk_key, Status::MappingGenerated, None)?;
                self.repository.save(run)?;
            }
            self.record_execution(
                TablePhase::TargetLoad,
                &table_plan.table,
                Some(&chunk_key),
                "postgres",
                &table_plan.upsert_sql,
            )?;
        } else {
            run.transition_chunk(&table_plan.table, &chunk_key, Status::StagingLoaded, None)?;
            self.repository.save(run)?;
        }

        for delete_sql in build_delete_sqls(table_plan)? {
            self.record_execution(
                TablePhase::TargetLoad,
                &table_plan.table,
                Some(&chunk_key),
                "postgres",
                &delete_sql,
            )?;
        }
        run.transition_chunk(&table_plan.table, &chunk_key, Status::TargetLoaded, None)?;
        self.repository.save(run)?;

        self.record_cdc_validation(table_plan, &chunk_key)?;
        run.transition_chunk(&table_plan.table, &chunk_key, Status::Validated, None)?;
        self.repository.save(run)?;
        run.transition_chunk(&table_plan.table, &chunk_key, Status::Done, None)?;
        self.repository.save(run)?;

        run.transition_table(&table_plan.table, Status::StagingLoaded, None)?;
        self.repository.save(run)?;
        if !table_plan.upsert_operations.is_empty() && table_plan.mapping_upsert_sql.is_some() {
            run.transition_table(&table_plan.table, Status::MappingGenerated, None)?;
            self.repository.save(run)?;
        }
        run.transition_table(&table_plan.table, Status::TargetLoaded, None)?;
        self.repository.save(run)?;
        run.transition_table(&table_plan.table, Status::Validated, None)?;
        self.repository.save(run)?;
        run.transition_table(&table_plan.table, Status::Done, None)?;
        self.repository.save(run)?;

        Ok(table_plan.operations.len())
    }

    fn execute_live_cdc_table(
        &self,
        run: &mut JobRun,
        client: &mut Client,
        table_plan: &TableApplyPlan,
    ) -> Result<usize, EngineError> {
        let chunk_key = cdc_chunk_key(&table_plan.table);
        self.record_cdc_table_setup(table_plan)?;
        ensure_cdc_relation_schema(client, &table_plan.table, &table_plan.staging_table)?;
        if let Some(mapping_table) = &table_plan.mapping_table {
            ensure_cdc_relation_schema(client, &table_plan.table, mapping_table)?;
        }
        client
            .batch_execute(&table_plan.ensure_staging_sql)
            .map_err(|source| EngineError::Postgres {
                table: table_plan.table.clone(),
                source,
            })?;
        if let Some(sql) = &table_plan.ensure_mapping_sql {
            client.batch_execute(sql).map_err(|source| EngineError::Postgres {
                table: table_plan.table.clone(),
                source,
            })?;
        }

        run.transition_table(&table_plan.table, Status::Running, None)?;
        self.repository.save(run)?;
        run.transition_chunk(&table_plan.table, &chunk_key, Status::Running, None)?;
        self.repository.save(run)?;

        client
            .batch_execute(&table_plan.truncate_staging_sql)
            .map_err(|source| EngineError::Postgres {
                table: table_plan.table.clone(),
                source,
            })?;

        if let Some(insert_sql) = build_staging_insert_sql(table_plan)? {
            self.record_execution(TablePhase::Staging, &table_plan.table, Some(&chunk_key), "postgres", &insert_sql)?;
            client.batch_execute(&insert_sql).map_err(|source| EngineError::Postgres {
                table: table_plan.table.clone(),
                source,
            })?;
            run.transition_chunk(&table_plan.table, &chunk_key, Status::StagingLoaded, None)?;
            self.repository.save(run)?;
            if let Some(sql) = &table_plan.mapping_upsert_sql {
                self.record_execution(TablePhase::Mapping, &table_plan.table, Some(&chunk_key), "postgres", sql)?;
                client.batch_execute(sql).map_err(|source| EngineError::Postgres {
                    table: table_plan.table.clone(),
                    source,
                })?;
                run.transition_chunk(&table_plan.table, &chunk_key, Status::MappingGenerated, None)?;
                self.repository.save(run)?;
            }
            self.record_execution(
                TablePhase::TargetLoad,
                &table_plan.table,
                Some(&chunk_key),
                "postgres",
                &table_plan.upsert_sql,
            )?;
            client.batch_execute(&table_plan.upsert_sql).map_err(|source| EngineError::Postgres {
                table: table_plan.table.clone(),
                source,
            })?;
            client
                .batch_execute(&table_plan.truncate_staging_sql)
                .map_err(|source| EngineError::Postgres {
                    table: table_plan.table.clone(),
                    source,
                })?;
        } else {
            run.transition_chunk(&table_plan.table, &chunk_key, Status::StagingLoaded, None)?;
            self.repository.save(run)?;
        }

        for delete_sql in build_delete_sqls(table_plan)? {
            self.record_execution(
                TablePhase::TargetLoad,
                &table_plan.table,
                Some(&chunk_key),
                "postgres",
                &delete_sql,
            )?;
            client.batch_execute(&delete_sql).map_err(|source| EngineError::Postgres {
                table: table_plan.table.clone(),
                source,
            })?;
        }

        run.transition_chunk(&table_plan.table, &chunk_key, Status::TargetLoaded, None)?;
        self.repository.save(run)?;
        self.record_cdc_validation(table_plan, &chunk_key)?;
        client
            .batch_execute(&format!("ANALYZE {}", table_plan.target_table))
            .map_err(|source| EngineError::Postgres {
                table: table_plan.table.clone(),
                source,
            })?;
        run.transition_chunk(&table_plan.table, &chunk_key, Status::Validated, None)?;
        self.repository.save(run)?;
        run.transition_chunk(&table_plan.table, &chunk_key, Status::Done, None)?;
        self.repository.save(run)?;

        run.transition_table(&table_plan.table, Status::StagingLoaded, None)?;
        self.repository.save(run)?;
        if !table_plan.upsert_operations.is_empty() && table_plan.mapping_upsert_sql.is_some() {
            run.transition_table(&table_plan.table, Status::MappingGenerated, None)?;
            self.repository.save(run)?;
        }
        run.transition_table(&table_plan.table, Status::TargetLoaded, None)?;
        self.repository.save(run)?;
        run.transition_table(&table_plan.table, Status::Validated, None)?;
        self.repository.save(run)?;
        run.transition_table(&table_plan.table, Status::Done, None)?;
        self.repository.save(run)?;

        Ok(table_plan.operations.len())
    }

    fn record_table_setup(&self, table_plan: &TableExecutionPlan) -> Result<(), EngineError> {
        for operation in &table_plan.target.operations {
            match operation {
                TargetOperation::EnsureStagingTable { sql, .. } => self.record_execution(
                    TablePhase::Prepare,
                    &table_plan.table,
                    None,
                    "postgres",
                    sql,
                )?,
                TargetOperation::EnsureMappingTable { sql, .. } => self.record_execution(
                    TablePhase::Prepare,
                    &table_plan.table,
                    None,
                    "postgres",
                    sql,
                )?,
                TargetOperation::CopyIntoStaging { .. }
                | TargetOperation::LoadTarget { .. }
                | TargetOperation::AnalyzeTarget { .. } => {}
            }
        }
        Ok(())
    }

    fn record_cdc_table_setup(&self, table_plan: &TableApplyPlan) -> Result<(), EngineError> {
        if let Some(sql) = cdc_schema_sql(&table_plan.staging_table)? {
            self.record_execution(TablePhase::Prepare, &table_plan.table, None, "postgres", &sql)?;
        }
        self.record_execution(TablePhase::Prepare, &table_plan.table, None, "postgres", &table_plan.ensure_staging_sql)?;
        if let Some(mapping_table) = &table_plan.mapping_table {
            if let Some(sql) = cdc_schema_sql(mapping_table)? {
                self.record_execution(TablePhase::Prepare, &table_plan.table, None, "postgres", &sql)?;
            }
        }
        if let Some(sql) = &table_plan.ensure_mapping_sql {
            self.record_execution(TablePhase::Prepare, &table_plan.table, None, "postgres", sql)?;
        }
        Ok(())
    }

    fn record_cdc_validation(&self, table_plan: &TableApplyPlan, chunk_key: &str) -> Result<(), EngineError> {
        self.record_execution(
            TablePhase::Validate,
            &table_plan.table,
            Some(chunk_key),
            "postgres",
            &format!("ANALYZE {}", table_plan.target_table),
        )
    }

    fn record_chunk_source_read(
        &self,
        table_plan: &TableExecutionPlan,
        chunk_key: &str,
        sql: &str,
    ) -> Result<(), EngineError> {
        self.record_execution(TablePhase::Staging, &table_plan.table, Some(chunk_key), "mysql", sql)
    }

    fn record_chunk_staging_load(
        &self,
        table_plan: &TableExecutionPlan,
        chunk_key: &str,
    ) -> Result<(), EngineError> {
        self.record_execution(
            TablePhase::Staging,
            &table_plan.table,
            Some(chunk_key),
            "postgres",
            &table_plan.target.copy_contract.sql,
        )
    }

    fn record_chunk_mapping(
        &self,
        table_plan: &TableExecutionPlan,
        chunk_key: &str,
    ) -> Result<(), EngineError> {
        if let Some(mapping_contract) = &table_plan.target.mapping_contract {
            self.record_execution(
                TablePhase::Mapping,
                &table_plan.table,
                Some(chunk_key),
                "postgres",
                &mapping_contract.upsert_sql,
            )?;
        }
        Ok(())
    }

    fn record_chunk_target_load(
        &self,
        table_plan: &TableExecutionPlan,
        chunk_key: &str,
    ) -> Result<(), EngineError> {
        self.record_execution(
            TablePhase::TargetLoad,
            &table_plan.table,
            Some(chunk_key),
            "postgres",
            &table_plan.target.load_contract.sql,
        )
    }

    fn record_chunk_validation(
        &self,
        table_plan: &TableExecutionPlan,
        chunk_key: &str,
    ) -> Result<(), EngineError> {
        self.record_execution(
            TablePhase::Validate,
            &table_plan.table,
            Some(chunk_key),
            "postgres",
            &format!("ANALYZE {}", table_plan.target.target_table),
        )
    }

    fn record_table_validation(&self, table_plan: &TableExecutionPlan) -> Result<(), EngineError> {
        for check in &table_plan.validation.checks {
            match check {
                ValidationCheck::Count(count) => {
                    self.record_execution(
                        TablePhase::Validate,
                        &table_plan.table,
                        None,
                        "mysql",
                        &count.source_sql,
                    )?;
                    self.record_execution(
                        TablePhase::Validate,
                        &table_plan.table,
                        None,
                        "postgres",
                        &count.target_sql,
                    )?;
                }
                ValidationCheck::MappingCompleteness(check) => {
                    self.record_execution(
                        TablePhase::Validate,
                        &table_plan.table,
                        None,
                        "mysql",
                        &check.source_sql,
                    )?;
                    self.record_execution(
                        TablePhase::Validate,
                        &table_plan.table,
                        None,
                        "postgres",
                        &check.target_sql,
                    )?;
                }
                ValidationCheck::RelationIntegrity(check) => {
                    self.record_execution(
                        TablePhase::Validate,
                        &table_plan.table,
                        None,
                        "postgres",
                        &check.target_sql,
                    )?;
                }
                ValidationCheck::OrphanCheck(check) => {
                    self.record_execution(
                        TablePhase::Validate,
                        &table_plan.table,
                        None,
                        "postgres",
                        &check.target_sql,
                    )?;
                }
                ValidationCheck::Aggregate(check) => {
                    self.record_execution(
                        TablePhase::Validate,
                        &table_plan.table,
                        None,
                        "mysql",
                        &check.source_sql,
                    )?;
                    self.record_execution(
                        TablePhase::Validate,
                        &table_plan.table,
                        None,
                        "postgres",
                        &check.target_sql,
                    )?;
                }
            }
        }
        Ok(())
    }

    fn execute_table_validation(
        &self,
        config: &MigrationConfig,
        executor: &mut LiveTableExecutor,
        table_plan: &TableExecutionPlan,
    ) -> Result<(), EngineError> {
        for check in &table_plan.validation.checks {
            match check {
                ValidationCheck::Count(count) => {
                    let source_rows = executor.query_mysql_count(&table_plan.table, &count.source_sql)?;
                    let target_rows = executor.query_postgres_count(&table_plan.table, &count.target_sql)?;
                    let detail = format!("source_rows={source_rows} target_rows={target_rows}");
                    let passed = source_rows == target_rows;
                    let report_name = check.report_name();

                    executor.replace_validation_report(
                        &table_plan.table,
                        &table_plan.validation.report_table,
                        project_name(config),
                        &table_plan.table,
                        report_name,
                        if passed { "pass" } else { "fail" },
                        &detail,
                    )?;

                    if !passed {
                        return Err(EngineError::ValidationFailed {
                            table: table_plan.table.clone(),
                            check: report_name.to_string(),
                            detail,
                        });
                    }
                }
                ValidationCheck::MappingCompleteness(check) => {
                    let source_rows = executor.query_mysql_count(&table_plan.table, &check.source_sql)?;
                    let target_rows = executor.query_postgres_count(&table_plan.table, &check.target_sql)?;
                    let detail = format!("source_rows={source_rows} target_rows={target_rows}");
                    let passed = source_rows == target_rows;

                    executor.replace_validation_report(
                        &table_plan.table,
                        &table_plan.validation.report_table,
                        project_name(config),
                        &table_plan.table,
                        &check.report_name,
                        if passed { "pass" } else { "fail" },
                        &detail,
                    )?;

                    if !passed {
                        return Err(EngineError::ValidationFailed {
                            table: table_plan.table.clone(),
                            check: check.report_name.clone(),
                            detail,
                        });
                    }
                }
                ValidationCheck::RelationIntegrity(check) => {
                    let unexpected_rows = executor.query_postgres_count(&table_plan.table, &check.target_sql)?;
                    let detail = format!("unexpected_rows={unexpected_rows}");
                    let passed = unexpected_rows == 0;

                    executor.replace_validation_report(
                        &table_plan.table,
                        &table_plan.validation.report_table,
                        project_name(config),
                        &table_plan.table,
                        &check.report_name,
                        if passed { "pass" } else { "fail" },
                        &detail,
                    )?;

                    if !passed {
                        return Err(EngineError::ValidationFailed {
                            table: table_plan.table.clone(),
                            check: check.report_name.clone(),
                            detail,
                        });
                    }
                }
                ValidationCheck::OrphanCheck(check) => {
                    let unexpected_rows = executor.query_postgres_count(&table_plan.table, &check.target_sql)?;
                    let detail = format!("unexpected_rows={unexpected_rows}");
                    let passed = unexpected_rows == 0;

                    executor.replace_validation_report(
                        &table_plan.table,
                        &table_plan.validation.report_table,
                        project_name(config),
                        &table_plan.table,
                        &check.report_name,
                        if passed { "pass" } else { "fail" },
                        &detail,
                    )?;

                    if !passed {
                        return Err(EngineError::ValidationFailed {
                            table: table_plan.table.clone(),
                            check: check.report_name.clone(),
                            detail,
                        });
                    }
                }
                ValidationCheck::Aggregate(check) => {
                    let source_value = executor.query_mysql_text(&table_plan.table, &check.source_sql)?;
                    let target_value = executor.query_postgres_text(&table_plan.table, &check.target_sql)?;
                    let normalized_source = normalize_validation_scalar(&source_value);
                    let normalized_target = normalize_validation_scalar(&target_value);
                    let detail = format!(
                        "source_value={} target_value={}",
                        normalized_source, normalized_target
                    );
                    let passed = normalized_source == normalized_target;

                    executor.replace_validation_report(
                        &table_plan.table,
                        &table_plan.validation.report_table,
                        project_name(config),
                        &table_plan.table,
                        &check.report_name,
                        if passed { "pass" } else { "fail" },
                        &detail,
                    )?;

                    if !passed {
                        return Err(EngineError::ValidationFailed {
                            table: table_plan.table.clone(),
                            check: check.report_name.clone(),
                            detail,
                        });
                    }
                }
            }
        }

        Ok(())
    }

    fn record_execution(
        &self,
        phase: TablePhase,
        table: &str,
        chunk_key: Option<&str>,
        system: &str,
        sql: &str,
    ) -> Result<(), EngineError> {
        let path = self.execution_log_path();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|source| EngineError::ExecutionLog {
                path: parent.to_path_buf(),
                source,
            })?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|source| EngineError::ExecutionLog {
                path: path.clone(),
                source,
            })?;
        writeln!(
            file,
            "mode={} phase={} table={} chunk={} system={} sql={}",
            self.execution_mode.label(),
            phase.label(),
            table,
            chunk_key.unwrap_or("-"),
            system,
            sanitize_sql(sql),
        )
        .map_err(|source| EngineError::ExecutionLog { path, source })?;
        Ok(())
    }

    fn execute_bootstrap(&self, config: &MigrationConfig) -> Result<(), EngineError> {
        let bootstrap = build_bootstrap_plan(config);
        let connection = resolve_postgres_connection(config)?;
        let mut client = Client::connect(&connection.dsn, NoTls).map_err(|source| EngineError::Postgres {
            table: "bootstrap".to_string(),
            source,
        })?;

        for operation in &bootstrap.operations {
            let sql = bootstrap_operation_sql(&bootstrap, operation)?;
            self.record_execution(TablePhase::Prepare, "bootstrap", None, "postgres", &sql)?;
            client.batch_execute(&sql).map_err(|source| EngineError::Postgres {
                table: "bootstrap".to_string(),
                source,
            })?;
        }

        Ok(())
    }

    fn load_or_prepare_run(
        &self,
        config: &MigrationConfig,
        table_plans: &BTreeMap<String, TableExecutionPlan>,
    ) -> Result<JobRun, EngineError> {
        let project = config
            .project
            .as_ref()
            .map(|project| project.name.as_str())
            .unwrap_or("unknown");
        let seeds = table_plans.values().map(|table| TableJobSeed {
            table: table.table.clone(),
            node: table.node.clone(),
            resource_class: table.resource_class.clone(),
            dependencies: table.dependencies.clone(),
            chunk_keys: table.source_chunks.iter().map(|chunk| chunk.key.0.clone()).collect(),
        });
        let mut run = self.repository.load_or_initialize(project, seeds)?;
        reconcile_run(&mut run, table_plans);
        self.repository.save(&run)?;
        Ok(run)
    }
}

/// Compute the default local checkpoint path for a config file.
#[must_use]
pub fn repository_path(_config_path: &Path, project_name: &str) -> PathBuf {
    let root = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    _config_path.hash(&mut hasher);
    let fingerprint = hasher.finish();
    root.join("target/migrator/jobs")
        .join(format!("{}-{fingerprint:016x}.yaml", sanitize_project_name(project_name)))
}

fn build_table_execution_plans(
    config: &MigrationConfig,
    plan: &ExecutionPlan,
    execution_mode: ExecutionMode,
) -> Result<BTreeMap<String, TableExecutionPlan>, EngineError> {
    let source_plans = match execution_mode {
        ExecutionMode::Record => build_source_plans(config)?
            .into_iter()
            .map(|(table_name, table)| {
                let chunks = table
                    .chunks
                    .iter()
                    .map(|chunk| RuntimeSourceChunk {
                        key: chunk.key.clone(),
                        mysql_source: chunk.mysql_source.clone(),
                        source_table: chunk.source_table.clone(),
                        strategy: chunk.strategy,
                        boundary_label: chunk.boundary_label.clone(),
                        source_filter: chunk.source_filter.clone(),
                        read_contract: chunk.read_contract.clone(),
                        parameters: BTreeMap::new(),
                    })
                    .collect::<Vec<_>>();
                (table_name, (table, None, chunks))
            })
            .collect::<BTreeMap<_, _>>(),
        ExecutionMode::Live => discover_runtime_source_plans(config)?
            .into_iter()
            .map(|(table_name, source)| {
                (
                    table_name,
                    (source.table, Some(source.connection), source.chunks),
                )
            })
            .collect::<BTreeMap<_, _>>(),
    };
    let node_labels = build_table_node_lookup(plan);

    config
        .tables
        .iter()
        .map(|(table_name, table)| {
            let node = node_labels
                .get(table_name)
                .cloned()
                .unwrap_or_else(|| table_name.clone());
            let (source, source_connection, source_chunks) = source_plans
                .get(table_name)
                .cloned()
                .expect("source plan must exist for every table");
            let target = build_table_plan(config, table_name)?;
            let validation = build_table_validation_plan(config, table_name)?;
            Ok((
                table_name.clone(),
                TableExecutionPlan {
                    table: table_name.clone(),
                    node: node.clone(),
                    resource_class: table.resource_class.clone(),
                    dependencies: table
                        .depends_on
                        .iter()
                        .filter(|dependency| node_labels.get(*dependency) != Some(&node))
                        .cloned()
                        .collect(),
                    source,
                    source_connection,
                    source_chunks,
                    target,
                    validation,
                },
            ))
        })
        .collect()
}

fn build_table_node_lookup(plan: &ExecutionPlan) -> BTreeMap<String, String> {
    let mut nodes = BTreeMap::new();
    for stage in &plan.stages {
        for node in stage {
            for member in &node.members {
                nodes.insert(member.clone(), node.label.clone());
            }
        }
    }
    nodes
}

fn build_cdc_job_seeds(
    config: &MigrationConfig,
    plan: &ExecutionPlan,
    apply_plan: &migrator_cdc::ApplyPlan,
) -> Vec<TableJobSeed> {
    let replayed_tables = apply_plan
        .table_plans
        .iter()
        .map(|table_plan| table_plan.table.clone())
        .collect::<BTreeSet<_>>();
    let node_labels = build_table_node_lookup(plan);

    apply_plan
        .table_plans
        .iter()
        .map(|table_plan| {
            let table = config
                .tables
                .get(&table_plan.table)
                .expect("cdc apply table must exist in config");
            let node = node_labels
                .get(&table_plan.table)
                .cloned()
                .unwrap_or_else(|| table_plan.table.clone());
            TableJobSeed {
                table: table_plan.table.clone(),
                node: node.clone(),
                resource_class: table.resource_class.clone(),
                dependencies: table
                    .depends_on
                    .iter()
                    .filter(|dependency| replayed_tables.contains(*dependency) && node_labels.get(*dependency) != Some(&node))
                    .cloned()
                    .collect(),
                chunk_keys: vec![cdc_chunk_key(&table_plan.table)],
            }
        })
        .collect()
}

fn reconcile_run(run: &mut JobRun, table_plans: &BTreeMap<String, TableExecutionPlan>) {
    for (table_name, table_plan) in table_plans {
        run.tables.entry(table_name.clone()).or_insert_with(|| {
            TableJob::from_seed(TableJobSeed {
                table: table_name.clone(),
                node: table_plan.node.clone(),
                resource_class: table_plan.resource_class.clone(),
                dependencies: table_plan.dependencies.clone(),
                chunk_keys: table_plan.source_chunks.iter().map(|chunk| chunk.key.0.clone()).collect(),
            })
        });
    }

    for (table_name, table_plan) in table_plans {
        if let Some(job) = run.tables.get_mut(table_name) {
            job.node = table_plan.node.clone();
            job.resource_class = table_plan.resource_class.clone();
            job.dependencies = table_plan.dependencies.clone();
            for chunk in &table_plan.source_chunks {
                job.chunks
                    .entry(chunk.key.0.clone())
                    .or_insert_with(|| migrator_jobs::ChunkJob::new(chunk.key.0.clone()));
            }
        }
    }

    run.refresh_waiting_tables();
}

fn reconcile_cdc_run(run: &mut JobRun, seeds: &[TableJobSeed]) {
    for seed in seeds {
        run.tables
            .entry(seed.table.clone())
            .or_insert_with(|| TableJob::from_seed(seed.clone()));
    }

    for seed in seeds {
        if let Some(job) = run.tables.get_mut(&seed.table) {
            job.node = seed.node.clone();
            job.resource_class = seed.resource_class.clone();
            job.dependencies = seed.dependencies.clone();
            for chunk_key in &seed.chunk_keys {
                job.chunks
                    .entry(chunk_key.clone())
                    .or_insert_with(|| migrator_jobs::ChunkJob::new(chunk_key.clone()));
            }
        }
    }

    run.refresh_waiting_tables();
}

fn prepare_cdc_run(run: &mut JobRun, seeds: &[TableJobSeed]) {
    if seeds.iter().all(|seed| {
        run.tables
            .get(&seed.table)
            .is_some_and(|job| matches!(job.status, Status::Done | Status::Skipped))
    }) {
        for seed in seeds {
            run.tables.insert(seed.table.clone(), TableJob::from_seed(seed.clone()));
        }
        run.refresh_waiting_tables();
        return;
    }

    for seed in seeds {
        if let Some(job) = run.tables.get(&seed.table) {
            let should_reset = matches!(job.status, Status::Running | Status::StagingLoaded | Status::MappingGenerated | Status::TargetLoaded | Status::Validated | Status::FailedRetryable | Status::FailedFatal);
            if should_reset {
                run.tables.insert(seed.table.clone(), TableJob::from_seed(seed.clone()));
            }
        }
    }

    run.refresh_waiting_tables();
}

fn cdc_chunk_key(table_name: &str) -> String {
    format!("{table_name}:cdc:apply")
}

fn mark_cdc_failure(run: &mut JobRun, table: &str, chunk_key: &str, error: &str) -> Result<(), EngineError> {
    run.transition_chunk(table, chunk_key, Status::FailedRetryable, Some(error))?;
    run.transition_table(table, Status::FailedRetryable, Some(error))?;
    Ok(())
}

fn cdc_schema_sql(relation: &str) -> Result<Option<String>, EngineError> {
    let Some((schema, _)) = relation.split_once('.') else {
        return Ok(None);
    };
    Ok(Some(format!(
        "CREATE SCHEMA IF NOT EXISTS {}",
        quote_postgres_identifier(schema)?
    )))
}

fn ensure_cdc_relation_schema(client: &mut Client, table: &str, relation: &str) -> Result<(), EngineError> {
    if let Some(sql) = cdc_schema_sql(relation)? {
        client.batch_execute(&sql).map_err(|source| EngineError::Postgres {
            table: table.to_string(),
            source,
        })?;
    }
    Ok(())
}

fn project_name(config: &MigrationConfig) -> &str {
    config
        .project
        .as_ref()
        .map(|project| project.name.as_str())
        .unwrap_or("unknown")
}

fn sanitize_project_name(project_name: &str) -> String {
    let mut sanitized = String::with_capacity(project_name.len());
    for ch in project_name.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_') {
            sanitized.push(ch);
        } else {
            sanitized.push('_');
        }
    }
    sanitized.trim_matches('_').to_string().if_empty_then("migration_run")
}

fn sanitize_sql(sql: &str) -> String {
    sql.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn render_mysql_sql(
    sql: &str,
    parameters: &BTreeMap<String, migrator_mysql_source::ChunkParameterValue>,
) -> String {
    let mut rendered = sql.to_string();
    for (name, value) in parameters {
        rendered = rendered.replace(&format!(":{name}"), &mysql_literal(value));
    }
    rendered
}

fn mysql_literal(value: &migrator_mysql_source::ChunkParameterValue) -> String {
    match value {
        migrator_mysql_source::ChunkParameterValue::Unsigned(value) => value.to_string(),
        migrator_mysql_source::ChunkParameterValue::Text(value) => {
            format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
        }
    }
}

fn normalize_validation_scalar(value: &str) -> String {
    let trimmed = value.trim();
    if let Some((whole, fraction)) = trimmed.split_once('.') {
        let fraction = fraction.trim_end_matches('0');
        if fraction.is_empty() {
            whole.to_string()
        } else {
            format!("{whole}.{fraction}")
        }
    } else {
        trimmed.to_string()
    }
}

fn bootstrap_operation_sql(
    bootstrap: &BootstrapPlan,
    operation: &BootstrapOperation,
) -> Result<String, EngineError> {
    match operation {
        BootstrapOperation::EnsureInternalSchema { schema }
        | BootstrapOperation::EnsureStagingSchema { schema } => {
            Ok(format!("CREATE SCHEMA IF NOT EXISTS {}", quote_postgres_identifier(schema)?))
        }
        BootstrapOperation::EnsureMappingRegistry => Ok(format!(
            "CREATE TABLE IF NOT EXISTS {} (logical_table TEXT PRIMARY KEY, mapping_table TEXT NOT NULL, old_key_column TEXT NOT NULL, new_key_column TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', row_count BIGINT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), validated_at TIMESTAMPTZ)",
            quote_postgres_identifier(&format!("{}.mapping_registry", bootstrap.mapping_schema))?
        )),
        BootstrapOperation::EnsureCheckpointTables => Ok(format!(
            "CREATE TABLE IF NOT EXISTS {} (project TEXT NOT NULL, table_name TEXT NOT NULL, chunk_key TEXT NOT NULL, status TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (project, table_name, chunk_key))",
            quote_postgres_identifier(&bootstrap.checkpoint_table)?
        )),
        BootstrapOperation::EnsureValidationReport => Ok(format!(
            "CREATE TABLE IF NOT EXISTS {} (project TEXT NOT NULL, table_name TEXT NOT NULL, check_name TEXT NOT NULL, status TEXT NOT NULL, detail TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            quote_postgres_identifier(&bootstrap.validation_report_table)?
        )),
        BootstrapOperation::EnsureRunLog => Ok(format!(
            "CREATE TABLE IF NOT EXISTS {} (run_id TEXT PRIMARY KEY, command TEXT NOT NULL, project TEXT, started_at TIMESTAMPTZ NOT NULL DEFAULT now(), finished_at TIMESTAMPTZ, status TEXT NOT NULL DEFAULT 'running', detail TEXT)",
            quote_postgres_identifier(&format!("{}.run_log", bootstrap.mapping_schema))?
        )),
    }
}

struct LiveTableExecutor {
    source_pool: Pool,
    target_client: Client,
}

impl LiveTableExecutor {
    fn connect(config: &MigrationConfig, table_plan: &TableExecutionPlan) -> Result<Self, EngineError> {
        let source_connection = table_plan.source_connection.as_ref().ok_or_else(|| {
            EngineError::MissingLiveSourceConnection {
                table: table_plan.table.clone(),
            }
        })?;
        let source_opts = Opts::from_url(&source_connection.dsn).map_err(|source| EngineError::MySqlUrl {
            table: table_plan.table.clone(),
            source,
        })?;
        let source_pool = Pool::new(source_opts).map_err(|source| EngineError::MySql {
            table: table_plan.table.clone(),
            source,
        })?;
        let target_connection = resolve_postgres_connection(config)?;
        let target_client = Client::connect(&target_connection.dsn, NoTls).map_err(|source| EngineError::Postgres {
            table: table_plan.table.clone(),
            source,
        })?;

        Ok(Self {
            source_pool,
            target_client,
        })
    }

    fn ensure_table_setup(&mut self, table_plan: &TableExecutionPlan) -> Result<(), EngineError> {
        for operation in &table_plan.target.operations {
            match operation {
                TargetOperation::EnsureStagingTable { sql, .. }
                | TargetOperation::EnsureMappingTable { sql, .. } => {
                    self.execute_postgres_sql(&table_plan.table, sql)?;
                }
                TargetOperation::CopyIntoStaging { .. }
                | TargetOperation::LoadTarget { .. }
                | TargetOperation::AnalyzeTarget { .. } => {}
            }
        }

        Ok(())
    }

    fn truncate_staging(&mut self, table_plan: &TableExecutionPlan) -> Result<(), EngineError> {
        self.execute_postgres_sql(
            &table_plan.table,
            &format!("TRUNCATE TABLE {}", table_plan.target.staging_table),
        )
    }

    fn copy_chunk_into_staging(
        &mut self,
        table_plan: &TableExecutionPlan,
        chunk: &RuntimeSourceChunk,
        rendered_source_sql: &str,
    ) -> Result<(), EngineError> {
        let column_indexes = projection_indexes(
            &table_plan.table,
            &chunk.read_contract.projection,
            &table_plan.target.copy_contract.columns,
        )?;
        let mut source_conn = self.source_pool.get_conn().map_err(|source| EngineError::MySql {
            table: table_plan.table.clone(),
            source,
        })?;
        let result = source_conn
            .query_iter(rendered_source_sql)
            .map_err(|source| EngineError::MySql {
                table: table_plan.table.clone(),
                source,
            })?;
        let mut writer = self
            .target_client
            .copy_in(&table_plan.target.copy_contract.sql)
            .map_err(|source| EngineError::Postgres {
                table: table_plan.table.clone(),
                source,
            })?;

        for row in result {
            let row = row.map_err(|source| EngineError::MySql {
                table: table_plan.table.clone(),
                source,
            })?;
            let values = row.unwrap();
            write_copy_row(&mut writer, &table_plan.table, &values, &column_indexes)?;
        }

        writer.finish().map_err(|source| EngineError::Postgres {
            table: table_plan.table.clone(),
            source,
        })?;
        Ok(())
    }

    fn execute_postgres_sql(&mut self, table: &str, sql: &str) -> Result<(), EngineError> {
        self.target_client.batch_execute(sql).map_err(|source| EngineError::Postgres {
            table: table.to_string(),
            source,
        })
    }

    fn query_mysql_count(&mut self, table: &str, sql: &str) -> Result<u64, EngineError> {
        let mut source_conn = self.source_pool.get_conn().map_err(|source| EngineError::MySql {
            table: table.to_string(),
            source,
        })?;
        let value = source_conn
            .query_first::<u64, _>(sql)
            .map_err(|source| EngineError::MySql {
                table: table.to_string(),
                source,
            })?
            .ok_or_else(|| EngineError::MissingValidationResult {
                table: table.to_string(),
                system: "mysql",
            })?;
        Ok(value)
    }

    fn query_mysql_text(&mut self, table: &str, sql: &str) -> Result<String, EngineError> {
        let mut source_conn = self.source_pool.get_conn().map_err(|source| EngineError::MySql {
            table: table.to_string(),
            source,
        })?;
        source_conn
            .query_first::<String, _>(sql)
            .map_err(|source| EngineError::MySql {
                table: table.to_string(),
                source,
            })?
            .ok_or_else(|| EngineError::MissingValidationResult {
                table: table.to_string(),
                system: "mysql",
            })
    }

    fn query_postgres_count(&mut self, table: &str, sql: &str) -> Result<u64, EngineError> {
        let value = self
            .target_client
            .query_one(sql, &[])
            .map_err(|source| EngineError::Postgres {
                table: table.to_string(),
                source,
            })?
            .get::<_, i64>(0);
        u64::try_from(value).map_err(|_| EngineError::InvalidValidationCount {
            table: table.to_string(),
            system: "postgres",
            value,
        })
    }

    fn query_postgres_text(&mut self, table: &str, sql: &str) -> Result<String, EngineError> {
        self.target_client
            .query_one(sql, &[])
            .map_err(|source| EngineError::Postgres {
                table: table.to_string(),
                source,
            })
            .map(|row| row.get::<_, String>(0))
    }

    fn replace_validation_report(
        &mut self,
        table: &str,
        report_table: &str,
        project: &str,
        table_name: &str,
        check_name: &str,
        status: &str,
        detail: &str,
    ) -> Result<(), EngineError> {
        let report_table = quote_postgres_identifier(report_table)?;
        let delete_sql = format!(
            "DELETE FROM {report_table} WHERE project = $1 AND table_name = $2 AND check_name = $3"
        );
        self.target_client
            .execute(&delete_sql, &[&project, &table_name, &check_name])
            .map_err(|source| EngineError::Postgres {
                table: table.to_string(),
                source,
            })?;

        let insert_sql = format!(
            "INSERT INTO {report_table} (project, table_name, check_name, status, detail) VALUES ($1, $2, $3, $4, $5)"
        );
        self.target_client
            .execute(
                &insert_sql,
                &[&project, &table_name, &check_name, &status, &detail],
            )
            .map_err(|source| EngineError::Postgres {
                table: table.to_string(),
                source,
            })?;

        Ok(())
    }
}

fn projection_indexes(
    table: &str,
    projection: &[String],
    copy_columns: &[String],
) -> Result<Vec<usize>, EngineError> {
    copy_columns
        .iter()
        .map(|column| {
            projection
                .iter()
                .position(|projection_column| projection_column == column)
                .ok_or_else(|| EngineError::MissingProjectionColumn {
                    table: table.to_string(),
                    column: column.clone(),
                })
        })
        .collect()
}

fn write_copy_row(
    writer: &mut impl Write,
    table: &str,
    values: &[MySqlValue],
    column_indexes: &[usize],
) -> Result<(), EngineError> {
    for (offset, value_index) in column_indexes.iter().enumerate() {
        if offset > 0 {
            writer.write_all(b"\t").map_err(|source| EngineError::CopyStream {
                table: table.to_string(),
                source,
            })?;
        }
        let value = values.get(*value_index).ok_or_else(|| EngineError::MissingProjectionValue {
            table: table.to_string(),
            index: *value_index,
        })?;
        writer
            .write_all(encode_copy_value(value).as_bytes())
            .map_err(|source| EngineError::CopyStream {
                table: table.to_string(),
                source,
            })?;
    }
    writer.write_all(b"\n").map_err(|source| EngineError::CopyStream {
        table: table.to_string(),
        source,
    })?;
    Ok(())
}

fn encode_copy_value(value: &MySqlValue) -> String {
    match value {
        MySqlValue::NULL => "\\N".to_string(),
        MySqlValue::Bytes(bytes) => escape_copy_text(&String::from_utf8_lossy(bytes)),
        MySqlValue::Int(value) => value.to_string(),
        MySqlValue::UInt(value) => value.to_string(),
        MySqlValue::Float(value) => value.to_string(),
        MySqlValue::Double(value) => value.to_string(),
        MySqlValue::Date(year, month, day, hour, minute, second, micros) => {
            if *hour == 0 && *minute == 0 && *second == 0 && *micros == 0 {
                format!("{year:04}-{month:02}-{day:02}")
            } else if *micros == 0 {
                format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}")
            } else {
                format!(
                    "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{micros:06}"
                )
            }
        }
        MySqlValue::Time(is_negative, days, hours, minutes, seconds, micros) => {
            let sign = if *is_negative { "-" } else { "" };
            let total_hours = days.saturating_mul(24).saturating_add(u32::from(*hours));
            if *micros == 0 {
                format!("{sign}{total_hours:02}:{minutes:02}:{seconds:02}")
            } else {
                format!("{sign}{total_hours:02}:{minutes:02}:{seconds:02}.{micros:06}")
            }
        }
    }
}

fn escape_copy_text(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('\t', "\\t")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

trait StringExt {
    fn if_empty_then(self, fallback: &str) -> String;
}

impl StringExt for String {
    fn if_empty_then(self, fallback: &str) -> String {
        if self.is_empty() {
            fallback.to_string()
        } else {
            self
        }
    }
}

/// Errors returned by engine orchestration.
#[derive(Debug, Error)]
pub enum EngineError {
    #[error("planner contains cycles; run is blocked")]
    PlanNotRunnable,
    #[error("unknown table `{table}`")]
    UnknownTable { table: String },
    #[error("live execution for table `{table}` requires a source connection")]
    MissingLiveSourceConnection { table: String },
    #[error("invalid MySQL DSN for table `{table}`: {source}")]
    MySqlUrl {
        table: String,
        #[source]
        source: mysql::UrlError,
    },
    #[error("MySQL execution failed for table `{table}`: {source}")]
    MySql {
        table: String,
        #[source]
        source: mysql::Error,
    },
    #[error("PostgreSQL execution failed for table `{table}`: {source}")]
    Postgres {
        table: String,
        #[source]
        source: postgres::Error,
    },
    #[error("failed to stream staging rows for table `{table}`: {source}")]
    CopyStream {
        table: String,
        #[source]
        source: std::io::Error,
    },
    #[error("table `{table}` read projection is missing staging column `{column}`")]
    MissingProjectionColumn { table: String, column: String },
    #[error("table `{table}` returned no value for projection index {index}")]
    MissingProjectionValue { table: String, index: usize },
    #[error("failed to write execution log {path}: {source}")]
    ExecutionLog {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("validation for table `{table}` check `{check}` failed: {detail}")]
    ValidationFailed {
        table: String,
        check: String,
        detail: String,
    },
    #[error("validation query for table `{table}` returned no row on {system}")]
    MissingValidationResult {
        table: String,
        system: &'static str,
    },
    #[error("validation query for table `{table}` returned invalid count {value} on {system}")]
    InvalidValidationCount {
        table: String,
        system: &'static str,
        value: i64,
    },
    #[error(transparent)]
    Jobs(#[from] JobsError),
    #[error(transparent)]
    Cdc(#[from] migrator_cdc::CdcError),
    #[error(transparent)]
    Source(#[from] SourcePlanError),
    #[error(transparent)]
    Target(#[from] TargetPlanError),
    #[error(transparent)]
    Validator(#[from] ValidatorError),
    #[error(transparent)]
    Sql(#[from] SqlBuilderError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use migrator_cdc::{build_apply_plan, EventEnvelope, EventKind};
    use migrator_config::load_config_str;
    use migrator_jobs::{JobsRepository, Status};
    use migrator_planner::build_plan;
    use serde_json::json;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn prepare_creates_checkpoint_with_ready_and_waiting_tables() -> Result<(), Box<dyn std::error::Error>> {
        let root = unique_temp_dir("migrator-engine-prepare")?;
        let config = load_config_str(&fixture_config())?;
        let plan = build_plan(&config);
        let engine = MigrationEngine::new(root.join("jobs.yaml"));

        let report = engine.prepare(&config, &plan)?;

        assert!(report.repository_path.exists());
        assert_eq!(report.snapshot.ready_tables, vec!["users".to_string()]);
        assert!(report.snapshot.resumable_tables.contains(&"transactions".to_string()));

        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn run_executes_ready_tables_in_dependency_order() -> Result<(), Box<dyn std::error::Error>> {
        let root = unique_temp_dir("migrator-engine-run")?;
        let config = load_config_str(&fixture_config())?;
        let plan = build_plan(&config);
        let engine = MigrationEngine::new(root.join("jobs.yaml"));

        let report = engine.run(&config, &plan)?;
        let execution_log = std::fs::read_to_string(&report.execution_log_path)?;

        assert_eq!(report.executed_tables, vec!["users".to_string(), "transactions".to_string()]);
        assert_eq!(report.snapshot.done_tables, 2);
        assert_eq!(report.executed_chunks, 2);
        assert_eq!(report.execution_mode, ExecutionMode::Record);
        assert!(execution_log.contains("phase=prepare table=users"));
        assert!(execution_log.contains("system=mysql sql=SELECT src.`id_user`"));
        assert!(execution_log.contains("system=postgres sql=COPY \"staging\".\"users\""));
        assert!(execution_log.contains("phase=validate table=users chunk=- system=mysql sql=SELECT COUNT(*) FROM `users` AS src"));
        assert!(execution_log.contains("phase=validate table=users chunk=- system=postgres sql=SELECT COUNT(*) FROM \"public\".\"users\""));
        assert!(execution_log.contains("system=postgres sql=ANALYZE public.users"));

        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn resume_requeues_retryable_tables() -> Result<(), Box<dyn std::error::Error>> {
        let root = unique_temp_dir("migrator-engine-resume")?;
        let config = load_config_str(&fixture_config())?;
        let plan = build_plan(&config);
        let repository_path = root.join("jobs.yaml");
        let engine = MigrationEngine::new(&repository_path);

        let _ = engine.prepare(&config, &plan)?;
        let repository = FileJobsRepository::new(&repository_path);
        let mut run = repository.load()?;
        run.transition_table("users", Status::Running, None)?;
        run.transition_table("users", Status::FailedRetryable, Some("network"))?;
        repository.save(&run)?;

        let report = engine.resume(&config, &plan)?;

        assert!(report.executed_tables.contains(&"users".to_string()));
        assert_eq!(report.snapshot.done_tables, 2);

        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn cdc_apply_records_checkpointed_replay_tables() -> Result<(), Box<dyn std::error::Error>> {
        let root = unique_temp_dir("migrator-engine-cdc")?;
        let config = load_config_str(&fixture_cdc_config())?;
        let plan = build_plan(&config);
        let engine = MigrationEngine::new(root.join("jobs.yaml"));
        let events = fixture_cdc_events();

        let report = engine.cdc_apply(&config, &plan, &events)?;
        let execution_log = std::fs::read_to_string(&report.execution_log_path)?;

        assert_eq!(report.executed_tables, vec!["users_apply".to_string(), "transactions_apply".to_string()]);
        assert_eq!(report.applied_tables, 2);
        assert_eq!(report.applied_operations, 2);
        assert_eq!(report.snapshot.done_tables, 2);
        assert!(execution_log.contains("phase=prepare table=users_apply"));
        assert!(execution_log.contains("phase=target_load table=transactions_apply"));
        assert!(execution_log.contains("JOIN \"migration\".\"map_users\""));

        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn cdc_apply_requeues_retryable_tables_without_replaying_completed_dependencies(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let root = unique_temp_dir("migrator-engine-cdc-resume")?;
        let config = load_config_str(&fixture_cdc_config())?;
        let plan = build_plan(&config);
        let repository_path = root.join("jobs.yaml");
        let engine = MigrationEngine::new(&repository_path);
        let events = fixture_cdc_events();
        let apply_plan = build_apply_plan(&config, &events)?;
        let seeds = build_cdc_job_seeds(&config, &plan, &apply_plan);
        let repository = FileJobsRepository::new(&repository_path);
        let mut run = repository.load_or_initialize(project_name(&config), seeds.clone())?;

        reconcile_cdc_run(&mut run, &seeds);
        prepare_cdc_run(&mut run, &seeds);
        mark_cdc_table_done(&mut run, "users_apply")?;
        run.refresh_waiting_tables();
        mark_cdc_table_failed_retryable(&mut run, "transactions_apply", "network")?;
        repository.save(&run)?;

        let report = engine.cdc_apply(&config, &plan, &events)?;

        assert_eq!(report.executed_tables, vec!["transactions_apply".to_string()]);
        assert_eq!(report.snapshot.done_tables, 2);

        std::fs::remove_dir_all(root)?;
        Ok(())
    }

        #[test]
        fn grouped_tables_ignore_internal_dependencies_for_readiness() -> Result<(), Box<dyn std::error::Error>> {
                let root = unique_temp_dir("migrator-engine-group")?;
                let config = load_config_str(
                        r#"
project: { name: demo }
runtime: { max_parallel_tables: 2 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
resource_classes:
    small: { max_parallel_tables: 2, max_parallel_chunks: 1 }
tables:
    employee:
        source_table: employee
        target_table: employee
        mysql_source: default
        mode: parent_with_mapping
        resource_class: small
        depends_on: [employee_profile]
        primary_key: { source: id_employee, target: id }
        mapping: { table: migration.map_employee, old_column: old_id_employee, new_column: new_employee_id }
        columns: [{ source: id_employee, target: id, kind: primary_key_mapping }]
    employee_profile:
        source_table: employee_profile
        target_table: employee_profile
        mysql_source: default
        mode: detail_with_mapping
        resource_class: small
        depends_on: [employee]
        primary_key: { source: id_profile, target: id }
        mapping: { table: migration.map_employee_profile, old_column: old_id_profile, new_column: new_profile_id }
        columns: [{ source: id_profile, target: id, kind: primary_key_mapping }]
migration_groups:
    employee_group:
        strategy: load_all_mapping_first
        tables: [employee, employee_profile]
"#,
                )?;
                let plan = migrator_planner::build_plan(&config);
                let engine = MigrationEngine::new(root.join("jobs.yaml"));

                let report = engine.run(&config, &plan)?;

                assert_eq!(report.snapshot.done_tables, 2);
                assert!(report.blocked_tables.is_empty());

                std::fs::remove_dir_all(root)?;
                Ok(())
        }

    fn fixture_config() -> String {
        r#"
project: { name: demo }
runtime: { max_parallel_tables: 2 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
resource_classes:
  small: { max_parallel_tables: 2, max_parallel_chunks: 1 }
tables:
  users:
    source_table: users
    target_table: users
    mysql_source: default
    mode: parent_with_mapping
    resource_class: small
    primary_key: { source: id_user, target: id }
    mapping: { table: migration.map_users, old_column: old_id_user, new_column: new_user_id }
    columns: [{ source: id_user, target: id, kind: primary_key_mapping }]
  transactions:
    source_table: transactions
    target_table: transactions
    mysql_source: default
    mode: direct_copy
    resource_class: small
    depends_on: [users]
    columns: [{ source: id_transaction, target: id_transaction, kind: direct }]
"#
            .to_string()
    }

    fn fixture_cdc_config() -> String {
        r#"
project: { name: demo_cdc }
runtime: { max_parallel_tables: 2 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
resource_classes:
  small: { max_parallel_tables: 2, max_parallel_chunks: 1 }
tables:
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
  transactions_apply:
    source_table: transactions
    target_table: transactions
    mysql_source: default
    mode: cdc_apply
    resource_class: small
    depends_on: [users_apply]
    primary_key: { source: id_transaction, target: id }
    mapping: { table: migration.map_transactions, old_column: old_id_transaction, new_column: new_transaction_id }
    foreign_keys:
      - { source_column: id_user, target_column: user_id, mapping_table: migration.map_users, mapping_old_column: old_id_user, mapping_new_column: new_user_id, nullable: false }
    columns:
      - { source: id_transaction, target: id, kind: primary_key_mapping }
      - { source: amount, target: amount, kind: direct, target_type: INTEGER }
"#
        .to_string()
    }

    fn fixture_cdc_events() -> Vec<EventEnvelope> {
        vec![
            EventEnvelope {
                table: "users".to_string(),
                kind: EventKind::Insert,
                source_key: "1".to_string(),
                payload: json!({"id_user": 1, "name": "Alice"}),
                ordering_key: Some("1".to_string()),
                source_timestamp: None,
                source_id: None,
                mapping_aware: true,
            },
            EventEnvelope {
                table: "users".to_string(),
                kind: EventKind::Update,
                source_key: "1".to_string(),
                payload: json!({"id_user": 1, "name": "Alicia"}),
                ordering_key: Some("2".to_string()),
                source_timestamp: None,
                source_id: None,
                mapping_aware: true,
            },
            EventEnvelope {
                table: "transactions".to_string(),
                kind: EventKind::Insert,
                source_key: "900".to_string(),
                payload: json!({"id_transaction": 900, "id_user": 1, "amount": 50}),
                ordering_key: Some("3".to_string()),
                source_timestamp: None,
                source_id: None,
                mapping_aware: true,
            },
        ]
    }

    fn mark_cdc_table_done(run: &mut JobRun, table: &str) -> Result<(), JobsError> {
        let chunk_key = cdc_chunk_key(table);
        run.transition_table(table, Status::Running, None)?;
        run.transition_chunk(table, &chunk_key, Status::Running, None)?;
        run.transition_chunk(table, &chunk_key, Status::StagingLoaded, None)?;
        run.transition_chunk(table, &chunk_key, Status::MappingGenerated, None)?;
        run.transition_chunk(table, &chunk_key, Status::TargetLoaded, None)?;
        run.transition_chunk(table, &chunk_key, Status::Validated, None)?;
        run.transition_chunk(table, &chunk_key, Status::Done, None)?;
        run.transition_table(table, Status::StagingLoaded, None)?;
        run.transition_table(table, Status::MappingGenerated, None)?;
        run.transition_table(table, Status::TargetLoaded, None)?;
        run.transition_table(table, Status::Validated, None)?;
        run.transition_table(table, Status::Done, None)?;
        Ok(())
    }

    fn mark_cdc_table_failed_retryable(
        run: &mut JobRun,
        table: &str,
        detail: &str,
    ) -> Result<(), JobsError> {
        let chunk_key = cdc_chunk_key(table);
        run.transition_table(table, Status::Running, None)?;
        run.transition_chunk(table, &chunk_key, Status::Running, None)?;
        run.transition_chunk(table, &chunk_key, Status::FailedRetryable, Some(detail))?;
        run.transition_table(table, Status::FailedRetryable, Some(detail))?;
        Ok(())
    }

    fn unique_temp_dir(prefix: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        let path = std::env::temp_dir().join(format!("{prefix}-{nanos}"));
        std::fs::create_dir(&path)?;
        Ok(path)
    }
}