//! Application boundary for the migrator CLI.

use std::collections::BTreeSet;
use std::collections::hash_map::DefaultHasher;
use std::env;
use std::fs::File;
use std::hash::{Hash, Hasher};
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use migrator_cdc::{build_replay_plan, read_event_file, summarize_events};
use migrator_config::{load_config_no_validate, load_connection_file, validate_config, MigrationConfig, TableConfig};
use migrator_engine::{
    repository_path as jobs_repository_path, EngineStatusReport, ExecutionMode, MigrationEngine,
    PreparationReport, RunReport,
};
use migrator_offline::{export_bundle, import_bundle};
use migrator_planner::{build_plan, ExecutionPlan};
use migrator_scheduler::{schedule_ready_tables, SchedulerCandidate, SchedulerLimits};
use tokio::time::sleep;

const STATUS_WATCH_INTERVAL_MS_ENV: &str = "MIGRATOR_STATUS_WATCH_INTERVAL_MS";
const STATUS_WATCH_MAX_POLLS_ENV: &str = "MIGRATOR_STATUS_WATCH_MAX_POLLS";

#[derive(Debug, Clone)]
pub struct AppContext {
    pub config_path: PathBuf,
    pub connections_path: Option<PathBuf>,
}

/// Where the connection configuration is resolved from for this invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionSource {
    /// Explicit `--connections` flag.
    Flag(PathBuf),
    /// Auto-detected `connection.yaml` on disk.
    Detected(PathBuf),
    /// No connection file present; DSNs come from the environment / `.env`.
    EnvironmentOnly,
}

impl ConnectionSource {
    #[must_use]
    pub fn label(&self) -> String {
        match self {
            Self::Flag(path) => format!("flag:{}", path.display()),
            Self::Detected(path) => format!("file:{}", path.display()),
            Self::EnvironmentOnly => "environment".to_string(),
        }
    }

    #[must_use]
    pub fn path(&self) -> Option<&Path> {
        match self {
            Self::Flag(path) | Self::Detected(path) => Some(path),
            Self::EnvironmentOnly => None,
        }
    }
}

/// Operator bootstrap context built once at startup: the run id, resolved
/// config path, where connections come from, and the working/scaffold
/// directories. Built by [`bootstrap`] and threaded into the command dispatch
/// (checklist `crates/app` bootstrap + operator context).
#[derive(Debug, Clone)]
pub struct OperatorContext {
    pub run_id: String,
    pub config_path: PathBuf,
    pub connection_source: ConnectionSource,
    pub working_directory: PathBuf,
    pub scaffold_directory: PathBuf,
}

impl OperatorContext {
    /// The thin dispatch context consumed by [`App::run`].
    #[must_use]
    pub fn app_context(&self) -> AppContext {
        AppContext {
            config_path: self.config_path.clone(),
            connections_path: self.connection_source.path().map(Path::to_path_buf),
        }
    }

    /// A single structured line summarizing the operator context, emitted at
    /// startup so every run is traceable (run id, paths, connection source).
    #[must_use]
    pub fn summary(&self) -> String {
        format!(
            "operator-context: run_id={} config={} connection_source={} working_dir={} scaffold_dir={}",
            self.run_id,
            self.config_path.display(),
            self.connection_source.label(),
            self.working_directory.display(),
            self.scaffold_directory.display(),
        )
    }
}

/// Bootstrap the application: resolve the config path, the connection source,
/// the working directory, and the scaffold directory, and mint a run id for
/// this invocation.
#[must_use]
pub fn bootstrap(config: Option<PathBuf>, connections: Option<PathBuf>) -> OperatorContext {
    let config_path = resolve_config_path(config);
    let connection_source = match connections {
        Some(path) => ConnectionSource::Flag(path),
        None => match resolve_connections_path(None, &config_path) {
            Some(path) => ConnectionSource::Detected(path),
            None => ConnectionSource::EnvironmentOnly,
        },
    };
    OperatorContext {
        run_id: new_run_id(),
        scaffold_directory: scaffold_directory(&config_path),
        config_path,
        connection_source,
        working_directory: env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
    }
}

/// Mint a sortable run id, e.g. `run-20260617T052233Z`, unique enough to trace
/// a single invocation in the structured log.
#[must_use]
pub fn new_run_id() -> String {
    chrono::Utc::now().format("run-%Y%m%dT%H%M%SZ").to_string()
}

/// The scaffold/workspace directory that owns the config: for
/// `migrator/config/migration.yaml` this is `migrator`. Falls back to the
/// config's directory, then the current directory.
fn scaffold_directory(config_path: &Path) -> PathBuf {
    config_path
        .parent()
        .and_then(Path::parent)
        .filter(|workspace| !workspace.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .or_else(|| config_path.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from("."))
}

#[derive(Debug, Clone)]
pub enum AppCommand {
    Init,
    Plan,
    Precheck,
    Prepare,
    Run,
    RunTable { table: String },
    Resume,
    Validate,
    Status { watch: bool },
    Export { export_dir: PathBuf },
    Import { export_dir: PathBuf },
    Cdc { events: PathBuf },
    Cutover { allow_destructive: bool },
    Rollback { allow_destructive: bool },
}

#[derive(Debug, Default)]
pub struct App;

#[derive(Debug)]
struct LoadedConfig {
    config: MigrationConfig,
    resolved_connections_path: Option<PathBuf>,
    dotenv_vars: Vec<String>,
    connection_env_vars: Vec<String>,
}

impl App {
    pub async fn run(&self, context: AppContext, command: AppCommand) -> Result<String> {
        match command {
            AppCommand::Init => Ok(render_init_summary(&context)),
            AppCommand::Plan => {
                let loaded = self.load_config(&context)?;
                let plan = build_plan(&loaded.config);
                Ok(render_plan_summary(&loaded.config, &plan))
            }
            AppCommand::Precheck => {
                let loaded = self.load_config(&context)?;
                let config = &loaded.config;
                Ok(format!(
                    "precheck scaffold: {} | connections={} | dotenv_vars={} | connection_env={} | mysql_sources={} | postgres={} | defaults={}",
                    config_summary(&config),
                    loaded
                        .resolved_connections_path
                        .as_ref()
                        .map(|path| path.display().to_string())
                        .unwrap_or_else(|| "auto:none".to_string()),
                    loaded.dotenv_vars.len(),
                    loaded.connection_env_vars.len(),
                    config.resolved_mysql_sources().len(),
                    if config.postgres.is_some() { "configured" } else { "missing" },
                    if config.defaults.is_some() { "configured" } else { "missing" }
                ))
            }
            AppCommand::Prepare => {
                let loaded = self.load_config(&context)?;
                let plan = build_plan(&loaded.config);
                let engine = migration_engine(&context, &loaded.config)?;
                let report = run_engine_blocking(engine, loaded.config.clone(), plan, |engine, config, plan| {
                    engine.prepare(config, plan)
                })
                .await?;
                Ok(render_prepare_summary(&loaded.config, &report))
            }
            AppCommand::Run => {
                let loaded = self.load_config(&context)?;
                let plan = build_plan(&loaded.config);
                let engine = migration_engine(&context, &loaded.config)?;
                let report = run_engine_blocking(engine, loaded.config.clone(), plan, |engine, config, plan| {
                    engine.run(config, plan)
                })
                .await?;
                Ok(render_run_summary("run", &loaded.config, &report))
            }
            AppCommand::RunTable { table } => {
                let loaded = self.load_config(&context)?;
                let table_config = loaded
                    .config
                    .tables
                    .get(&table)
                    .with_context(|| format!("unknown table `{table}` in config"))?;
                let plan = build_plan(&loaded.config);
                let engine = migration_engine(&context, &loaded.config)?;
                let table_for_engine = table.clone();
                let report = run_engine_blocking(engine, loaded.config.clone(), plan, move |engine, config, plan| {
                    engine.run_table(config, plan, &table_for_engine)
                })
                .await?;
                Ok(format!(
                    "{} | table_mode={} depends_on={} chunked={}",
                    render_run_summary("run-table", &loaded.config, &report),
                    table_mode_label(table_config),
                    table_config.depends_on.len(),
                    yes_no(table_config.chunk.is_some())
                ))
            }
            AppCommand::Resume => {
                let loaded = self.load_config(&context)?;
                let plan = build_plan(&loaded.config);
                let engine = migration_engine(&context, &loaded.config)?;
                let report = run_engine_blocking(engine, loaded.config.clone(), plan, |engine, config, plan| {
                    engine.resume(config, plan)
                })
                .await?;
                Ok(render_run_summary("resume", &loaded.config, &report))
            }
            AppCommand::Validate => {
                let loaded = self.load_config(&context)?;
                Ok(format!(
                    "validate scaffold: project={} tables={} relation_checks={} aggregate_checks=pending",
                    project_name(&loaded.config),
                    loaded.config.tables.len(),
                    relation_check_count(&loaded.config)
                ))
            }
            AppCommand::Status { watch } => {
                let loaded = self.load_config(&context)?;
                let plan = build_plan(&loaded.config);
                let engine = migration_engine(&context, &loaded.config)?;
                if watch {
                    watch_status(loaded.config.clone(), plan, engine).await
                } else {
                    let report = run_engine_blocking(engine, loaded.config.clone(), plan, |engine, config, plan| {
                        engine.status(config, plan)
                    })
                    .await?;
                    Ok(render_status_summary(&loaded.config, false, &report))
                }
            }
            AppCommand::Export { export_dir } => {
                let loaded = self.load_config(&context)?;
                let report = export_bundle(&loaded.config, &export_dir)?;
                Ok(format!(
                    "export: project={} tables={} chunks={} files={} rows={} export_dir={} manifest={} fingerprint={}",
                    project_name(&loaded.config),
                    report.manifest.tables.len(),
                    manifest_chunk_count(&report.manifest),
                    report.chunk_files,
                    report.row_count,
                    export_dir.display(),
                    report.manifest_path.display(),
                    report.manifest.config_fingerprint
                ))
            }
            AppCommand::Import { export_dir } => {
                let loaded = self.load_config(&context)?;
                let report = import_bundle(&loaded.config, &export_dir)?;
                Ok(format!(
                    "import: project={} tables={} chunks={} verified_files={} verified_rows={} export_dir={} manifest_project={} fingerprint={}",
                    project_name(&loaded.config),
                    report.manifest.tables.len(),
                    manifest_chunk_count(&report.manifest),
                    report.chunk_files,
                    report.row_count,
                    export_dir.display(),
                    report.manifest.project,
                    report.manifest.config_fingerprint
                ))
            }
            AppCommand::Cdc { events } => {
                let loaded = self.load_config(&context)?;
                let events = read_event_file(&events)?;
                let summary = summarize_events(&events);
                let replay = build_replay_plan(&loaded.config, &events);
                let execution_mode = resolve_execution_mode()?;
                match execution_mode {
                    ExecutionMode::Record => Ok(format!(
                        "cdc: mode={} project={} events={} inserts={} updates={} deletes={} mapping_aware={} delete_anomalies={} replay_tables={} replay_ops={} deduplicated={} blocked_deletes={} unmanaged={} tables={}",
                        execution_mode.label(),
                        project_name(&loaded.config),
                        summary.total_events,
                        summary.inserts,
                        summary.updates,
                        summary.deletes,
                        summary.mapping_aware_events,
                        summary.delete_anomalies,
                        replay.table_plans.len(),
                        replay.planned_operations,
                        replay.deduplicated_events,
                        replay.blocked_deletes,
                        replay.unmanaged_events,
                        format_table_counts(&summary.table_counts)
                    )),
                    ExecutionMode::Live => {
                        let plan = build_plan(&loaded.config);
                        let engine = cdc_engine(&context, &loaded.config, &events)?;
                        let events_for_engine = events.clone();
                        let applied = run_engine_blocking(engine, loaded.config.clone(), plan, move |engine, config, plan| {
                            engine.cdc_apply(config, plan, &events_for_engine)
                        })
                        .await?;
                        Ok(format!(
                            "cdc: mode={} project={} events={} inserts={} updates={} deletes={} mapping_aware={} delete_anomalies={} replay_tables={} replay_ops={} deduplicated={} blocked_deletes={} unmanaged={} applied_tables={} applied_ops={} repository={} status={} tables={}",
                            execution_mode.label(),
                            project_name(&loaded.config),
                            summary.total_events,
                            summary.inserts,
                            summary.updates,
                            summary.deletes,
                            summary.mapping_aware_events,
                            summary.delete_anomalies,
                            replay.table_plans.len(),
                            replay.planned_operations,
                            replay.deduplicated_events,
                            applied.blocked_deletes,
                            applied.unmanaged_events,
                            applied.applied_tables,
                            applied.applied_operations,
                            applied.repository_path.display(),
                            format_status_counts(&applied.snapshot),
                            format_table_counts(&summary.table_counts)
                        ))
                    }
                }
            }
            AppCommand::Cutover {
                allow_destructive: false,
            } => bail!("cutover requires --allow-destructive"),
            AppCommand::Cutover {
                allow_destructive: true,
            } => {
                let loaded = self.load_config(&context)?;
                Ok(format!(
                    "cutover scaffold: project={} tables={} allow_destructive=true",
                    project_name(&loaded.config),
                    loaded.config.tables.len()
                ))
            }
            AppCommand::Rollback {
                allow_destructive: false,
            } => bail!("rollback requires --allow-destructive"),
            AppCommand::Rollback {
                allow_destructive: true,
            } => {
                let loaded = self.load_config(&context)?;
                Ok(format!(
                    "rollback scaffold: project={} tables={} allow_destructive=true",
                    project_name(&loaded.config),
                    loaded.config.tables.len()
                ))
            }
        }
    }

    fn load_config(&self, context: &AppContext) -> Result<LoadedConfig> {
        let dotenv_vars = load_env_files();
        let mut config = load_config_no_validate(&context.config_path).with_context(|| {
            format!("failed to load migration config from {}", context.config_path.display())
        })?;

        let resolved_connections_path = resolve_connections_path(context.connections_path.as_deref(), &context.config_path);
        let mut connection_env_vars = Vec::new();
        if let Some(path) = &resolved_connections_path {
            if let Some(file) = load_connection_file(path)
                .with_context(|| format!("failed to load connection file from {}", path.display()))?
            {
                for assignment in config.apply_connection_file(&file)? {
                    if env::var_os(&assignment.name).is_none() {
                        env::set_var(&assignment.name, &assignment.value);
                        connection_env_vars.push(assignment.name);
                    }
                }
            }
        }

        config.apply_defaults();
        validate_config(&config)?;

        Ok(LoadedConfig {
            config,
            resolved_connections_path,
            dotenv_vars,
            connection_env_vars,
        })
    }
}

pub fn load_env_files() -> Vec<String> {
    let mut paths = vec![PathBuf::from(".env")];
    if let Ok(executable) = env::current_exe() {
        let beside = executable
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(".env");
        if beside != PathBuf::from(".env") {
            paths.push(beside);
        }
    }
    load_env_paths(&paths)
}

pub fn resolve_config_path(explicit: Option<PathBuf>) -> PathBuf {
    if let Some(path) = explicit {
        return path;
    }
    for candidate in [
        PathBuf::from(migrator_config::DEFAULT_CONFIG_PATH),
        PathBuf::from("configs/migration.local.yaml"),
        PathBuf::from("configs/migration.yaml"),
        PathBuf::from("migration.yaml"),
    ] {
        if candidate.exists() {
            return candidate;
        }
    }
    PathBuf::from(migrator_config::DEFAULT_CONFIG_PATH)
}

pub fn resolve_connections_path(explicit: Option<&Path>, config_path: &Path) -> Option<PathBuf> {
    if let Some(path) = explicit {
        return Some(path.to_path_buf());
    }

    let mut candidates = vec![
        PathBuf::from(migrator_config::DEFAULT_CONNECTIONS_PATH),
        config_path.parent().unwrap_or_else(|| Path::new(".")).join("connection.yaml"),
        PathBuf::from("connection.yaml"),
    ];
    if let Ok(executable) = env::current_exe() {
        candidates.push(
            executable
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join("connection.yaml"),
        );
    }

    candidates.into_iter().find(|path| path.exists())
}

fn render_init_summary(context: &AppContext) -> String {
    let config_exists = context.config_path.exists();
    let connections_exists = context
        .connections_path
        .as_ref()
        .is_some_and(|path| path.exists());
    format!(
        "init scaffold: config={} exists={} connections={} exists={}",
        context.config_path.display(),
        yes_no(config_exists),
        context
            .connections_path
            .as_ref()
            .map(|path| path.display().to_string())
            .unwrap_or_else(|| "auto-detect".to_string()),
        yes_no(connections_exists)
    )
}

fn config_summary(config: &MigrationConfig) -> String {
    format!(
        "project={} env={} tables={} resource_classes={} groups={} mysql_sources={} mapping_tables={} chunked_tables={}",
        project_name(config),
        config
            .project
            .as_ref()
            .and_then(|project| project.environment.as_deref())
            .unwrap_or("unknown"),
        config.tables.len(),
        config.resource_classes.len(),
        config.migration_groups.len(),
        config.resolved_mysql_sources().len(),
        mapping_table_count(config),
        chunked_table_count(config)
    )
}

fn render_plan_summary(config: &MigrationConfig, plan: &ExecutionPlan) -> String {
    let stage_labels = plan
        .stages
        .iter()
        .enumerate()
        .map(|(index, stage)| {
            let labels = stage.iter().map(|node| node.label.as_str()).collect::<Vec<_>>().join(",");
            format!("stage{index}=[{labels}]")
        })
        .collect::<Vec<_>>()
        .join(" ");
    let cycle_labels = if plan.detected_cycles.is_empty() {
        "none".to_string()
    } else {
        plan.detected_cycles
            .iter()
            .map(|cycle| cycle.join("->"))
            .collect::<Vec<_>>()
            .join(",")
    };

    format!(
        "plan scaffold: {} dependency_edges={} stages={} runnable={} cycles={} {}",
        config_summary(config),
        plan.total_dependency_edges,
        plan.total_stages,
        yes_no(plan.runnable()),
        cycle_labels,
        stage_labels
    )
}

fn render_prepare_summary(config: &MigrationConfig, report: &PreparationReport) -> String {
    format!(
        "prepare: project={} repo={} tables={} chunks={} bootstrap_ops={} ready_tables={} resumable_tables={}",
        project_name(config),
        report.repository_path.display(),
        report.tables.len(),
        report.tables.iter().map(|table| table.chunks).sum::<usize>(),
        report.bootstrap.operations.len(),
        report.snapshot.ready_tables.len(),
        report.snapshot.resumable_tables.len()
    )
}

fn render_run_summary(label: &str, config: &MigrationConfig, report: &RunReport) -> String {
    format!(
        "{label}: project={} repo={} execution_mode={} execution_log={} executed_tables={} blocked_tables={} executed_chunks={} done_tables={} ready_tables={} resumable_tables={}",
        project_name(config),
        report.repository_path.display(),
        report.execution_mode.label(),
        report.execution_log_path.display(),
        comma_or_none(&report.executed_tables),
        comma_or_none(&report.blocked_tables),
        report.executed_chunks,
        report.snapshot.done_tables,
        report.snapshot.ready_tables.len(),
        report.snapshot.resumable_tables.len()
    )
}

fn render_status_summary(config: &MigrationConfig, watch: bool, report: &EngineStatusReport) -> String {
    let mode = if watch { "watch" } else { "snapshot" };
    format!(
        "status: mode={} project={} repo={} done_tables={}/{} ready_tables={} resumable_tables={} statuses={} {}",
        mode,
        project_name(config),
        report.repository_path.display(),
        report.snapshot.done_tables,
        report.snapshot.total_tables,
        report.snapshot.ready_tables.len(),
        report.snapshot.resumable_tables.len(),
        format_status_counts(&report.snapshot),
        format_scheduler_summary(config, &report.snapshot.ready_tables)
    )
}

async fn watch_status(
    config: MigrationConfig,
    plan: ExecutionPlan,
    engine: MigrationEngine,
) -> Result<String> {
    let interval = status_watch_interval();
    let max_polls = status_watch_max_polls();
    let mut lines = Vec::new();
    let mut previous_snapshot = None;
    let mut poll = 0usize;

    loop {
        let report = run_engine_blocking(
            engine.clone(),
            config.clone(),
            plan.clone(),
            |engine, config, plan| engine.status(config, plan),
        )
        .await?;
        if previous_snapshot.as_ref() != Some(&report.snapshot) || poll == 0 {
            lines.push(render_status_watch_tick(&report, poll));
            previous_snapshot = Some(report.snapshot.clone());
        }

        poll += 1;
        if report.snapshot.resumable_tables.is_empty() || max_polls.is_some_and(|limit| poll >= limit) {
            break;
        }

        sleep(interval).await;
    }

    Ok(lines.join("\n"))
}

fn render_status_watch_tick(report: &EngineStatusReport, poll: usize) -> String {
    format!(
        "status-watch: poll={} repo={} done_tables={}/{} ready_tables={} resumable_tables={} ready=[{}] resumable=[{}] statuses={}",
        poll,
        report.repository_path.display(),
        report.snapshot.done_tables,
        report.snapshot.total_tables,
        report.snapshot.ready_tables.len(),
        report.snapshot.resumable_tables.len(),
        comma_or_none(&report.snapshot.ready_tables),
        comma_or_none(&report.snapshot.resumable_tables),
        format_status_counts(&report.snapshot)
    )
}

fn format_scheduler_summary(config: &MigrationConfig, ready_tables: &[String]) -> String {
    let limits = match SchedulerLimits::from_config(config) {
        Ok(limits) => limits,
        Err(_) => return "scheduler=unavailable".to_string(),
    };
    let candidates = ready_tables
        .iter()
        .filter_map(|table_name| {
            config.tables.get(table_name).map(|table| SchedulerCandidate {
                table: table_name.clone(),
                resource_class: table.resource_class.clone(),
                independent: table.depends_on.is_empty(),
            })
        })
        .collect::<Vec<_>>();
    let decision = match schedule_ready_tables(config, limits, &candidates) {
        Ok(decision) => decision,
        Err(_) => return "scheduler=unavailable".to_string(),
    };
    let blocked = decision.blocked();
    format!(
        "scheduler_selected=[{}] scheduler_blocked=[{}]",
        comma_or_none(&decision.selected),
        comma_or_none(&blocked)
    )
}

fn manifest_chunk_count(manifest: &migrator_offline::OfflineManifest) -> usize {
    manifest.tables.iter().map(|table| table.chunks.len()).sum()
}

fn format_table_counts(table_counts: &std::collections::BTreeMap<String, usize>) -> String {
    if table_counts.is_empty() {
        return "none".to_string();
    }
    table_counts
        .iter()
        .map(|(table, count)| format!("{table}={count}"))
        .collect::<Vec<_>>()
        .join(",")
}

fn format_status_counts(snapshot: &migrator_jobs::StatusSnapshot) -> String {
    snapshot
        .by_status
        .iter()
        .map(|(status, count)| format!("{}={count}", status_label(*status)))
        .collect::<Vec<_>>()
        .join(",")
}

fn status_label(status: migrator_jobs::Status) -> &'static str {
    match status {
        migrator_jobs::Status::Pending => "pending",
        migrator_jobs::Status::WaitingDependency => "waiting_dependency",
        migrator_jobs::Status::Ready => "ready",
        migrator_jobs::Status::Running => "running",
        migrator_jobs::Status::StagingLoaded => "staging_loaded",
        migrator_jobs::Status::MappingGenerated => "mapping_generated",
        migrator_jobs::Status::TargetLoaded => "target_loaded",
        migrator_jobs::Status::Validated => "validated",
        migrator_jobs::Status::Done => "done",
        migrator_jobs::Status::FailedRetryable => "failed_retryable",
        migrator_jobs::Status::FailedFatal => "failed_fatal",
        migrator_jobs::Status::Skipped => "skipped",
    }
}

fn status_watch_interval() -> Duration {
    env::var(STATUS_WATCH_INTERVAL_MS_ENV)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or_else(|| Duration::from_secs(1))
}

fn status_watch_max_polls() -> Option<usize> {
    env::var(STATUS_WATCH_MAX_POLLS_ENV)
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
}

fn project_name(config: &MigrationConfig) -> &str {
    config
        .project
        .as_ref()
        .map(|project| project.name.as_str())
        .unwrap_or("unknown")
}

fn mapping_table_count(config: &MigrationConfig) -> usize {
    config.tables.values().filter(|table| table.mapping.is_some()).count()
}

fn chunked_table_count(config: &MigrationConfig) -> usize {
    config.tables.values().filter(|table| table.chunk.is_some()).count()
}

/// Run a blocking engine operation off the async runtime.
///
/// The engine uses the synchronous `postgres`/`mysql` drivers, which spin up
/// their own internal runtime via `block_on`. Calling that directly from the
/// `#[tokio::main]` CLI panics with "Cannot start a runtime from within a
/// runtime", so all blocking engine work is moved onto a dedicated blocking
/// thread that is not itself inside the async runtime.
async fn run_engine_blocking<T, F>(
    engine: MigrationEngine,
    config: MigrationConfig,
    plan: ExecutionPlan,
    op: F,
) -> Result<T>
where
    F: FnOnce(&MigrationEngine, &MigrationConfig, &ExecutionPlan) -> std::result::Result<T, migrator_engine::EngineError>
        + Send
        + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(move || op(&engine, &config, &plan))
        .await
        .map_err(|join_error| anyhow::anyhow!("blocking migration task failed: {join_error}"))?
        .map_err(anyhow::Error::new)
}

fn migration_engine(context: &AppContext, config: &MigrationConfig) -> Result<MigrationEngine> {
    Ok(MigrationEngine::new_with_mode(
        jobs_repository_path(&context.config_path, project_name(config)),
        resolve_execution_mode()?,
    ))
}

fn cdc_engine(context: &AppContext, config: &MigrationConfig, events: &[migrator_cdc::EventEnvelope]) -> Result<MigrationEngine> {
    Ok(MigrationEngine::new_with_mode(
        cdc_repository_path(&context.config_path, project_name(config), events),
        resolve_execution_mode()?,
    ))
}

fn resolve_execution_mode() -> Result<ExecutionMode> {
    match env::var("MIGRATOR_EXECUTION_MODE") {
        Ok(value) => value
            .parse()
            .context("failed to parse MIGRATOR_EXECUTION_MODE"),
        Err(env::VarError::NotPresent) => Ok(ExecutionMode::Record),
        Err(error) => Err(error).context("failed to read MIGRATOR_EXECUTION_MODE"),
    }
}

fn cdc_repository_path(config_path: &Path, project_name: &str, events: &[migrator_cdc::EventEnvelope]) -> PathBuf {
    let root = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let mut hasher = DefaultHasher::new();
    config_path.hash(&mut hasher);
    project_name.hash(&mut hasher);
    for event in events {
        event.table.hash(&mut hasher);
        event.source_key.hash(&mut hasher);
        match event.kind {
            migrator_cdc::EventKind::Insert => "insert",
            migrator_cdc::EventKind::Update => "update",
            migrator_cdc::EventKind::Delete => "delete",
        }
        .hash(&mut hasher);
        event.ordering_key.hash(&mut hasher);
    }
    let fingerprint = hasher.finish();
    root.join("target/migrator/jobs")
        .join(format!("{}-cdc-{fingerprint:016x}.yaml", sanitize_project_name(project_name)))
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
    let trimmed = sanitized.trim_matches('_');
    if trimmed.is_empty() {
        "migration_run".to_string()
    } else {
        trimmed.to_string()
    }
}

fn relation_check_count(config: &MigrationConfig) -> usize {
    config.tables.values().map(|table| table.foreign_keys.len()).sum()
}

fn table_mode_label(table: &TableConfig) -> &'static str {
    match table.mode {
        Some(migrator_config::TableMode::DirectCopy) => "direct_copy",
        Some(migrator_config::TableMode::ReferenceTable) => "reference_table",
        Some(migrator_config::TableMode::ParentWithMapping) => "parent_with_mapping",
        Some(migrator_config::TableMode::ChildWithMapping) => "child_with_mapping",
        Some(migrator_config::TableMode::DetailWithMapping) => "detail_with_mapping",
        Some(migrator_config::TableMode::HugeTable) => "huge_table",
        Some(migrator_config::TableMode::CdcApply) => "cdc_apply",
        None => "unknown",
    }
}

fn yes_no(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}

fn comma_or_none(values: &[String]) -> String {
    if values.is_empty() {
        "none".to_string()
    } else {
        values.join(",")
    }
}

fn load_env_paths(paths: &[PathBuf]) -> Vec<String> {
    let mut set = Vec::new();
    let mut seen = BTreeSet::new();

    for path in paths {
        let Ok(file) = File::open(path) else {
            continue;
        };
        for key in parse_env_file(BufReader::new(file)) {
            if seen.insert(key.clone()) {
                set.push(key);
            }
        }
    }

    set
}

fn parse_env_file(reader: impl BufRead) -> Vec<String> {
    let mut keys = Vec::new();
    for line in reader.lines().map_while(Result::ok) {
        if let Some((key, value)) = parse_env_line(&line) {
            if env::var_os(&key).is_none() {
                env::set_var(&key, value);
                keys.push(key);
            }
        }
    }
    keys
}

fn parse_env_line(line: &str) -> Option<(String, String)> {
    let mut line = line.trim();
    if line.is_empty() || line.starts_with('#') {
        return None;
    }
    if let Some(stripped) = line.strip_prefix("export ") {
        line = stripped;
    }
    let (key, value) = line.split_once('=')?;
    let key = key.trim();
    if !valid_env_key(key) {
        return None;
    }
    Some((key.to_string(), clean_env_value(value.trim())))
}

fn valid_env_key(key: &str) -> bool {
    let mut chars = key.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first == '_' || first.is_ascii_alphabetic()) && chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric())
}

fn clean_env_value(value: &str) -> String {
    if value.len() >= 2 {
        let bytes = value.as_bytes();
        if (bytes[0] == b'"' && bytes[value.len() - 1] == b'"')
            || (bytes[0] == b'\'' && bytes[value.len() - 1] == b'\'')
        {
            return value[1..value.len() - 1].to_string();
        }
    }
    if let Some(index) = value.find(" #") {
        return value[..index].trim().to_string();
    }
    value.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io::Cursor;
    use std::sync::{Mutex, MutexGuard, OnceLock};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn env_lock() -> &'static Mutex<()> {
        static ENV_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        ENV_LOCK.get_or_init(|| Mutex::new(()))
    }

    fn lock_env() -> MutexGuard<'static, ()> {
        env_lock()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[test]
    fn bootstrap_builds_operator_context_with_explicit_paths() {
        let operator = bootstrap(
            Some(PathBuf::from("migrator/config/migration.yaml")),
            Some(PathBuf::from("/tmp/conn.yaml")),
        );

        assert_eq!(operator.config_path, PathBuf::from("migrator/config/migration.yaml"));
        assert_eq!(operator.connection_source, ConnectionSource::Flag(PathBuf::from("/tmp/conn.yaml")));
        // migrator/config/migration.yaml -> scaffold workspace is `migrator`.
        assert_eq!(operator.scaffold_directory, PathBuf::from("migrator"));
        assert!(operator.run_id.starts_with("run-"));
        assert!(operator.run_id.ends_with('Z'));

        // The dispatch context carries the resolved paths through.
        let context = operator.app_context();
        assert_eq!(context.config_path, operator.config_path);
        assert_eq!(context.connections_path, Some(PathBuf::from("/tmp/conn.yaml")));

        // The summary names every operator field and leaks no secret.
        let summary = operator.summary();
        assert!(summary.contains("operator-context: run_id=run-"));
        assert!(summary.contains("connection_source=flag:/tmp/conn.yaml"));
        assert!(summary.contains("scaffold_dir=migrator"));
    }

    #[test]
    fn bootstrap_reports_environment_only_connection_source() {
        // A config path with no sibling connection.yaml resolves to env-only.
        let operator = bootstrap(Some(PathBuf::from("/nonexistent/dir/migration.yaml")), None);
        assert_eq!(operator.connection_source, ConnectionSource::EnvironmentOnly);
        assert!(operator.connection_source.path().is_none());
        assert!(operator.summary().contains("connection_source=environment"));
    }

    #[test]
    fn run_ids_are_sortable_timestamps() {
        let run_id = new_run_id();
        assert!(run_id.starts_with("run-"));
        assert_eq!(run_id.len(), "run-YYYYMMDDTHHMMSSZ".len());
    }

    #[tokio::test]
    async fn init_does_not_require_existing_config() -> Result<()> {
        let app = App;
        let root = unique_temp_dir("migrator-app-init")?;
        let output = app
            .run(
                AppContext {
                    config_path: root.join("missing.yaml"),
                    connections_path: None,
                },
                AppCommand::Init,
            )
            .await?;

        assert!(output.contains("init scaffold"));
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn plan_loads_and_summarizes_config() -> Result<()> {
        let app = App;
        let root = unique_temp_dir("migrator-app-plan")?;
        let config_path = write_config_fixture(&root)?;

        let output = app
            .run(
                AppContext {
                    config_path,
                    connections_path: None,
                },
                AppCommand::Plan,
            )
            .await?;

        assert!(output.contains("project=demo"));
        assert!(output.contains("tables=1"));

        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn run_table_rejects_unknown_table() -> Result<()> {
        let app = App;
        let root = unique_temp_dir("migrator-app-run-table")?;
        let config_path = write_config_fixture(&root)?;

        let error = app
            .run(
                AppContext {
                    config_path,
                    connections_path: None,
                },
                AppCommand::RunTable {
                    table: "missing".to_string(),
                },
            )
            .await
            .expect_err("unknown table must fail");

        assert!(error.to_string().contains("unknown table `missing`"));

        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn prepare_creates_checkpoint_summary() -> Result<()> {
        let app = App;
        let root = unique_temp_dir("migrator-app-prepare")?;
        let config_path = write_config_fixture(&root)?;

        let output = app
            .run(
                AppContext {
                    config_path: config_path.clone(),
                    connections_path: None,
                },
                AppCommand::Prepare,
            )
            .await?;

        assert!(output.contains("prepare: project=demo"));
        assert!(output.contains("ready_tables=1"));

        let repo = jobs_repository_path(&config_path, "demo");
        if repo.exists() {
            fs::remove_file(repo)?;
        }
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn run_and_status_use_persistent_checkpoint() -> Result<()> {
        let app = App;
        let root = unique_temp_dir("migrator-app-run-status")?;
        let config_path = write_config_fixture(&root)?;

        let run_output = app
            .run(
                AppContext {
                    config_path: config_path.clone(),
                    connections_path: None,
                },
                AppCommand::Run,
            )
            .await?;
        let status_output = app
            .run(
                AppContext {
                    config_path: config_path.clone(),
                    connections_path: None,
                },
                AppCommand::Status { watch: false },
            )
            .await?;

        assert!(run_output.contains("executed_tables=users"));
        assert!(run_output.contains("execution_mode=record"));
        assert!(run_output.contains("execution_log="));
        assert!(status_output.contains("done_tables=1"));

        let repo = jobs_repository_path(&config_path, "demo");
        if repo.exists() {
            fs::remove_file(repo)?;
        }
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn status_summary_reports_scheduler_selection() -> Result<()> {
        let app = App;
        let root = unique_temp_dir("migrator-app-status-scheduler")?;
        let config_path = write_config_fixture(&root)?;

        app.run(
            AppContext {
                config_path: config_path.clone(),
                connections_path: None,
            },
            AppCommand::Prepare,
        )
        .await?;

        let status_output = app
            .run(
                AppContext {
                    config_path: config_path.clone(),
                    connections_path: None,
                },
                AppCommand::Status { watch: false },
            )
            .await?;

        assert!(status_output.contains("scheduler_selected=[users]"), "{status_output}");

        let repo = jobs_repository_path(&config_path, "demo");
        if repo.exists() {
            fs::remove_file(repo)?;
        }
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn status_watch_polls_until_run_finishes() -> Result<()> {
            let _guard = lock_env();
            env::set_var(STATUS_WATCH_INTERVAL_MS_ENV, "5");
            env::set_var(STATUS_WATCH_MAX_POLLS_ENV, "1000");

            let app = App;
            let root = unique_temp_dir("migrator-app-status-watch")?;
            let config_path = write_config_fixture(&root)?;
            let context = AppContext {
                config_path: config_path.clone(),
                connections_path: None,
            };
            let loaded = app.load_config(&context)?;
            let plan = build_plan(&loaded.config);

            app.run(context.clone(), AppCommand::Prepare).await?;

            // Run the migration as a cooperatively-scheduled task on this same
            // current-thread runtime instead of racing a wall-clock sleep on an
            // OS thread. The watch loop performs its first (poll=0) status read
            // synchronously before it ever awaits, so it always observes the
            // prepared (resumable) state first. It then yields at its poll
            // interval, which lets this task run; the engine is synchronous, so
            // it finishes the migration without yielding back, and the next poll
            // observes the done state. Ordering is guaranteed by cooperative
            // scheduling rather than timing, so the test is deterministic even
            // under heavy parallel load.
            let watch_context = context.clone();
            let watch_config = loaded.config.clone();
            let watch_plan = plan.clone();
            let migration = tokio::spawn(async move {
                migration_engine(&watch_context, &watch_config)?.run(&watch_config, &watch_plan)?;
                Ok::<(), anyhow::Error>(())
            });

            let output = app.run(context.clone(), AppCommand::Status { watch: true }).await?;
            migration.await.expect("migration task should not panic")?;

            assert!(output.contains("status-watch: poll=0"));
            assert!(output.matches("status-watch: poll=").count() >= 2, "{output}");
            assert!(output.contains("done_tables=1/1"), "{output}");
            assert!(output.contains("statuses=done=1"), "{output}");

            let repo = jobs_repository_path(&config_path, "demo");
            if repo.exists() {
                fs::remove_file(repo)?;
            }
            env::remove_var(STATUS_WATCH_INTERVAL_MS_ENV);
            env::remove_var(STATUS_WATCH_MAX_POLLS_ENV);
            fs::remove_dir_all(root)?;
            Ok(())
    }

    #[tokio::test]
    async fn plan_uses_auto_detected_connection_file() -> Result<()> {
        let _guard = lock_env();
        let app = App;
        let root = unique_temp_dir("migrator-app-connection")?;
        let config_path = write_named_source_fixture(&root)?;
        fs::write(
            root.join("connection.yaml"),
            r#"
postgres: { host: pg, user: pu, password: pp, database: dst }
mysql_sources:
  archive: { host: m1, user: mu, password: mp, database: src }
"#,
        )?;

        let output = app
            .run(
                AppContext {
                    config_path,
                    connections_path: None,
                },
                AppCommand::Plan,
            )
            .await?;

        assert!(output.contains("runnable=yes"));
        assert_eq!(env::var("MYSQL_ARCHIVE_DSN")?, "mu:mp@tcp(m1:3306)/src?charset=utf8mb4&loc=UTC");

        env::remove_var("MYSQL_ARCHIVE_DSN");
        env::remove_var("POSTGRES_DSN");
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn cdc_command_reads_jsonl_events() -> Result<()> {
        let app = App;
        let root = unique_temp_dir("migrator-app-cdc")?;
        let config_path = write_cdc_config_fixture(&root)?;
        let events_path = root.join("events.jsonl");
        fs::write(
            &events_path,
            concat!(
                "{\"table\":\"users\",\"kind\":\"insert\",\"source_key\":\"1\",\"payload\":{\"id\":1},\"mapping_aware\":true}\n",
                "{\"table\":\"users\",\"kind\":\"update\",\"source_key\":\"1\",\"payload\":{\"name\":\"B\"},\"mapping_aware\":true}\n",
                "{\"table\":\"users\",\"kind\":\"delete\",\"source_key\":\"2\",\"payload\":{},\"mapping_aware\":false}\n",
                "{\"table\":\"audit_log\",\"kind\":\"insert\",\"source_key\":\"9\",\"payload\":{\"id\":9},\"mapping_aware\":false}\n"
            ),
        )?;

        let output = app
            .run(
                AppContext {
                    config_path,
                    connections_path: None,
                },
                AppCommand::Cdc { events: events_path },
            )
            .await?;

        assert!(output.contains("cdc:"));
    assert!(output.contains("events=4"));
    assert!(output.contains("inserts=2"));
        assert!(output.contains("updates=1"));
    assert!(output.contains("deletes=1"));
    assert!(output.contains("replay_tables=1"));
    assert!(output.contains("replay_ops=1"));
    assert!(output.contains("deduplicated=1"));
    assert!(output.contains("blocked_deletes=1"));
    assert!(output.contains("unmanaged=1"));
    assert!(output.contains("tables=audit_log=1,users=3"));

        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn cutover_requires_destructive_opt_in() -> Result<()> {
        let app = App;
        let root = unique_temp_dir("migrator-app-cutover-guard")?;
        let config_path = write_config_fixture(&root)?;

        let error = app
            .run(
                AppContext {
                    config_path,
                    connections_path: None,
                },
                AppCommand::Cutover {
                    allow_destructive: false,
                },
            )
            .await
            .expect_err("cutover should reject missing destructive flag");

        assert!(error.to_string().contains("cutover requires --allow-destructive"));

        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn rollback_requires_destructive_opt_in() -> Result<()> {
        let app = App;
        let root = unique_temp_dir("migrator-app-rollback-guard")?;
        let config_path = write_config_fixture(&root)?;

        let error = app
            .run(
                AppContext {
                    config_path,
                    connections_path: None,
                },
                AppCommand::Rollback {
                    allow_destructive: false,
                },
            )
            .await
            .expect_err("rollback should reject missing destructive flag");

        assert!(error.to_string().contains("rollback requires --allow-destructive"));

        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn dotenv_parser_keeps_existing_env_and_handles_quotes() {
        let _guard = lock_env();
        env::remove_var("MYSQL_DSN_TEST");
        env::set_var("KEEP_ME", "preset");

        let parsed = parse_env_file(Cursor::new("MYSQL_DSN_TEST='mysql://demo'\nKEEP_ME=new\nCOMMENTED=ok # trailing\n"));

        assert_eq!(parsed, vec!["MYSQL_DSN_TEST".to_string(), "COMMENTED".to_string()]);
        assert_eq!(env::var("MYSQL_DSN_TEST").ok().as_deref(), Some("mysql://demo"));
        assert_eq!(env::var("KEEP_ME").ok().as_deref(), Some("preset"));
        assert_eq!(env::var("COMMENTED").ok().as_deref(), Some("ok"));

        env::remove_var("MYSQL_DSN_TEST");
        env::remove_var("KEEP_ME");
        env::remove_var("COMMENTED");
    }

    #[test]
    fn execution_mode_defaults_to_record() -> Result<()> {
        let _guard = lock_env();
        env::remove_var("MIGRATOR_EXECUTION_MODE");

        assert_eq!(resolve_execution_mode()?, ExecutionMode::Record);
        Ok(())
    }

    #[test]
    fn execution_mode_reads_live_from_env() -> Result<()> {
        let _guard = lock_env();
        env::set_var("MIGRATOR_EXECUTION_MODE", "live");

        assert_eq!(resolve_execution_mode()?, ExecutionMode::Live);

        env::remove_var("MIGRATOR_EXECUTION_MODE");
        Ok(())
    }

    fn write_config_fixture(root: &std::path::Path) -> Result<PathBuf> {
        let path = root.join("migration.yaml");
        fs::write(
            &path,
            r#"
project:
  name: demo
runtime:
    max_parallel_tables: 2
resource_classes:
  small:
    max_parallel_tables: 2
    max_parallel_chunks: 1
mysql:
  dsn_env: MYSQL_DSN
postgres:
  dsn_env: POSTGRES_DSN
tables:
  users:
    source_table: users
    target_table: users
    mode: direct_copy
    resource_class: small
    columns:
      - { source: id, target: id, kind: direct }
"#,
        )?;
        Ok(path)
    }

        fn write_cdc_config_fixture(root: &std::path::Path) -> Result<PathBuf> {
                let path = root.join("migration.yaml");
                fs::write(
                        &path,
                        r#"
project:
    name: demo
runtime:
        max_parallel_tables: 2
resource_classes:
    small:
        max_parallel_tables: 2
        max_parallel_chunks: 1
mysql:
    dsn_env: MYSQL_DSN
postgres:
    dsn_env: POSTGRES_DSN
tables:
    users_apply:
        source_table: users
        target_table: users_target
        mode: cdc_apply
        resource_class: small
        columns:
            - { source: id, target: id, kind: direct }
    audit:
        source_table: audit_log
        target_table: audit_log
        mode: direct_copy
        resource_class: small
        columns:
            - { source: id, target: id, kind: direct }
"#,
                )?;
                Ok(path)
        }

        fn write_named_source_fixture(root: &std::path::Path) -> Result<PathBuf> {
                let path = root.join("migration.yaml");
                fs::write(
                        &path,
                        r#"
project:
    name: demo
runtime:
    max_parallel_tables: 2
resource_classes:
    medium:
        max_parallel_tables: 2
        max_parallel_chunks: 2
tables:
    users:
        source_table: users
        target_table: users
        mysql_source: archive
        mode: parent_with_mapping
        resource_class: medium
        primary_key:
            source: id_user
            target: id
        mapping:
            table: migration.map_user
            old_column: old_id_user
            new_column: new_user_id
        chunk:
            type: id_range
            column: id_user
            size: 100
        columns:
            - { source: id_user, target: id, kind: primary_key_mapping }
"#,
        )?;
        Ok(path)
    }

    fn unique_temp_dir(prefix: &str) -> Result<PathBuf> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        let path = std::env::temp_dir().join(format!("{prefix}-{nanos}"));
        fs::create_dir(&path)?;
        Ok(path)
    }
}