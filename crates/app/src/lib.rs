//! Application boundary for the migrator CLI.

use std::collections::BTreeSet;
use std::env;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use migrator_config::{load_config_no_validate, load_connection_file, validate_config, MigrationConfig, TableConfig};
use migrator_engine::{
    repository_path as jobs_repository_path, EngineStatusReport, ExecutionMode, MigrationEngine,
    PreparationReport, RunReport,
};
use migrator_planner::{build_plan, ExecutionPlan};

#[derive(Debug, Clone)]
pub struct AppContext {
    pub config_path: PathBuf,
    pub connections_path: Option<PathBuf>,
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
                let report = migration_engine(&context, &loaded.config)?.prepare(&loaded.config, &plan)?;
                Ok(render_prepare_summary(&loaded.config, &report))
            }
            AppCommand::Run => {
                let loaded = self.load_config(&context)?;
                let plan = build_plan(&loaded.config);
                let report = migration_engine(&context, &loaded.config)?.run(&loaded.config, &plan)?;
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
                let report = migration_engine(&context, &loaded.config)?
                    .run_table(&loaded.config, &plan, &table)?;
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
                let report = migration_engine(&context, &loaded.config)?.resume(&loaded.config, &plan)?;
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
                let report = migration_engine(&context, &loaded.config)?.status(&loaded.config, &plan)?;
                Ok(render_status_summary(&loaded.config, watch, &report))
            }
            AppCommand::Export { export_dir } => {
                let loaded = self.load_config(&context)?;
                Ok(format!(
                    "export scaffold: project={} tables={} export_dir={}",
                    project_name(&loaded.config),
                    loaded.config.tables.len(),
                    export_dir.display()
                ))
            }
            AppCommand::Import { export_dir } => {
                let loaded = self.load_config(&context)?;
                Ok(format!(
                    "import scaffold: project={} tables={} export_dir={}",
                    project_name(&loaded.config),
                    loaded.config.tables.len(),
                    export_dir.display()
                ))
            }
            AppCommand::Cdc { events } => {
                let loaded = self.load_config(&context)?;
                Ok(format!(
                    "cdc scaffold: project={} tables={} events={}",
                    project_name(&loaded.config),
                    loaded.config.tables.len(),
                    events.display()
                ))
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
        "status: mode={} project={} repo={} done_tables={} ready_tables={} resumable_tables={}",
        mode,
        project_name(config),
        report.repository_path.display(),
        report.snapshot.done_tables,
        report.snapshot.ready_tables.len(),
        report.snapshot.resumable_tables.len()
    )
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

fn migration_engine(context: &AppContext, config: &MigrationConfig) -> Result<MigrationEngine> {
    Ok(MigrationEngine::new_with_mode(
        jobs_repository_path(&context.config_path, project_name(config)),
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
    use std::sync::{Mutex, OnceLock};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn env_lock() -> &'static Mutex<()> {
        static ENV_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        ENV_LOCK.get_or_init(|| Mutex::new(()))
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
    async fn plan_uses_auto_detected_connection_file() -> Result<()> {
        let _guard = env_lock().lock().expect("env lock");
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

    #[test]
    fn dotenv_parser_keeps_existing_env_and_handles_quotes() {
        let _guard = env_lock().lock().expect("env lock");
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
        let _guard = env_lock().lock().expect("env lock");
        env::remove_var("MIGRATOR_EXECUTION_MODE");

        assert_eq!(resolve_execution_mode()?, ExecutionMode::Record);
        Ok(())
    }

    #[test]
    fn execution_mode_reads_live_from_env() -> Result<()> {
        let _guard = env_lock().lock().expect("env lock");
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