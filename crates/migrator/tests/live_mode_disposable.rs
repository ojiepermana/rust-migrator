use std::collections::BTreeMap;
use std::error::Error;
use std::io::{Error as IoError, ErrorKind};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use migrator_config::load_config_str;
use migrator_engine::{ExecutionMode, MigrationEngine};
use migrator_jobs::{FileJobsRepository, JobsRepository, Status};
use migrator_planner::build_plan;
use mysql::{prelude::Queryable, Opts, Pool};
use postgres::{Client, NoTls};

/// The live tests all drive the same shared databases, so they must run
/// sequentially even though cargo runs tests in a binary in parallel.
fn live_db_guard() -> MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

const MYSQL_ENV: &str = "LIVE_MODE_TEST_MYSQL_DSN";
const POSTGRES_ENV: &str = "LIVE_MODE_TEST_POSTGRES_DSN";
const FIXTURE_CONFIG: &str = r#"
project: { name: live_disposable }
runtime: { max_parallel_tables: 1 }
mysql:
  dsn_env: LIVE_MODE_TEST_MYSQL_DSN
postgres:
  dsn_env: LIVE_MODE_TEST_POSTGRES_DSN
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
    chunk: { type: id_range, column: id_user, size: 2 }
    columns:
      - { source: id_user, target: id, kind: primary_key_mapping }
      - { source: name, target: name, kind: direct }
  transactions:
    source_table: transactions
    target_table: transactions
    mysql_source: default
    mode: parent_with_mapping
    resource_class: small
    depends_on: [users]
    primary_key: { source: id_transaction, target: id }
    mapping: { table: migration.map_transactions, old_column: old_id_transaction, new_column: new_transaction_id }
    chunk: { type: date_range, column: transaction_date, unit: day }
    foreign_keys:
      - { source_column: id_user, target_column: user_id, mapping_table: migration.map_users, mapping_old_column: old_id_user, mapping_new_column: new_user_id, nullable: false }
    columns:
      - { source: id_transaction, target: id, kind: primary_key_mapping }
      - { source: transaction_date, target: transaction_date, kind: direct, target_type: DATE }
      - { source: amount, target: amount, kind: expression, target_type: NUMERIC, expression: 'ROUND({source})::integer' }
  transaction_items:
    source_table: transaction_items
    target_table: transaction_items
    mysql_source: default
    mode: detail_with_mapping
    resource_class: small
    depends_on: [transactions]
    primary_key: { source: id_transaction_item, target: id }
    mapping: { table: migration.map_transaction_items, old_column: old_id_transaction_item, new_column: new_transaction_item_id }
    chunk:
      type: parent_date_range
      parent_table: transactions
      parent_date_column: transaction_date
      parent_join_column: id_transaction
      unit: day
    foreign_keys:
      - { source_column: id_transaction, target_column: transaction_id, mapping_table: migration.map_transactions, mapping_old_column: old_id_transaction, mapping_new_column: new_transaction_id, nullable: false }
    columns:
      - { source: id_transaction_item, target: id, kind: primary_key_mapping }
      - { source: sku, target: sku, kind: direct }
      - { source: qty, target: qty, kind: direct, target_type: INTEGER }
"#;

#[test]
fn live_mode_runs_with_disposable_mysql_and_postgres() -> Result<(), Box<dyn Error>> {
    let _serial = live_db_guard();
    let Some(databases) = LiveDatabases::resolve()? else {
        eprintln!(
            "skipping live integration test: set {MYSQL_ENV} and {POSTGRES_ENV} to running databases, or make docker available"
        );
        return Ok(());
    };
    let mysql_dsn = databases.mysql_dsn.clone();
    let postgres_dsn = databases.postgres_dsn.clone();

    wait_for_mysql(&mysql_dsn)?;
    wait_for_postgres(&postgres_dsn)?;
    seed_mysql_source(&mysql_dsn)?;
    seed_postgres_target(&postgres_dsn)?;

    let _mysql_env = EnvVarGuard::set(MYSQL_ENV, &mysql_dsn);
    let _postgres_env = EnvVarGuard::set(POSTGRES_ENV, &postgres_dsn);

    let config = load_config_str(FIXTURE_CONFIG)?;
    let plan = build_plan(&config);
    let test_dir = TestDir::new("migrator-engine-live-disposable")?;
    let engine = MigrationEngine::new_with_mode(test_dir.path().join("jobs.yaml"), ExecutionMode::Live);

    let prepare = engine.prepare(&config, &plan)?;
    let chunk_counts = prepare
        .tables
        .iter()
        .map(|table| (table.table.as_str(), table.chunks))
        .collect::<BTreeMap<_, _>>();

    assert_eq!(prepare.bootstrap.operations.len(), 6);
    assert_eq!(chunk_counts.get("users"), Some(&2));
    assert_eq!(chunk_counts.get("transactions"), Some(&3));
    assert_eq!(chunk_counts.get("transaction_items"), Some(&3));
    assert_eq!(prepare.snapshot.ready_tables, vec!["users".to_string()]);

    let report = engine.run(&config, &plan)?;
    let execution_log = std::fs::read_to_string(&report.execution_log_path)?;

    assert_eq!(report.execution_mode, ExecutionMode::Live);
    assert_eq!(
        report.executed_tables,
        vec![
            "users".to_string(),
            "transactions".to_string(),
            "transaction_items".to_string(),
        ]
    );
    assert_eq!(report.executed_chunks, 8);
    assert_eq!(report.snapshot.done_tables, 3);
    assert!(execution_log.contains("mode=live phase=prepare table=bootstrap"));
    assert!(execution_log.contains("chunk=users:default:id_range:column=id_user:start=1:end=3:size=2"));
    assert!(execution_log.contains("chunk=transactions:default:date_range:start=2024-01-02:end=2024-01-03:size=1:unit=day"));
    assert!(execution_log.contains("chunk=transaction_items:default:parent_date_range:parent_start=2024-01-03:parent_end=2024-01-04:size=1:unit=day"));
    assert!(execution_log.contains("ROUND(staging.\"amount\")::integer"));

    let mut client = Client::connect(&postgres_dsn, NoTls)?;
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM public.users")?, 3);
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM public.transactions")?, 3);
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM public.transaction_items")?, 4);
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM migration.map_users")?, 3);
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM migration.map_transactions")?, 3);
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM migration.map_transaction_items")?, 4);
    assert_eq!(
        scalar_i64(
            &mut client,
            "SELECT count(*) FROM migration.validation_report WHERE status = 'pass'"
        )?,
        12
    );
    assert_eq!(
        scalar_i64(
            &mut client,
            "SELECT count(*) FROM migration.validation_report WHERE check_name = 'aggregate.sum.qty' AND status = 'pass'"
        )?,
        1
    );
    assert_eq!(
        scalar_i64(
            &mut client,
            "SELECT count(*) FROM migration.validation_report WHERE check_name = 'orphan_check.transaction_id' AND status = 'pass'"
        )?,
        1
    );
    assert_eq!(
        scalar_i64(
            &mut client,
            "SELECT count(*) FROM public.transactions AS t JOIN public.users AS u ON u.id = t.user_id"
        )?,
        3
    );
    assert_eq!(
        scalar_i64(
            &mut client,
            "SELECT count(*) FROM public.transaction_items AS ti JOIN public.transactions AS t ON t.id = ti.transaction_id"
        )?,
        4
    );

    let amounts = client
        .query(
            "SELECT amount FROM public.transactions ORDER BY transaction_date, amount",
            &[],
        )?
        .into_iter()
        .map(|row| row.get::<_, i32>(0))
        .collect::<Vec<_>>();
    assert_eq!(amounts, vec![10, 21, 30]);

    // Idempotency / retry-safety gate (checklist L99, L126, L229, L250): running
    // the whole pipeline again with a *fresh* checkpoint against the already
    // migrated target must not duplicate rows or remap any id. The mapping upsert
    // reuses existing mappings and the final load uses ON CONFLICT DO NOTHING.
    let user_uuids_before = mapped_user_uuids(&mut client)?;

    let rerun_engine =
        MigrationEngine::new_with_mode(test_dir.path().join("jobs-rerun.yaml"), ExecutionMode::Live);
    let rerun_prepare = rerun_engine.prepare(&config, &plan)?;
    assert_eq!(rerun_prepare.snapshot.done_tables, 0); // fresh checkpoint sees nothing done
    let rerun = rerun_engine.run(&config, &plan)?;
    assert_eq!(rerun.snapshot.done_tables, 3);

    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM public.users")?, 3);
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM public.transactions")?, 3);
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM public.transaction_items")?, 4);
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM migration.map_users")?, 3);
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM migration.map_transactions")?, 3);
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM migration.map_transaction_items")?, 4);

    let user_uuids_after = mapped_user_uuids(&mut client)?;
    assert_eq!(
        user_uuids_before, user_uuids_after,
        "re-running must reuse existing mappings, never remap to new UUIDs"
    );

    Ok(())
}

/// Old user id -> new UUID pairs from the mapping table, used to prove that a
/// rerun reuses the same mapping instead of generating a fresh UUID.
fn mapped_user_uuids(client: &mut Client) -> Result<Vec<(String, String)>, Box<dyn Error>> {
    Ok(client
        .query(
            "SELECT old_id_user::text, new_user_id::text FROM migration.map_users ORDER BY old_id_user",
            &[],
        )?
        .into_iter()
        .map(|row| (row.get::<_, String>(0), row.get::<_, String>(1)))
        .collect())
}

/// Validator gate + recoverability (checklist L150, L226, L228, L249): an
/// orphan source row (FK to a non-existent parent) must make the table fail
/// validation and persist a `fail` row in the report; and after an injected
/// failure, `resume` must finish the run without duplicating target rows.
#[test]
fn live_mode_orphan_fails_then_resume_recovers() -> Result<(), Box<dyn Error>> {
    let _serial = live_db_guard();
    let Some(databases) = LiveDatabases::resolve()? else {
        eprintln!("skipping live failure-mode test: no databases available");
        return Ok(());
    };
    let mysql_dsn = databases.mysql_dsn.clone();
    let postgres_dsn = databases.postgres_dsn.clone();
    wait_for_mysql(&mysql_dsn)?;
    wait_for_postgres(&postgres_dsn)?;
    let _mysql_env = EnvVarGuard::set(MYSQL_ENV, &mysql_dsn);
    let _postgres_env = EnvVarGuard::set(POSTGRES_ENV, &postgres_dsn);

    let config = load_config_str(FIXTURE_CONFIG)?;
    let plan = build_plan(&config);
    let mut client = Client::connect(&postgres_dsn, NoTls)?;

    // --- Orphan fixture: an extra transaction whose user is missing. The
    // required-FK INNER JOIN drops it, so source(4) != target(3) and the count
    // check must fail the table.
    seed_mysql_source(&mysql_dsn)?;
    {
        let pool = Pool::new(Opts::from_url(&mysql_dsn)?)?;
        let mut conn = pool.get_conn()?;
        conn.query_drop(
            "INSERT INTO transactions (id_transaction, id_user, transaction_date, amount) VALUES (13, 999, '2024-01-03', 9.0)",
        )?;
    }
    seed_postgres_target(&postgres_dsn)?;

    let orphan_dir = TestDir::new("migrator-live-orphan")?;
    let orphan_engine =
        MigrationEngine::new_with_mode(orphan_dir.path().join("jobs.yaml"), ExecutionMode::Live);
    let orphan_result = orphan_engine.run(&config, &plan);
    assert!(orphan_result.is_err(), "orphan fixture must fail the run");
    let orphan_error = orphan_result.err().expect("error").to_string();
    assert!(
        orphan_error.contains("transactions"),
        "failure should be attributed to transactions: {orphan_error}"
    );
    assert!(
        scalar_i64(
            &mut client,
            "SELECT count(*) FROM migration.validation_report WHERE table_name = 'transactions' AND status = 'fail'"
        )? >= 1,
        "a fail row must be persisted for the orphaned table"
    );
    // The orphan row was dropped, never written with a NULL/old FK.
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM public.transactions")?, 3);

    // --- Resume after an injected failure on clean data: rerun only the
    // incomplete table and never duplicate target rows.
    seed_mysql_source(&mysql_dsn)?;
    seed_postgres_target(&postgres_dsn)?;
    let resume_dir = TestDir::new("migrator-live-resume")?;
    let repository_path = resume_dir.path().join("jobs.yaml");
    let resume_engine = MigrationEngine::new_with_mode(&repository_path, ExecutionMode::Live);
    let first = resume_engine.run(&config, &plan)?;
    assert_eq!(first.snapshot.done_tables, 3);
    let tx_after_first = scalar_i64(&mut client, "SELECT count(*) FROM public.transactions")?;
    assert_eq!(tx_after_first, 3);

    // Inject a failure: force `transactions` (and its chunks) back to retryable.
    let repository = FileJobsRepository::new(&repository_path);
    let mut run = repository.load()?;
    if let Some(job) = run.tables.get_mut("transactions") {
        job.status = Status::FailedRetryable;
        job.last_error = Some("injected".to_string());
        for chunk in job.chunks.values_mut() {
            chunk.status = Status::FailedRetryable;
        }
    }
    repository.save(&run)?;

    let resumed = resume_engine.resume(&config, &plan)?;
    assert_eq!(resumed.snapshot.done_tables, 3);
    assert!(resumed.executed_tables.contains(&"transactions".to_string()));
    // No duplication after re-processing the failed table.
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM public.transactions")?, 3);
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM public.transaction_items")?, 4);
    assert_eq!(scalar_i64(&mut client, "SELECT count(*) FROM migration.map_transactions")?, 3);

    Ok(())
}

/// Resolved source/target databases for the live integration test, plus any
/// disposable containers whose lifetime must outlive the test body.
struct LiveDatabases {
    mysql_dsn: String,
    postgres_dsn: String,
    _containers: Vec<DisposableContainer>,
}

impl LiveDatabases {
    /// Prefer already-running databases supplied via env DSNs (no Docker
    /// needed); otherwise fall back to disposable Docker containers; otherwise
    /// signal a skip.
    fn resolve() -> Result<Option<Self>, Box<dyn Error>> {
        if let (Ok(mysql_dsn), Ok(postgres_dsn)) =
            (std::env::var(MYSQL_ENV), std::env::var(POSTGRES_ENV))
        {
            if !mysql_dsn.trim().is_empty() && !postgres_dsn.trim().is_empty() {
                return Ok(Some(Self {
                    mysql_dsn,
                    postgres_dsn,
                    _containers: Vec::new(),
                }));
            }
        }

        if !docker_available() {
            return Ok(None);
        }

        let mysql_container = DisposableContainer::run(
            "mysql:8.4",
            &[
                ("MYSQL_ROOT_PASSWORD", "password"),
                ("MYSQL_DATABASE", "migrator_live"),
            ],
        )?;
        let postgres_container = DisposableContainer::run(
            "postgres:16-alpine",
            &[
                ("POSTGRES_USER", "postgres"),
                ("POSTGRES_PASSWORD", "password"),
                ("POSTGRES_DB", "migrator_live"),
            ],
        )?;
        let mysql_dsn = format!(
            "mysql://root:password@127.0.0.1:{}/migrator_live",
            mysql_container.host_port(3306)?
        );
        let postgres_dsn = format!(
            "postgres://postgres:password@127.0.0.1:{}/migrator_live?sslmode=disable",
            postgres_container.host_port(5432)?
        );
        Ok(Some(Self {
            mysql_dsn,
            postgres_dsn,
            _containers: vec![mysql_container, postgres_container],
        }))
    }
}

#[derive(Debug)]
struct DisposableContainer {
    id: String,
}

impl DisposableContainer {
    fn run(image: &str, envs: &[(&str, &str)]) -> Result<Self, Box<dyn Error>> {
        let mut command = Command::new("docker");
        command.arg("run").arg("-d").arg("-P");
        for (key, value) in envs {
            command.arg("-e").arg(format!("{key}={value}"));
        }
        command.arg(image);

        let id = run_command(&mut command)?;
        Ok(Self { id })
    }

    fn host_port(&self, container_port: u16) -> Result<u16, Box<dyn Error>> {
        let template = format!(
            "{{{{(index (index .NetworkSettings.Ports \"{container_port}/tcp\") 0).HostPort}}}}"
        );
        let mut command = Command::new("docker");
        command
            .arg("inspect")
            .arg("--format")
            .arg(template)
            .arg(&self.id);

        let output = run_command(&mut command)?;
        output.parse::<u16>().map_err(|source| {
            IoError::new(
                ErrorKind::InvalidData,
                format!("invalid docker host port `{output}` for {}: {source}", self.id),
            )
            .into()
        })
    }
}

impl Drop for DisposableContainer {
    fn drop(&mut self) {
        let _ = Command::new("docker").arg("rm").arg("-f").arg(&self.id).output();
    }
}

#[derive(Debug)]
struct EnvVarGuard {
    name: &'static str,
    previous: Option<String>,
}

impl EnvVarGuard {
    fn set(name: &'static str, value: &str) -> Self {
        let previous = std::env::var(name).ok();
        set_env(name, value);
        Self { name, previous }
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        if let Some(previous) = &self.previous {
            set_env(self.name, previous);
        } else {
            remove_env(self.name);
        }
    }
}

#[derive(Debug)]
struct TestDir {
    path: PathBuf,
}

impl TestDir {
    fn new(prefix: &str) -> Result<Self, Box<dyn Error>> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        let path = std::env::temp_dir().join(format!("{prefix}-{nanos}"));
        std::fs::create_dir(&path)?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn docker_available() -> bool {
    Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
}

fn run_command(command: &mut Command) -> Result<String, Box<dyn Error>> {
    let output = command.output()?;
    if output.status.success() {
        return Ok(String::from_utf8(output.stdout)?.trim().to_string());
    }

    let stderr = String::from_utf8_lossy(&output.stderr);
    Err(IoError::other(stderr.trim().to_string()).into())
}

fn wait_for_mysql(dsn: &str) -> Result<(), Box<dyn Error>> {
    let deadline = Instant::now() + Duration::from_secs(90);
    let mut last_error = String::new();

    while Instant::now() < deadline {
        match Pool::new(Opts::from_url(dsn)?) {
            Ok(pool) => match pool.get_conn() {
                Ok(mut conn) => match conn.query_drop("SELECT 1") {
                    Ok(()) => return Ok(()),
                    Err(source) => last_error = source.to_string(),
                },
                Err(source) => last_error = source.to_string(),
            },
            Err(source) => last_error = source.to_string(),
        }
        thread::sleep(Duration::from_millis(500));
    }

    Err(IoError::new(
        ErrorKind::TimedOut,
        format!("mysql did not become ready: {last_error}"),
    )
    .into())
}

fn wait_for_postgres(dsn: &str) -> Result<(), Box<dyn Error>> {
    let deadline = Instant::now() + Duration::from_secs(90);
    let mut last_error = String::new();

    while Instant::now() < deadline {
        match Client::connect(dsn, NoTls) {
            Ok(mut client) => match client.simple_query("SELECT 1") {
                Ok(_) => return Ok(()),
                Err(source) => last_error = source.to_string(),
            },
            Err(source) => last_error = source.to_string(),
        }
        thread::sleep(Duration::from_millis(500));
    }

    Err(IoError::new(
        ErrorKind::TimedOut,
        format!("postgres did not become ready: {last_error}"),
    )
    .into())
}

fn seed_mysql_source(dsn: &str) -> Result<(), Box<dyn Error>> {
    let pool = Pool::new(Opts::from_url(dsn)?)?;
    let mut conn = pool.get_conn()?;
    for statement in [
        "DROP TABLE IF EXISTS transaction_items",
        "DROP TABLE IF EXISTS transactions",
        "DROP TABLE IF EXISTS users",
        "CREATE TABLE users (id_user BIGINT PRIMARY KEY, name VARCHAR(255) NOT NULL)",
        "CREATE TABLE transactions (id_transaction BIGINT PRIMARY KEY, id_user BIGINT NOT NULL, transaction_date DATE NOT NULL, amount DECIMAL(10,2) NOT NULL)",
        "CREATE TABLE transaction_items (id_transaction_item BIGINT PRIMARY KEY, id_transaction BIGINT NOT NULL, sku VARCHAR(64) NOT NULL, qty INT NOT NULL)",
        "INSERT INTO users (id_user, name) VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Cara')",
        "INSERT INTO transactions (id_transaction, id_user, transaction_date, amount) VALUES (10, 1, '2024-01-01', 10.2), (11, 1, '2024-01-02', 20.6), (12, 2, '2024-01-03', 30.0)",
        "INSERT INTO transaction_items (id_transaction_item, id_transaction, sku, qty) VALUES (100, 10, 'SKU-A', 1), (101, 10, 'SKU-B', 2), (102, 11, 'SKU-C', 3), (103, 12, 'SKU-D', 4)",
    ] {
        conn.query_drop(statement)?;
    }
    Ok(())
}

fn seed_postgres_target(dsn: &str) -> Result<(), Box<dyn Error>> {
    let mut client = Client::connect(dsn, NoTls)?;
    client.batch_execute(
        r#"
DROP SCHEMA IF EXISTS staging CASCADE;
DROP SCHEMA IF EXISTS migration CASCADE;
DROP TABLE IF EXISTS public.transaction_items;
DROP TABLE IF EXISTS public.transactions;
DROP TABLE IF EXISTS public.users;
CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE OR REPLACE FUNCTION uuidv7() RETURNS uuid LANGUAGE sql AS $$ SELECT gen_random_uuid() $$;
CREATE TABLE public.users (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL
);
CREATE TABLE public.transactions (
    id UUID PRIMARY KEY,
    transaction_date DATE NOT NULL,
    amount INTEGER NOT NULL,
    user_id UUID NOT NULL REFERENCES public.users (id)
);
CREATE TABLE public.transaction_items (
    id UUID PRIMARY KEY,
    sku TEXT NOT NULL,
    qty INTEGER NOT NULL,
    transaction_id UUID NOT NULL REFERENCES public.transactions (id)
);
"#,
    )?;
    Ok(())
}

fn scalar_i64(client: &mut Client, sql: &str) -> Result<i64, Box<dyn Error>> {
    let row = client.query_one(sql, &[])?;
    Ok(row.get::<_, i64>(0))
}

fn set_env(name: &str, value: &str) {
    #[allow(unused_unsafe)]
    unsafe {
        std::env::set_var(name, value);
    }
}

fn remove_env(name: &str) {
    #[allow(unused_unsafe)]
    unsafe {
        std::env::remove_var(name);
    }
}