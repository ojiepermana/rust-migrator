use std::error::Error;
use std::io::{Error as IoError, ErrorKind};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use migrator_app::{App, AppCommand, AppContext};
use postgres::{Client, NoTls};

const MYSQL_ENV: &str = "APP_CDC_LIVE_MYSQL_DSN";
const POSTGRES_ENV: &str = "APP_CDC_LIVE_POSTGRES_DSN";
const FIXTURE_CONFIG: &str = r#"
project: { name: cdc_live_disposable }
runtime: { max_parallel_tables: 1 }
mysql:
  dsn_env: APP_CDC_LIVE_MYSQL_DSN
postgres:
  dsn_env: APP_CDC_LIVE_POSTGRES_DSN
resource_classes:
  small: { max_parallel_tables: 1, max_parallel_chunks: 1 }
tables:
  users_apply:
    source_table: users
    target_table: users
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
    mode: cdc_apply
    resource_class: small
    depends_on: [users_apply]
    primary_key: { source: id_transaction, target: id }
    mapping: { table: migration.map_transactions, old_column: old_id_transaction, new_column: new_transaction_id }
    cdc: { delete_policy: apply }
    foreign_keys:
      - { source_column: id_user, target_column: user_id, mapping_table: migration.map_users, mapping_old_column: old_id_user, mapping_new_column: new_user_id, nullable: false }
    columns:
      - { source: id_transaction, target: id, kind: primary_key_mapping }
      - { source: amount, target: amount, kind: direct, target_type: INTEGER }
"#;

#[tokio::test(flavor = "current_thread")]
async fn live_cdc_replay_is_idempotent_for_target_mapping_and_fk() -> Result<(), Box<dyn Error>> {
    let _env_lock = env_lock().lock().expect("env lock poisoned");
    if !docker_available() {
        eprintln!("skipping app live CDC integration test because docker is unavailable");
        return Ok(());
    }

    let postgres_container = DisposableContainer::run(
        "postgres:17",
        &[
            ("POSTGRES_USER", "postgres"),
            ("POSTGRES_PASSWORD", "password"),
            ("POSTGRES_DB", "migrator_cdc"),
        ],
    )?;
    let postgres_dsn = format!(
        "postgres://postgres:password@127.0.0.1:{}/migrator_cdc",
        postgres_container.host_port(5432)?
    );

    wait_for_postgres(&postgres_dsn)?;
    seed_postgres_target(&postgres_dsn)?;

    let _mode = EnvVarGuard::set("MIGRATOR_EXECUTION_MODE", "live");
    let _mysql_env = EnvVarGuard::set(MYSQL_ENV, "mysql://placeholder");
    let _postgres_env = EnvVarGuard::set(POSTGRES_ENV, &postgres_dsn);

    let root = TestDir::new("migrator-app-cdc-live")?;
    let config_path = root.path().join("migration.yaml");
    let events_path = root.path().join("events.jsonl");
    std::fs::write(&config_path, FIXTURE_CONFIG)?;
    std::fs::write(
        &events_path,
        concat!(
            "{\"table\":\"users\",\"kind\":\"insert\",\"source_key\":\"1\",\"payload\":{\"id_user\":1,\"name\":\"Alice\"},\"mapping_aware\":true}\n",
            "{\"table\":\"users\",\"kind\":\"update\",\"source_key\":\"1\",\"payload\":{\"id_user\":1,\"name\":\"Alicia\"},\"mapping_aware\":true}\n",
            "{\"table\":\"users\",\"kind\":\"insert\",\"source_key\":\"2\",\"payload\":{\"id_user\":2,\"name\":\"Bob\"},\"mapping_aware\":true}\n",
            "{\"table\":\"transactions\",\"kind\":\"insert\",\"source_key\":\"900\",\"payload\":{\"id_transaction\":900,\"id_user\":1,\"amount\":50},\"mapping_aware\":true}\n",
            "{\"table\":\"transactions\",\"kind\":\"update\",\"source_key\":\"900\",\"payload\":{\"id_transaction\":900,\"id_user\":1,\"amount\":75},\"mapping_aware\":true}\n"
        ),
    )?;

    let app = App;
    let first_output = app
        .run(
            AppContext {
                config_path: config_path.clone(),
                connections_path: None,
            },
            AppCommand::Cdc {
                events: events_path.clone(),
            },
        )
        .await?;

    assert!(first_output.contains("mode=live"));
    assert!(first_output.contains("replay_tables=2"));
    assert!(first_output.contains("replay_ops=3"));
    assert!(first_output.contains("deduplicated=2"));
    assert!(first_output.contains("applied_tables=2"));
    assert!(first_output.contains("applied_ops=3"));
    assert!(first_output.contains("repository="));
    assert!(first_output.contains("status=done=2"));

    let mut client = Client::connect(&postgres_dsn, NoTls)?;
    let first_rows = replayed_user_rows(&mut client)?;
    let first_transactions = replayed_transaction_rows(&mut client)?;
    let first_repository = extract_field(&first_output, "repository=")?;
    assert!(Path::new(&first_repository).exists());

    let second_output = app
        .run(
            AppContext {
                config_path,
                connections_path: None,
            },
            AppCommand::Cdc { events: events_path },
        )
        .await?;

    assert!(second_output.contains("mode=live"));
    assert!(second_output.contains("applied_ops=3"));

    let second_rows = replayed_user_rows(&mut client)?;
    let second_transactions = replayed_transaction_rows(&mut client)?;
    let second_repository = extract_field(&second_output, "repository=")?;

    assert_eq!(first_rows, second_rows);
    assert_eq!(first_transactions, second_transactions);
    assert_eq!(first_repository, second_repository);
    assert_eq!(second_rows.len(), 2);
    assert_eq!(second_rows[0].0, "1");
    assert_eq!(second_rows[0].2, "Alicia");
    assert_eq!(second_rows[1].0, "2");
    assert_eq!(second_rows[1].2, "Bob");
    assert_eq!(second_transactions.len(), 1);
    assert_eq!(second_transactions[0].0, "900");
    assert_eq!(second_transactions[0].2, second_rows[0].1);
    assert_ne!(second_transactions[0].2, "1");
    assert_eq!(second_transactions[0].3, 75);

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn live_cdc_delete_policy_apply_removes_child_rows_idempotently() -> Result<(), Box<dyn Error>> {
    let _env_lock = env_lock().lock().expect("env lock poisoned");
    if !docker_available() {
        eprintln!("skipping app live CDC integration test because docker is unavailable");
        return Ok(());
    }

    let postgres_container = DisposableContainer::run(
        "postgres:17",
        &[
            ("POSTGRES_USER", "postgres"),
            ("POSTGRES_PASSWORD", "password"),
            ("POSTGRES_DB", "migrator_cdc"),
        ],
    )?;
    let postgres_dsn = format!(
        "postgres://postgres:password@127.0.0.1:{}/migrator_cdc",
        postgres_container.host_port(5432)?
    );

    wait_for_postgres(&postgres_dsn)?;
    seed_postgres_target(&postgres_dsn)?;

    let _mode = EnvVarGuard::set("MIGRATOR_EXECUTION_MODE", "live");
    let _mysql_env = EnvVarGuard::set(MYSQL_ENV, "mysql://placeholder");
    let _postgres_env = EnvVarGuard::set(POSTGRES_ENV, &postgres_dsn);

    let root = TestDir::new("migrator-app-cdc-delete")?;
    let config_path = root.path().join("migration.yaml");
    let seed_events_path = root.path().join("seed-events.jsonl");
    let delete_events_path = root.path().join("delete-events.jsonl");
    std::fs::write(&config_path, FIXTURE_CONFIG)?;
    std::fs::write(
        &seed_events_path,
        concat!(
            "{\"table\":\"users\",\"kind\":\"insert\",\"source_key\":\"1\",\"payload\":{\"id_user\":1,\"name\":\"Alice\"},\"mapping_aware\":true}\n",
            "{\"table\":\"transactions\",\"kind\":\"insert\",\"source_key\":\"900\",\"payload\":{\"id_transaction\":900,\"id_user\":1,\"amount\":10},\"mapping_aware\":true}\n"
        ),
    )?;
    std::fs::write(
        &delete_events_path,
        "{\"table\":\"transactions\",\"kind\":\"delete\",\"source_key\":\"900\",\"payload\":{},\"mapping_aware\":true}\n",
    )?;

    let app = App;
    app.run(
        AppContext {
            config_path: config_path.clone(),
            connections_path: None,
        },
        AppCommand::Cdc {
            events: seed_events_path,
        },
    )
    .await?;

    let delete_output = app
        .run(
            AppContext {
                config_path: config_path.clone(),
                connections_path: None,
            },
            AppCommand::Cdc {
                events: delete_events_path.clone(),
            },
        )
        .await?;

    assert!(delete_output.contains("mode=live"));
    assert!(delete_output.contains("replay_tables=1"));
    assert!(delete_output.contains("replay_ops=1"));
    assert!(delete_output.contains("blocked_deletes=0"));
    assert!(delete_output.contains("applied_tables=1"));
    assert!(delete_output.contains("applied_ops=1"));
    assert!(delete_output.contains("status=done=1"));

    let mut client = Client::connect(&postgres_dsn, NoTls)?;
    assert!(replayed_transaction_rows(&mut client)?.is_empty());
    assert_eq!(mapped_transaction_count(&mut client)?, 1);

    let repeat_output = app
        .run(
            AppContext {
                config_path,
                connections_path: None,
            },
            AppCommand::Cdc {
                events: delete_events_path,
            },
        )
        .await?;

    assert!(repeat_output.contains("blocked_deletes=0"));
    assert!(repeat_output.contains("applied_ops=1"));
    assert!(replayed_transaction_rows(&mut client)?.is_empty());

    Ok(())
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
        std::env::set_var(name, value);
        Self { name, previous }
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        if let Some(previous) = &self.previous {
            std::env::set_var(self.name, previous);
        } else {
            std::env::remove_var(self.name);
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

fn wait_for_postgres(dsn: &str) -> Result<(), Box<dyn Error>> {
    let deadline = Instant::now() + Duration::from_secs(90);
    let mut last_error = String::new();

    while Instant::now() < deadline {
        match Client::connect(dsn, NoTls) {
            Ok(mut client) => match client.batch_execute("SELECT 1") {
                Ok(()) => return Ok(()),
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

fn seed_postgres_target(dsn: &str) -> Result<(), Box<dyn Error>> {
    let mut client = Client::connect(dsn, NoTls)?;
    client.batch_execute(
        r#"
DROP SCHEMA IF EXISTS staging CASCADE;
DROP SCHEMA IF EXISTS migration CASCADE;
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
    user_id UUID NOT NULL REFERENCES public.users(id),
    amount INTEGER NOT NULL
);
"#,
    )?;
    Ok(())
}

fn replayed_user_rows(client: &mut Client) -> Result<Vec<(String, String, String)>, Box<dyn Error>> {
    let rows = client.query(
        r#"
SELECT old_id_user, new_user_id::text, u.name
FROM migration.map_users AS m
JOIN public.users AS u ON u.id = m.new_user_id
ORDER BY old_id_user
"#,
        &[],
    )?;

    Ok(rows
        .into_iter()
        .map(|row| {
            (
                row.get::<_, String>(0),
                row.get::<_, String>(1),
                row.get::<_, String>(2),
            )
        })
        .collect())
}

fn replayed_transaction_rows(client: &mut Client) -> Result<Vec<(String, String, String, i32)>, Box<dyn Error>> {
    let rows = client.query(
        r#"
SELECT m.old_id_transaction, m.new_transaction_id::text, t.user_id::text, t.amount
FROM migration.map_transactions AS m
JOIN public.transactions AS t ON t.id = m.new_transaction_id
ORDER BY old_id_transaction
"#,
        &[],
    )?;

    Ok(rows
        .into_iter()
        .map(|row| {
            (
                row.get::<_, String>(0),
                row.get::<_, String>(1),
                row.get::<_, String>(2),
                row.get::<_, i32>(3),
            )
        })
        .collect())
}

fn mapped_transaction_count(client: &mut Client) -> Result<i64, Box<dyn Error>> {
    let row = client.query_one("SELECT COUNT(*) FROM migration.map_transactions", &[])?;
    Ok(row.get::<_, i64>(0))
}

fn extract_field<'a>(output: &'a str, prefix: &str) -> Result<String, Box<dyn Error>> {
    output
        .split_whitespace()
        .find_map(|part| part.strip_prefix(prefix).map(ToOwned::to_owned))
        .ok_or_else(|| IoError::new(ErrorKind::InvalidData, format!("missing field `{prefix}` in `{output}`")).into())
}

fn env_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}