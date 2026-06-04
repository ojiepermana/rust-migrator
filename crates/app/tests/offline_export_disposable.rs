use std::error::Error;
use std::io::{Error as IoError, ErrorKind};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use migrator_app::{App, AppCommand, AppContext};
use mysql::{prelude::Queryable, Opts, Pool};

const MYSQL_ENV: &str = "APP_OFFLINE_EXPORT_MYSQL_DSN";
const POSTGRES_ENV: &str = "APP_OFFLINE_EXPORT_POSTGRES_DSN";
const FIXTURE_CONFIG: &str = r#"
project: { name: offline_disposable }
runtime: { max_parallel_tables: 1 }
mysql:
  dsn_env: APP_OFFLINE_EXPORT_MYSQL_DSN
postgres:
  dsn_env: APP_OFFLINE_EXPORT_POSTGRES_DSN
resource_classes:
  small: { max_parallel_tables: 1, max_parallel_chunks: 1 }
tables:
  users:
    source_table: users
    target_table: users
    mode: direct_copy
    resource_class: small
    chunk: { type: id_range, column: id_user, size: 2 }
    columns:
      - { source: id_user, target: id, kind: direct }
      - { source: name, target: name, kind: direct }
"#;

#[tokio::test]
async fn export_and_import_use_disposable_mysql_bundle() -> Result<(), Box<dyn Error>> {
    if !docker_available() {
        eprintln!("skipping app offline export integration test because docker is unavailable");
        return Ok(());
    }

    let mysql_container = DisposableContainer::run(
        "mysql:8.4",
        &[
            ("MYSQL_ROOT_PASSWORD", "password"),
            ("MYSQL_DATABASE", "migrator_offline"),
        ],
    )?;
    let mysql_dsn = format!(
        "mysql://root:password@127.0.0.1:{}/migrator_offline",
        mysql_container.host_port(3306)?
    );

    wait_for_mysql(&mysql_dsn)?;
    seed_mysql_source(&mysql_dsn)?;

    let _mysql_env = EnvVarGuard::set(MYSQL_ENV, &mysql_dsn);
    let _postgres_env = EnvVarGuard::set(POSTGRES_ENV, "postgres://placeholder");

    let root = TestDir::new("migrator-app-offline-export")?;
    let config_path = root.path().join("migration.yaml");
    std::fs::write(&config_path, FIXTURE_CONFIG)?;
    let export_dir = root.path().join("export");

    let app = App;
    let export_output = app
        .run(
            AppContext {
                config_path: config_path.clone(),
                connections_path: None,
            },
            AppCommand::Export {
                export_dir: export_dir.clone(),
            },
        )
        .await?;
    let import_output = app
        .run(
            AppContext {
                config_path,
                connections_path: None,
            },
            AppCommand::Import {
                export_dir: export_dir.clone(),
            },
        )
        .await?;

    assert!(export_output.contains("export:"));
    assert!(export_output.contains("chunks=2"));
    assert!(export_output.contains("files=2"));
    assert!(export_output.contains("rows=3"));
    assert!(export_dir.join("manifest.yaml").exists());
    assert_eq!(std::fs::read_dir(export_dir.join("chunks").join("users"))?.count(), 2);

    assert!(import_output.contains("import:"));
    assert!(import_output.contains("verified_files=2"));
    assert!(import_output.contains("verified_rows=3"));
    assert!(import_output.contains("manifest_project=offline_disposable"));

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

fn seed_mysql_source(dsn: &str) -> Result<(), Box<dyn Error>> {
    let pool = Pool::new(Opts::from_url(dsn)?)?;
    let mut conn = pool.get_conn()?;
    for statement in [
        "DROP TABLE IF EXISTS users",
        "CREATE TABLE users (id_user BIGINT PRIMARY KEY, name VARCHAR(255) NOT NULL)",
        "INSERT INTO users (id_user, name) VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Cara')",
    ] {
        conn.query_drop(statement)?;
    }
    Ok(())
}
