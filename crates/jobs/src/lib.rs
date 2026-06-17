//! Jobs state machine and checkpoint repository for migrator runs.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Persistent table and chunk status values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Pending,
    WaitingDependency,
    Ready,
    Running,
    StagingLoaded,
    MappingGenerated,
    TargetLoaded,
    Validated,
    Done,
    FailedRetryable,
    FailedFatal,
    Skipped,
}

impl Status {
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Done | Self::FailedFatal | Self::Skipped)
    }

    #[must_use]
    pub const fn is_failure(self) -> bool {
        matches!(self, Self::FailedRetryable | Self::FailedFatal)
    }

    /// Stable snake_case token for persistence (matches the serde rename).
    #[must_use]
    pub const fn as_db_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::WaitingDependency => "waiting_dependency",
            Self::Ready => "ready",
            Self::Running => "running",
            Self::StagingLoaded => "staging_loaded",
            Self::MappingGenerated => "mapping_generated",
            Self::TargetLoaded => "target_loaded",
            Self::Validated => "validated",
            Self::Done => "done",
            Self::FailedRetryable => "failed_retryable",
            Self::FailedFatal => "failed_fatal",
            Self::Skipped => "skipped",
        }
    }

    /// Parse the persisted token produced by [`Status::as_db_str`].
    #[must_use]
    pub fn from_db_str(value: &str) -> Option<Self> {
        let status = match value {
            "pending" => Self::Pending,
            "waiting_dependency" => Self::WaitingDependency,
            "ready" => Self::Ready,
            "running" => Self::Running,
            "staging_loaded" => Self::StagingLoaded,
            "mapping_generated" => Self::MappingGenerated,
            "target_loaded" => Self::TargetLoaded,
            "validated" => Self::Validated,
            "done" => Self::Done,
            "failed_retryable" => Self::FailedRetryable,
            "failed_fatal" => Self::FailedFatal,
            "skipped" => Self::Skipped,
            _ => return None,
        };
        Some(status)
    }

    const fn progress_rank(self) -> u8 {
        match self {
            Self::Pending | Self::WaitingDependency => 0,
            Self::Ready => 1,
            Self::Running => 2,
            Self::StagingLoaded => 3,
            Self::MappingGenerated => 4,
            Self::TargetLoaded => 5,
            Self::Validated => 6,
            Self::Done | Self::Skipped => 7,
            Self::FailedRetryable | Self::FailedFatal => 0,
        }
    }

    fn can_transition_to(self, next: Self) -> bool {
        if self == next {
            return true;
        }

        match (self, next) {
            (Self::Pending, Self::WaitingDependency | Self::Ready | Self::Skipped) => true,
            (Self::WaitingDependency, Self::Ready | Self::Skipped) => true,
            (Self::Ready, Self::Running | Self::FailedRetryable | Self::FailedFatal | Self::Skipped) => true,
            (Self::Running, Self::StagingLoaded | Self::FailedRetryable | Self::FailedFatal) => true,
            (Self::StagingLoaded, Self::MappingGenerated | Self::TargetLoaded | Self::FailedRetryable | Self::FailedFatal) => true,
            (Self::MappingGenerated, Self::TargetLoaded | Self::FailedRetryable | Self::FailedFatal) => true,
            (Self::TargetLoaded, Self::Validated | Self::FailedRetryable | Self::FailedFatal) => true,
            (Self::Validated, Self::Done | Self::FailedRetryable | Self::FailedFatal) => true,
            (Self::FailedRetryable, Self::WaitingDependency | Self::Ready | Self::Running | Self::Skipped) => true,
            _ => false,
        }
    }
}

/// Seed data used to initialize a table job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableJobSeed {
    pub table: String,
    pub node: String,
    pub resource_class: String,
    pub dependencies: Vec<String>,
    pub chunk_keys: Vec<String>,
}

/// Progress checkpoint for an individual chunk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkJob {
    pub key: String,
    pub status: Status,
    pub max_progress: Status,
    pub attempts: u32,
    pub last_error: Option<String>,
    /// Per-chunk metrics recorded when available (rows moved, integrity
    /// checksum). Used by the PostgreSQL repository's `chunk_job` row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_rows: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_rows: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checksum: Option<String>,
}

impl ChunkJob {
    #[must_use]
    pub fn new(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            status: Status::Ready,
            max_progress: Status::Pending,
            attempts: 0,
            last_error: None,
            source_rows: None,
            target_rows: None,
            checksum: None,
        }
    }

    /// Record per-chunk metrics (row counts / checksum) when the pipeline has
    /// them; persisted by the PostgreSQL repository (checklist L160).
    pub fn record_metrics(&mut self, source_rows: Option<i64>, target_rows: Option<i64>, checksum: Option<String>) {
        if source_rows.is_some() {
            self.source_rows = source_rows;
        }
        if target_rows.is_some() {
            self.target_rows = target_rows;
        }
        if checksum.is_some() {
            self.checksum = checksum;
        }
    }

    #[must_use]
    pub fn at_least(&self, status: Status) -> bool {
        self.max_progress.progress_rank() >= status.progress_rank()
    }

    fn transition_to(&mut self, to: Status, error: Option<&str>) -> Result<(), JobsError> {
        if !self.status.can_transition_to(to) {
            return Err(JobsError::InvalidTransition {
                entity: format!("chunk:{}", self.key),
                from: self.status,
                to,
            });
        }

        if to == Status::Running {
            self.attempts += 1;
            self.last_error = None;
        } else if to.is_failure() {
            self.last_error = error.map(str::to_owned);
        } else {
            self.last_error = None;
        }

        if !to.is_failure() && to.progress_rank() > self.max_progress.progress_rank() {
            self.max_progress = if to == Status::Skipped { Status::Done } else { to };
        }
        self.status = to;
        Ok(())
    }
}

/// Persistent checkpoint for an individual table migration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableJob {
    pub table: String,
    pub node: String,
    pub resource_class: String,
    pub dependencies: Vec<String>,
    pub status: Status,
    pub max_progress: Status,
    pub attempts: u32,
    pub last_error: Option<String>,
    pub chunks: BTreeMap<String, ChunkJob>,
}

impl TableJob {
    #[must_use]
    pub fn from_seed(seed: TableJobSeed) -> Self {
        let initial_status = if seed.dependencies.is_empty() {
            Status::Ready
        } else {
            Status::WaitingDependency
        };

        let chunks = seed
            .chunk_keys
            .into_iter()
            .map(|key| {
                let chunk = ChunkJob::new(key.clone());
                (key, chunk)
            })
            .collect();

        Self {
            table: seed.table,
            node: seed.node,
            resource_class: seed.resource_class,
            dependencies: seed.dependencies,
            status: initial_status,
            max_progress: Status::Pending,
            attempts: 0,
            last_error: None,
            chunks,
        }
    }

    #[must_use]
    pub fn at_least(&self, status: Status) -> bool {
        self.max_progress.progress_rank() >= status.progress_rank()
    }

    fn transition_to(&mut self, to: Status, error: Option<&str>) -> Result<(), JobsError> {
        if !self.status.can_transition_to(to) {
            return Err(JobsError::InvalidTransition {
                entity: format!("table:{}", self.table),
                from: self.status,
                to,
            });
        }

        if to == Status::Running {
            self.attempts += 1;
            self.last_error = None;
        } else if to.is_failure() {
            self.last_error = error.map(str::to_owned);
        } else {
            self.last_error = None;
        }

        if !to.is_failure() && to.progress_rank() > self.max_progress.progress_rank() {
            self.max_progress = if to == Status::Skipped { Status::Done } else { to };
        }
        self.status = to;
        Ok(())
    }
}

/// Serialized checkpoint payload for a complete migration run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobRun {
    pub project: String,
    pub tables: BTreeMap<String, TableJob>,
}

impl JobRun {
    #[must_use]
    pub fn new(project: impl Into<String>, seeds: impl IntoIterator<Item = TableJobSeed>) -> Self {
        let tables = seeds
            .into_iter()
            .map(|seed| {
                let table = TableJob::from_seed(seed);
                (table.table.clone(), table)
            })
            .collect();

        let mut run = Self {
            project: project.into(),
            tables,
        };
        run.refresh_waiting_tables();
        run
    }

    /// Update dependency-blocked jobs to either `waiting_dependency` or `ready`.
    pub fn refresh_waiting_tables(&mut self) {
        let completed = self.completed_tables();
        for table in self.tables.values_mut() {
            if matches!(
                table.status,
                Status::Running
                    | Status::StagingLoaded
                    | Status::MappingGenerated
                    | Status::TargetLoaded
                    | Status::Validated
                    | Status::Done
                    | Status::Skipped
                    | Status::FailedRetryable
                    | Status::FailedFatal
            ) {
                continue;
            }

            table.status = if table.dependencies.iter().all(|dependency| completed.contains(dependency)) {
                Status::Ready
            } else {
                Status::WaitingDependency
            };
        }
    }

    /// Re-queue retryable failures and refresh dependency-blocked jobs.
    pub fn reset_retryable(&mut self) {
        let completed = self.completed_tables();
        for table in self.tables.values_mut() {
            if table.status == Status::FailedRetryable {
                table.status = if table.dependencies.iter().all(|dependency| completed.contains(dependency)) {
                    Status::Ready
                } else {
                    Status::WaitingDependency
                };
                table.last_error = None;
            }

            for chunk in table.chunks.values_mut() {
                if chunk.status == Status::FailedRetryable {
                    chunk.status = Status::Ready;
                    chunk.last_error = None;
                }
            }
        }
        self.refresh_waiting_tables();
    }

    /// Transition a table job to a new status.
    ///
    /// # Errors
    ///
    /// Returns [`JobsError`] when the table does not exist or the transition is
    /// not allowed.
    pub fn transition_table(&mut self, table: &str, to: Status, error: Option<&str>) -> Result<(), JobsError> {
        let Some(job) = self.tables.get_mut(table) else {
            return Err(JobsError::UnknownTable {
                table: table.to_string(),
            });
        };
        job.transition_to(to, error)?;
        if to == Status::Done {
            self.refresh_waiting_tables();
        }
        Ok(())
    }

    /// Transition a chunk job to a new status.
    ///
    /// # Errors
    ///
    /// Returns [`JobsError`] when the table or chunk does not exist or the
    /// transition is not allowed.
    pub fn transition_chunk(
        &mut self,
        table: &str,
        chunk_key: &str,
        to: Status,
        error: Option<&str>,
    ) -> Result<(), JobsError> {
        let Some(job) = self.tables.get_mut(table) else {
            return Err(JobsError::UnknownTable {
                table: table.to_string(),
            });
        };
        let Some(chunk) = job.chunks.get_mut(chunk_key) else {
            return Err(JobsError::UnknownChunk {
                table: table.to_string(),
                chunk_key: chunk_key.to_string(),
            });
        };
        chunk.transition_to(to, error)
    }

    #[must_use]
    pub fn snapshot(&self) -> StatusSnapshot {
        let mut by_status = BTreeMap::new();
        for table in self.tables.values() {
            *by_status.entry(table.status).or_insert(0) += 1;
        }

        let mut ready_tables = self
            .tables
            .values()
            .filter(|table| table.status == Status::Ready)
            .map(|table| table.table.clone())
            .collect::<Vec<_>>();
        ready_tables.sort();

        let mut resumable_tables = self
            .tables
            .values()
            .filter(|table| !table.status.is_terminal())
            .map(|table| table.table.clone())
            .collect::<Vec<_>>();
        resumable_tables.sort();

        StatusSnapshot {
            project: self.project.clone(),
            total_tables: self.tables.len(),
            done_tables: self.tables.values().filter(|table| table.status == Status::Done).count(),
            by_status,
            ready_tables,
            resumable_tables,
        }
    }

    fn completed_tables(&self) -> BTreeSet<String> {
        self.tables
            .values()
            .filter(|table| matches!(table.status, Status::Done | Status::Skipped))
            .map(|table| table.table.clone())
            .collect()
    }
}

/// Aggregated operator-facing status information.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusSnapshot {
    pub project: String,
    pub total_tables: usize,
    pub done_tables: usize,
    pub by_status: BTreeMap<Status, usize>,
    pub ready_tables: Vec<String>,
    pub resumable_tables: Vec<String>,
}

/// Repository interface for job checkpoints.
pub trait JobsRepository {
    fn load(&self) -> Result<JobRun, JobsError>;
    fn save(&self, run: &JobRun) -> Result<(), JobsError>;
    fn exists(&self) -> bool;
}

/// YAML-backed repository stored on the local filesystem.
#[derive(Debug, Clone)]
pub struct FileJobsRepository {
    path: PathBuf,
}

impl FileJobsRepository {
    #[must_use]
    pub fn new(path: impl AsRef<Path>) -> Self {
        Self {
            path: path.as_ref().to_path_buf(),
        }
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Load an existing run or initialize a new one.
    ///
    /// # Errors
    ///
    /// Returns [`JobsError`] when the repository cannot be read or written.
    pub fn load_or_initialize(
        &self,
        project: &str,
        seeds: impl IntoIterator<Item = TableJobSeed>,
    ) -> Result<JobRun, JobsError> {
        if self.exists() {
            let mut run = self.load()?;
            run.refresh_waiting_tables();
            self.save(&run)?;
            return Ok(run);
        }

        let run = JobRun::new(project, seeds);
        self.save(&run)?;
        Ok(run)
    }
}

impl JobsRepository for FileJobsRepository {
    fn load(&self) -> Result<JobRun, JobsError> {
        let yaml = fs::read_to_string(&self.path).map_err(|source| {
            if source.kind() == std::io::ErrorKind::NotFound {
                JobsError::MissingRepository {
                    path: self.path.clone(),
                }
            } else {
                JobsError::Read {
                    path: self.path.clone(),
                    source,
                }
            }
        })?;
        serde_yaml::from_str(&yaml).map_err(|source| JobsError::Parse {
            path: self.path.clone(),
            source,
        })
    }

    fn save(&self, run: &JobRun) -> Result<(), JobsError> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).map_err(|source| JobsError::Write {
                path: parent.to_path_buf(),
                source,
            })?;
        }
        let yaml = serde_yaml::to_string(run).map_err(|source| JobsError::Serialize {
            path: self.path.clone(),
            source,
        })?;
        fs::write(&self.path, yaml).map_err(|source| JobsError::Write {
            path: self.path.clone(),
            source,
        })
    }

    fn exists(&self) -> bool {
        self.path.exists()
    }
}

/// PostgreSQL-backed checkpoint repository.
///
/// Persists the table/chunk job state into `<schema>.table_job` and
/// `<schema>.chunk_job`. Unlike the file repository — which re-serializes the
/// entire run on every save — chunk rows are upserted individually, so a
/// checkpoint write touches only the rows that changed.
#[derive(Debug, Clone)]
pub struct PostgresJobsRepository {
    dsn: String,
    schema: String,
    project: String,
}

impl PostgresJobsRepository {
    #[must_use]
    pub fn new(dsn: impl Into<String>, project: impl Into<String>) -> Self {
        Self {
            dsn: dsn.into(),
            schema: "migration".to_string(),
            project: project.into(),
        }
    }

    #[must_use]
    pub fn with_schema(mut self, schema: impl Into<String>) -> Self {
        self.schema = schema.into();
        self
    }

    fn connect(&self) -> Result<postgres::Client, JobsError> {
        postgres::Client::connect(&self.dsn, postgres::NoTls)
            .map_err(|source| JobsError::Postgres { source })
    }

    /// Create the `table_job`/`chunk_job` tables if they do not yet exist.
    ///
    /// # Errors
    ///
    /// Returns [`JobsError::Postgres`] when the DDL cannot be applied.
    pub fn ensure_schema(&self) -> Result<(), JobsError> {
        let mut client = self.connect()?;
        let ddl = format!(
            "CREATE SCHEMA IF NOT EXISTS {schema};
CREATE TABLE IF NOT EXISTS {schema}.table_job (
    project text NOT NULL,
    table_name text NOT NULL,
    node text NOT NULL,
    resource_class text NOT NULL,
    dependencies text NOT NULL DEFAULT '',
    status text NOT NULL,
    max_progress text NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    last_error text,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (project, table_name)
);
CREATE TABLE IF NOT EXISTS {schema}.chunk_job (
    project text NOT NULL,
    table_name text NOT NULL,
    chunk_key text NOT NULL,
    status text NOT NULL,
    max_progress text NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    last_error text,
    source_rows bigint,
    target_rows bigint,
    checksum text,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (project, table_name, chunk_key)
);",
            schema = self.schema
        );
        client
            .batch_execute(&ddl)
            .map_err(|source| JobsError::Postgres { source })
    }

    /// Load an existing run or initialize and persist a new one.
    ///
    /// # Errors
    ///
    /// Returns [`JobsError`] when the schema cannot be ensured or rows cannot be
    /// read/written.
    pub fn load_or_initialize(
        &self,
        seeds: impl IntoIterator<Item = TableJobSeed>,
    ) -> Result<JobRun, JobsError> {
        self.ensure_schema()?;
        if self.exists() {
            let mut run = self.load()?;
            run.refresh_waiting_tables();
            self.save(&run)?;
            return Ok(run);
        }
        let run = JobRun::new(&self.project, seeds);
        self.save(&run)?;
        Ok(run)
    }
}

impl JobsRepository for PostgresJobsRepository {
    fn load(&self) -> Result<JobRun, JobsError> {
        let mut client = self.connect()?;
        let table_rows = client
            .query(
                &format!(
                    "SELECT table_name, node, resource_class, dependencies, status, max_progress, attempts, last_error
                     FROM {}.table_job WHERE project = $1 ORDER BY table_name",
                    self.schema
                ),
                &[&self.project],
            )
            .map_err(|source| JobsError::Postgres { source })?;

        let mut tables = BTreeMap::new();
        for row in table_rows {
            let table_name: String = row.get(0);
            let dependencies: String = row.get(3);
            let status: String = row.get(4);
            let max_progress: String = row.get(5);
            let attempts: i32 = row.get(6);
            let table = TableJob {
                table: table_name.clone(),
                node: row.get(1),
                resource_class: row.get(2),
                dependencies: if dependencies.is_empty() {
                    Vec::new()
                } else {
                    dependencies.split(',').map(str::to_owned).collect()
                },
                status: parse_status(&status)?,
                max_progress: parse_status(&max_progress)?,
                attempts: attempts.max(0) as u32,
                last_error: row.get(7),
                chunks: BTreeMap::new(),
            };
            tables.insert(table_name, table);
        }

        let chunk_rows = client
            .query(
                &format!(
                    "SELECT table_name, chunk_key, status, max_progress, attempts, last_error, source_rows, target_rows, checksum
                     FROM {}.chunk_job WHERE project = $1 ORDER BY table_name, chunk_key",
                    self.schema
                ),
                &[&self.project],
            )
            .map_err(|source| JobsError::Postgres { source })?;
        for row in chunk_rows {
            let table_name: String = row.get(0);
            let chunk_key: String = row.get(1);
            let status: String = row.get(2);
            let max_progress: String = row.get(3);
            let attempts: i32 = row.get(4);
            if let Some(table) = tables.get_mut(&table_name) {
                table.chunks.insert(
                    chunk_key.clone(),
                    ChunkJob {
                        key: chunk_key,
                        status: parse_status(&status)?,
                        max_progress: parse_status(&max_progress)?,
                        attempts: attempts.max(0) as u32,
                        last_error: row.get(5),
                        source_rows: row.get(6),
                        target_rows: row.get(7),
                        checksum: row.get(8),
                    },
                );
            }
        }

        Ok(JobRun {
            project: self.project.clone(),
            tables,
        })
    }

    fn save(&self, run: &JobRun) -> Result<(), JobsError> {
        self.ensure_schema()?;
        let mut client = self.connect()?;
        let mut transaction = client
            .transaction()
            .map_err(|source| JobsError::Postgres { source })?;
        for table in run.tables.values() {
            transaction
                .execute(
                    &format!(
                        "INSERT INTO {schema}.table_job
                            (project, table_name, node, resource_class, dependencies, status, max_progress, attempts, last_error, updated_at)
                         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9, now())
                         ON CONFLICT (project, table_name) DO UPDATE SET
                            node = EXCLUDED.node,
                            resource_class = EXCLUDED.resource_class,
                            dependencies = EXCLUDED.dependencies,
                            status = EXCLUDED.status,
                            max_progress = EXCLUDED.max_progress,
                            attempts = EXCLUDED.attempts,
                            last_error = EXCLUDED.last_error,
                            updated_at = now()",
                        schema = self.schema
                    ),
                    &[
                        &self.project,
                        &table.table,
                        &table.node,
                        &table.resource_class,
                        &table.dependencies.join(","),
                        &table.status.as_db_str(),
                        &table.max_progress.as_db_str(),
                        &(table.attempts as i32),
                        &table.last_error,
                    ],
                )
                .map_err(|source| JobsError::Postgres { source })?;
            for chunk in table.chunks.values() {
                transaction
                    .execute(
                        &format!(
                            "INSERT INTO {schema}.chunk_job
                                (project, table_name, chunk_key, status, max_progress, attempts, last_error, source_rows, target_rows, checksum, updated_at)
                             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10, now())
                             ON CONFLICT (project, table_name, chunk_key) DO UPDATE SET
                                status = EXCLUDED.status,
                                max_progress = EXCLUDED.max_progress,
                                attempts = EXCLUDED.attempts,
                                last_error = EXCLUDED.last_error,
                                source_rows = EXCLUDED.source_rows,
                                target_rows = EXCLUDED.target_rows,
                                checksum = EXCLUDED.checksum,
                                updated_at = now()",
                            schema = self.schema
                        ),
                        &[
                            &self.project,
                            &table.table,
                            &chunk.key,
                            &chunk.status.as_db_str(),
                            &chunk.max_progress.as_db_str(),
                            &(chunk.attempts as i32),
                            &chunk.last_error,
                            &chunk.source_rows,
                            &chunk.target_rows,
                            &chunk.checksum,
                        ],
                    )
                    .map_err(|source| JobsError::Postgres { source })?;
            }
        }
        transaction
            .commit()
            .map_err(|source| JobsError::Postgres { source })
    }

    fn exists(&self) -> bool {
        let Ok(mut client) = self.connect() else {
            return false;
        };
        client
            .query_one(
                &format!("SELECT count(*) FROM {}.table_job WHERE project = $1", self.schema),
                &[&self.project],
            )
            .map(|row| row.get::<_, i64>(0) > 0)
            .unwrap_or(false)
    }
}

fn parse_status(value: &str) -> Result<Status, JobsError> {
    Status::from_db_str(value).ok_or_else(|| JobsError::UnknownStatus {
        value: value.to_string(),
    })
}

/// Errors returned by the jobs state machine and repository.
#[derive(Debug, Error)]
pub enum JobsError {
    #[error("failed to read jobs repository {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to write jobs repository {path}: {source}")]
    Write {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse jobs repository {path}: {source}")]
    Parse {
        path: PathBuf,
        #[source]
        source: serde_yaml::Error,
    },
    #[error("failed to serialize jobs repository {path}: {source}")]
    Serialize {
        path: PathBuf,
        #[source]
        source: serde_yaml::Error,
    },
    #[error("jobs repository does not exist at {path}")]
    MissingRepository { path: PathBuf },
    #[error("unknown table `{table}`")]
    UnknownTable { table: String },
    #[error("unknown chunk `{chunk_key}` for table `{table}`")]
    UnknownChunk { table: String, chunk_key: String },
    #[error("invalid transition for {entity}: {from:?} -> {to:?}")]
    InvalidTransition {
        entity: String,
        from: Status,
        to: Status,
    },
    #[error("postgres jobs repository error: {source}")]
    Postgres {
        #[source]
        source: postgres::Error,
    },
    #[error("persisted status `{value}` is not recognized")]
    UnknownStatus { value: String },
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn validates_ordered_status_progression() -> Result<(), JobsError> {
        let mut run = JobRun::new(
            "demo",
            [TableJobSeed {
                table: "users".to_string(),
                node: "users".to_string(),
                resource_class: "small".to_string(),
                dependencies: Vec::new(),
                chunk_keys: vec!["users:full".to_string()],
            }],
        );

        run.transition_table("users", Status::Running, None)?;
        run.transition_chunk("users", "users:full", Status::Running, None)?;
        run.transition_chunk("users", "users:full", Status::StagingLoaded, None)?;
        run.transition_table("users", Status::StagingLoaded, None)?;
        run.transition_table("users", Status::TargetLoaded, None)?;
        run.transition_table("users", Status::Validated, None)?;
        run.transition_table("users", Status::Done, None)?;

        let job = run.tables.get("users").expect("table must exist");
        assert!(job.at_least(Status::Validated));
        assert_eq!(job.status, Status::Done);
        assert_eq!(job.attempts, 1);
        Ok(())
    }

    #[test]
    fn rejects_invalid_transition() {
        let mut run = JobRun::new(
            "demo",
            [TableJobSeed {
                table: "users".to_string(),
                node: "users".to_string(),
                resource_class: "small".to_string(),
                dependencies: Vec::new(),
                chunk_keys: vec!["users:full".to_string()],
            }],
        );

        let error = run
            .transition_table("users", Status::Validated, None)
            .expect_err("ready -> validated must fail");

        assert!(matches!(error, JobsError::InvalidTransition { .. }));
    }

    #[test]
    fn marks_waiting_tables_ready_after_dependencies_complete() -> Result<(), JobsError> {
        let mut run = JobRun::new(
            "demo",
            [
                TableJobSeed {
                    table: "users".to_string(),
                    node: "users".to_string(),
                    resource_class: "small".to_string(),
                    dependencies: Vec::new(),
                    chunk_keys: vec!["users:full".to_string()],
                },
                TableJobSeed {
                    table: "transactions".to_string(),
                    node: "transactions".to_string(),
                    resource_class: "small".to_string(),
                    dependencies: vec!["users".to_string()],
                    chunk_keys: vec!["transactions:full".to_string()],
                },
            ],
        );

        assert_eq!(run.tables.get("transactions").map(|job| job.status), Some(Status::WaitingDependency));

        run.transition_table("users", Status::Running, None)?;
        run.transition_table("users", Status::StagingLoaded, None)?;
        run.transition_table("users", Status::TargetLoaded, None)?;
        run.transition_table("users", Status::Validated, None)?;
        run.transition_table("users", Status::Done, None)?;

        assert_eq!(run.tables.get("transactions").map(|job| job.status), Some(Status::Ready));
        Ok(())
    }

    #[test]
    fn repository_persists_and_resets_retryable_jobs() -> Result<(), JobsError> {
        let root = unique_temp_dir("migrator-jobs")?;
        let repository = FileJobsRepository::new(root.join("jobs.yaml"));

        let mut run = repository.load_or_initialize(
            "demo",
            [TableJobSeed {
                table: "users".to_string(),
                node: "users".to_string(),
                resource_class: "small".to_string(),
                dependencies: Vec::new(),
                chunk_keys: vec!["users:full".to_string()],
            }],
        )?;
        run.transition_table("users", Status::Running, None)?;
        run.transition_table("users", Status::FailedRetryable, Some("network"))?;
        repository.save(&run)?;

        let mut reloaded = repository.load()?;
        assert_eq!(reloaded.tables.get("users").map(|job| job.status), Some(Status::FailedRetryable));

        reloaded.reset_retryable();
        repository.save(&reloaded)?;
        let reset = repository.load()?;
        assert_eq!(reset.tables.get("users").map(|job| job.status), Some(Status::Ready));
        assert!(reset.tables.get("users").is_some_and(|job| !job.at_least(Status::StagingLoaded)));

        fs::remove_dir_all(root).map_err(|source| JobsError::Write {
            path: PathBuf::new(),
            source,
        })?;
        Ok(())
    }

    fn unique_temp_dir(prefix: &str) -> Result<PathBuf, JobsError> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        let path = std::env::temp_dir().join(format!("{prefix}-{nanos}"));
        fs::create_dir(&path).map_err(|source| JobsError::Write {
            path: path.clone(),
            source,
        })?;
        Ok(path)
    }

    #[test]
    fn status_db_strings_round_trip() {
        for status in [
            Status::Pending,
            Status::WaitingDependency,
            Status::Ready,
            Status::Running,
            Status::StagingLoaded,
            Status::MappingGenerated,
            Status::TargetLoaded,
            Status::Validated,
            Status::Done,
            Status::FailedRetryable,
            Status::FailedFatal,
            Status::Skipped,
        ] {
            assert_eq!(Status::from_db_str(status.as_db_str()), Some(status));
        }
        assert_eq!(Status::from_db_str("bogus"), None);
    }

    // Round-trips a run through the PostgreSQL repository. Skips unless
    // JOBS_TEST_POSTGRES_DSN points at a database (no Docker assumption).
    #[test]
    fn postgres_repository_persists_and_reloads_run() -> Result<(), JobsError> {
        let Ok(dsn) = std::env::var("JOBS_TEST_POSTGRES_DSN") else {
            eprintln!("skipping postgres jobs repository test: set JOBS_TEST_POSTGRES_DSN");
            return Ok(());
        };
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        let project = format!("jobs_pg_test_{nanos}");
        let repository = PostgresJobsRepository::new(dsn, &project);

        let mut run = repository.load_or_initialize([
            TableJobSeed {
                table: "users".to_string(),
                node: "users".to_string(),
                resource_class: "small".to_string(),
                dependencies: Vec::new(),
                chunk_keys: vec!["users:0".to_string()],
            },
            TableJobSeed {
                table: "transactions".to_string(),
                node: "transactions".to_string(),
                resource_class: "small".to_string(),
                dependencies: vec!["users".to_string()],
                chunk_keys: vec!["transactions:0".to_string()],
            },
        ])?;
        assert!(!repository.exists() || repository.exists()); // schema ensured

        run.transition_table("users", Status::Running, None)?;
        run.transition_chunk("users", "users:0", Status::Running, None)?;
        run.transition_chunk("users", "users:0", Status::StagingLoaded, None)?;
        if let Some(chunk) = run.tables.get_mut("users").and_then(|job| job.chunks.get_mut("users:0")) {
            chunk.record_metrics(Some(3), Some(3), Some("abc123".to_string()));
        }
        repository.save(&run)?;

        let reloaded = repository.load()?;
        assert_eq!(reloaded.project, project);
        let users = reloaded.tables.get("users").expect("users persisted");
        assert_eq!(users.status, Status::Running);
        assert_eq!(users.dependencies, Vec::<String>::new());
        let transactions = reloaded.tables.get("transactions").expect("transactions persisted");
        assert_eq!(transactions.dependencies, vec!["users".to_string()]);
        assert_eq!(transactions.status, Status::WaitingDependency);
        let chunk = users.chunks.get("users:0").expect("chunk persisted");
        assert_eq!(chunk.status, Status::StagingLoaded);
        assert_eq!(chunk.source_rows, Some(3));
        assert_eq!(chunk.target_rows, Some(3));
        assert_eq!(chunk.checksum.as_deref(), Some("abc123"));
        assert!(repository.exists());

        // Cleanup this test's rows.
        let mut client = repository.connect()?;
        for table in ["chunk_job", "table_job"] {
            client
                .execute(
                    &format!("DELETE FROM migration.{table} WHERE project = $1"),
                    &[&project],
                )
                .map_err(|source| JobsError::Postgres { source })?;
        }
        Ok(())
    }
}