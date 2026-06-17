//! Configuration schema, loading, include merge, and validation for the migrator.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::Url;

pub const DEFAULT_CONFIG_PATH: &str = "migrator/config/migration.yaml";
pub const DEFAULT_CONNECTIONS_PATH: &str = "migrator/config/connection.yaml";
pub const DEFAULT_MYSQL_SOURCE_NAME: &str = "default";

const DEFAULT_MYSQL_DSN_ENV: &str = "MYSQL_DSN";
const DEFAULT_POSTGRES_DSN_ENV: &str = "POSTGRES_DSN";
const DEFAULT_MAPPING_SCHEMA: &str = "migration";
const DEFAULT_STAGING_SCHEMA: &str = "staging";
const DEFAULT_TARGET_SCHEMA: &str = "public";
const DEFAULT_COPY_BATCH_SIZE: u32 = 50_000;
const DEFAULT_MYSQL_MAX_OPEN_CONNECTIONS: u32 = 8;
const DEFAULT_MYSQL_MAX_IDLE_CONNECTIONS: u32 = 4;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct MigrationConfig {
    pub project: Option<ProjectConfig>,
    pub runtime: Option<RuntimeConfig>,
    pub mysql: Option<MySqlConfig>,
    pub mysql_sources: BTreeMap<String, MySqlConfig>,
    pub postgres: Option<PostgresConfig>,
    pub paths: Option<PathsConfig>,
    pub defaults: Option<DefaultsConfig>,
    pub resource_classes: BTreeMap<String, ResourceClassConfig>,
    pub includes: Vec<String>,
    pub tables: BTreeMap<String, TableConfig>,
    pub migration_groups: BTreeMap<String, MigrationGroupConfig>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConnectionFile {
    pub postgres: Option<ConnectionSettings>,
    pub mysql: Option<ConnectionSettings>,
    pub mysql_sources: BTreeMap<String, ConnectionSettings>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ProjectConfig {
    #[serde(alias = "project_name")]
    pub name: String,
    pub environment: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RuntimeConfig {
    pub max_parallel_tables: Option<u32>,
    pub max_parallel_independent_tables: Option<i32>,
    pub max_parallel_small_tables: Option<u32>,
    pub max_parallel_medium_tables: Option<u32>,
    pub max_parallel_large_tables: Option<u32>,
    pub max_parallel_huge_tables: Option<u32>,
    pub max_parallel_chunks_per_huge_table: Option<u32>,
    pub fail_fast: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct MySqlConfig {
    pub dsn_env: Option<String>,
    pub max_open_connections: Option<u32>,
    pub max_idle_connections: Option<u32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PostgresConfig {
    pub dsn_env: Option<String>,
    pub max_open_connections: Option<u32>,
    pub max_idle_connections: Option<u32>,
    pub copy_batch_size: Option<u32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConnectionSettings {
    pub dsn: Option<String>,
    pub host: Option<String>,
    pub port: Option<u16>,
    pub user: Option<String>,
    pub password: Option<String>,
    pub database: Option<String>,
    pub sslmode: Option<String>,
    pub params: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PathsConfig {
    pub export_dir: Option<PathBuf>,
    pub temp_dir: Option<PathBuf>,
    pub report_dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct DefaultsConfig {
    pub id_strategy: Option<String>,
    pub load_strategy: Option<String>,
    pub mapping_schema: Option<String>,
    pub staging_schema: Option<String>,
    pub target_schema: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ResourceClassConfig {
    pub max_parallel_tables: Option<u32>,
    pub max_parallel_chunks: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TableMode {
    DirectCopy,
    ReferenceTable,
    ParentWithMapping,
    ChildWithMapping,
    DetailWithMapping,
    HugeTable,
    CdcApply,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChunkType {
    IdRange,
    DateRange,
    ParentDateRange,
    UuidHashRange,
    CustomSql,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ColumnKind {
    Direct,
    PrimaryKeyMapping,
    ForeignKeyMapping,
    Expression,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MigrationGroupStrategy {
    LoadAllMappingFirst,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CdcDeletePolicy {
    #[default]
    Block,
    Apply,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TableConfig {
    pub source_table: String,
    pub target_table: String,
    pub source_filter: Option<String>,
    pub mysql_source: Option<String>,
    pub mode: Option<TableMode>,
    pub resource_class: String,
    pub depends_on: Vec<String>,
    pub staging_schema: Option<String>,
    pub target_schema: Option<String>,
    pub mapping_schema: Option<String>,
    pub cdc: CdcConfig,
    pub primary_key: Option<PrimaryKeyConfig>,
    pub mapping: Option<MappingConfig>,
    pub chunk: Option<ChunkConfig>,
    pub foreign_keys: Vec<ForeignKeyConfig>,
    pub columns: Vec<ColumnConfig>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CdcConfig {
    pub delete_policy: CdcDeletePolicy,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PrimaryKeyConfig {
    pub source: String,
    pub target: String,
    pub source_type: Option<String>,
    pub target_type: Option<String>,
    pub strategy: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct MappingConfig {
    pub table: String,
    pub old_column: String,
    pub new_column: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ChunkConfig {
    #[serde(rename = "type")]
    pub chunk_type: Option<ChunkType>,
    pub column: Option<String>,
    pub size: Option<u64>,
    pub unit: Option<String>,
    pub parent_table: Option<String>,
    pub parent_date_column: Option<String>,
    pub parent_join_column: Option<String>,
    pub sql: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ForeignKeyConfig {
    pub source_column: String,
    pub target_column: String,
    pub mapping_table: String,
    pub mapping_old_column: String,
    pub mapping_new_column: String,
    pub nullable: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ColumnConfig {
    pub source: Option<String>,
    pub target: String,
    pub kind: Option<ColumnKind>,
    pub target_type: Option<String>,
    pub expression: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct MigrationGroupConfig {
    pub strategy: Option<MigrationGroupStrategy>,
    pub tables: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionEnvVar {
    pub name: String,
    pub value: String,
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse config {path}: {source}")]
    Parse {
        path: PathBuf,
        #[source]
        source: serde_yaml::Error,
    },
    #[error("failed to read connection file {path}: {source}")]
    ReadConnection {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse connection file {path}: {source}")]
    ParseConnection {
        path: PathBuf,
        #[source]
        source: serde_yaml::Error,
    },
    #[error("include cycle detected at {path}")]
    IncludeCycle { path: PathBuf },
    #[error("include pattern {pattern} is not supported")]
    UnsupportedIncludePattern { pattern: String },
    #[error("duplicate {kind} entry `{name}` while merging includes")]
    DuplicateIncludeEntry { kind: &'static str, name: String },
    #[error("validation error at {path}: {message}")]
    Validation { path: String, message: String },
    #[error("config invalid ({} problems):\n  - {}", .problems.len(), .problems.join("\n  - "))]
    Invalid { problems: Vec<String> },
}

/// Render a single validation problem as `path: message` so each line points
/// the operator straight at the offending field.
fn problem_text(error: &ConfigError) -> String {
    match error {
        ConfigError::Validation { path, message } => format!("{path}: {message}"),
        other => other.to_string(),
    }
}

/// Accumulate a sub-validator's error (if any) into the problem list.
fn record_problem(problems: &mut Vec<String>, result: Result<(), ConfigError>) {
    if let Err(error) = result {
        problems.push(problem_text(&error));
    }
}

/// Load, merge includes, and validate a migration config from disk.
///
/// # Errors
///
/// Returns [`ConfigError`] when the file cannot be read, YAML cannot be parsed,
/// includes cannot be resolved, or validation fails.
pub fn load_config(path: impl AsRef<Path>) -> Result<MigrationConfig, ConfigError> {
    let config = load_config_no_validate(path)?;
    validate_config(&config)?;
    Ok(config)
}

/// Load a migration config from disk without the final validation pass.
///
/// This is used by bootstrap code that must first merge `.env` and
/// `connection.yaml` into the config before validation.
///
/// # Errors
///
/// Returns [`ConfigError`] when the file cannot be read, YAML cannot be parsed,
/// or includes cannot be resolved.
pub fn load_config_no_validate(path: impl AsRef<Path>) -> Result<MigrationConfig, ConfigError> {
    let mut visited = BTreeSet::new();
    let mut config = load_config_inner(path.as_ref(), &mut visited)?;
    config.apply_defaults();
    Ok(config)
}

/// Validate an already loaded config.
///
/// # Errors
///
/// Returns [`ConfigError::Validation`] when a required field is missing or a
/// cross-field contract is violated.
pub fn validate_config(config: &MigrationConfig) -> Result<(), ConfigError> {
    config.validate()
}

/// Parse and validate a config from a YAML string.
///
/// This helper intentionally does not resolve `includes`; use [`load_config`]
/// when include processing is required.
///
/// # Errors
///
/// Returns [`ConfigError`] when YAML parsing or validation fails.
pub fn load_config_str(yaml: &str) -> Result<MigrationConfig, ConfigError> {
    let mut config: MigrationConfig = serde_yaml::from_str(yaml).map_err(|source| ConfigError::Parse {
        path: PathBuf::from("<memory>"),
        source,
    })?;
    config.apply_defaults();
    validate_config(&config)?;
    Ok(config)
}

/// Load and validate the optional `connection.yaml` file.
///
/// Missing files are treated as `Ok(None)` because the file is optional and the
/// environment remains the source of truth.
///
/// # Errors
///
/// Returns [`ConfigError`] when a present file cannot be read, cannot be parsed,
/// or fails connection validation.
pub fn load_connection_file(path: impl AsRef<Path>) -> Result<Option<ConnectionFile>, ConfigError> {
    let path = path.as_ref();
    if path.as_os_str().is_empty() {
        return Ok(None);
    }

    let yaml = match fs::read_to_string(path) {
        Ok(yaml) => yaml,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(ConfigError::ReadConnection {
                path: path.to_path_buf(),
                source,
            })
        }
    };
    let file: ConnectionFile = serde_yaml::from_str(&yaml).map_err(|source| ConfigError::ParseConnection {
        path: path.to_path_buf(),
        source,
    })?;
    file.validate()?;
    Ok(Some(file))
}

impl MigrationConfig {
    /// Validate the config after loading and include merge.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Validation`] when a required field is missing or a
    /// cross-field contract is violated.
    pub fn validate(&self) -> Result<(), ConfigError> {
        // Aggregate every problem in one pass and report them together so
        // operators fix all issues at once instead of one reload at a time.
        let mut problems: Vec<String> = Vec::new();

        match self.project.as_ref() {
            Some(project) => record_problem(&mut problems, require_non_empty("project.name", &project.name)),
            None => problems.push("project: project block is required".to_string()),
        }

        match self.runtime.as_ref() {
            Some(runtime) => {
                match runtime.max_parallel_tables {
                    None => problems.push("runtime.max_parallel_tables: is required".to_string()),
                    Some(0) => problems.push("runtime.max_parallel_tables: must be greater than zero".to_string()),
                    Some(_) => {}
                }
                if runtime.max_parallel_independent_tables.unwrap_or(0) < -1 {
                    problems.push(
                        "runtime.max_parallel_independent_tables: must be greater than or equal to -1".to_string(),
                    );
                }
            }
            None => problems.push("runtime: runtime block is required".to_string()),
        }

        match self.postgres.as_ref() {
            None => problems.push("postgres: postgres block is required".to_string()),
            Some(postgres) if is_blank(postgres.dsn_env.as_deref()) => {
                problems.push("postgres.dsn_env: is required".to_string());
            }
            Some(_) => {}
        }

        let resolved_sources = self.resolved_mysql_sources();
        if resolved_sources.is_empty() {
            problems.push("mysql: at least one mysql source is required via mysql or mysql_sources".to_string());
        }
        if self.mysql.is_some() && self.mysql_sources.contains_key(DEFAULT_MYSQL_SOURCE_NAME) {
            problems.push("mysql_sources.default: cannot be defined while the mysql block is present".to_string());
        }
        for (name, source) in &resolved_sources {
            record_problem(&mut problems, require_identifier("mysql_sources", name));
            if is_blank(source.dsn_env.as_deref()) {
                problems.push(format!("mysql_sources.{name}.dsn_env: is required"));
            }
        }

        if self.resource_classes.is_empty() {
            problems.push("resource_classes: at least one resource class is required".to_string());
        }
        for (name, class) in &self.resource_classes {
            record_problem(&mut problems, require_identifier("resource_classes", name));
            if matches!(class.max_parallel_tables, Some(0) | None) {
                problems.push(format!("resource_classes.{name}.max_parallel_tables: must be greater than zero"));
            }
            if matches!(class.max_parallel_chunks, Some(0) | None) {
                problems.push(format!("resource_classes.{name}.max_parallel_chunks: must be greater than zero"));
            }
        }

        if self.tables.is_empty() {
            problems.push("tables: at least one table is required".to_string());
        }
        for (table_name, table) in &self.tables {
            record_problem(&mut problems, self.validate_table(table_name, table));
        }
        for (group_name, group) in &self.migration_groups {
            record_problem(&mut problems, require_identifier("migration_groups", group_name));
            if group.strategy.is_none() {
                problems.push(format!("migration_groups.{group_name}.strategy: strategy is required"));
            }
            if group.tables.is_empty() {
                problems.push(format!("migration_groups.{group_name}.tables: at least one table is required"));
            }
            for table in &group.tables {
                if !self.tables.contains_key(table) {
                    problems.push(format!("migration_groups.{group_name}.tables: unknown table `{table}`"));
                }
            }
        }

        if problems.is_empty() {
            Ok(())
        } else {
            problems.sort();
            Err(ConfigError::Invalid { problems })
        }
    }

    /// Apply default schemas and source resolution after loading or after
    /// `connection.yaml` has synthesized additional sources.
    pub fn apply_defaults(&mut self) {
        let default_source = self.default_mysql_source();
        let mapping_schema_default = self
            .defaults
            .as_ref()
            .and_then(|defaults| defaults.mapping_schema.clone())
            .unwrap_or_else(|| DEFAULT_MAPPING_SCHEMA.to_string());
        let staging_schema_default = self
            .defaults
            .as_ref()
            .and_then(|defaults| defaults.staging_schema.clone())
            .unwrap_or_else(|| DEFAULT_STAGING_SCHEMA.to_string());
        let target_schema_default = self
            .defaults
            .as_ref()
            .and_then(|defaults| defaults.target_schema.clone())
            .unwrap_or_else(|| DEFAULT_TARGET_SCHEMA.to_string());

        let defaults = self.defaults.get_or_insert_with(DefaultsConfig::default);
        if is_blank(defaults.mapping_schema.as_deref()) {
            defaults.mapping_schema = Some(mapping_schema_default.clone());
        }
        if is_blank(defaults.staging_schema.as_deref()) {
            defaults.staging_schema = Some(staging_schema_default.clone());
        }
        if is_blank(defaults.target_schema.as_deref()) {
            defaults.target_schema = Some(target_schema_default.clone());
        }

        for table in self.tables.values_mut() {
            if is_blank(table.mysql_source.as_deref()) {
                table.mysql_source = default_source.clone();
            }
            if is_blank(table.staging_schema.as_deref()) {
                table.staging_schema = defaults.staging_schema.clone();
            }
            if is_blank(table.target_schema.as_deref()) {
                table.target_schema = defaults.target_schema.clone();
            }
            if is_blank(table.mapping_schema.as_deref()) {
                table.mapping_schema = defaults.mapping_schema.clone();
            }
        }
    }

    /// Return every MySQL source by name, including the legacy `mysql:` block
    /// under the `default` source name when it is configured.
    #[must_use]
    pub fn resolved_mysql_sources(&self) -> BTreeMap<String, MySqlConfig> {
        let mut sources = BTreeMap::new();
        if let Some(mysql) = &self.mysql {
            if !is_blank(mysql.dsn_env.as_deref()) {
                sources.insert(DEFAULT_MYSQL_SOURCE_NAME.to_string(), mysql.clone());
            }
        }
        for (name, source) in &self.mysql_sources {
            sources.insert(name.clone(), source.clone());
        }
        sources
    }

    /// Return the source name used when a table omits `mysql_source`.
    #[must_use]
    pub fn default_mysql_source(&self) -> Option<String> {
        if self
            .mysql
            .as_ref()
            .is_some_and(|mysql| !is_blank(mysql.dsn_env.as_deref()))
        {
            return Some(DEFAULT_MYSQL_SOURCE_NAME.to_string());
        }
        if self.mysql_sources.len() == 1 {
            return self.mysql_sources.keys().next().cloned();
        }
        None
    }

    /// Merge a validated `connection.yaml` representation into this config and
    /// return the environment variables that should be exported unless already
    /// present in the process environment.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when a DSN cannot be constructed.
    pub fn apply_connection_file(&mut self, file: &ConnectionFile) -> Result<Vec<ConnectionEnvVar>, ConfigError> {
        let mut assignments = Vec::new();

        if let Some(postgres) = &file.postgres {
            let config = self.postgres.get_or_insert_with(PostgresConfig::default);
            if is_blank(config.dsn_env.as_deref()) {
                config.dsn_env = Some(DEFAULT_POSTGRES_DSN_ENV.to_string());
            }
            if config.copy_batch_size.is_none() {
                config.copy_batch_size = Some(DEFAULT_COPY_BATCH_SIZE);
            }
            assignments.push(ConnectionEnvVar {
                name: config.dsn_env.clone().unwrap_or_else(|| DEFAULT_POSTGRES_DSN_ENV.to_string()),
                value: postgres.postgres_dsn()?,
            });
        }

        let mysql_all = file.all_mysql();
        for source_name in file.sorted_mysql_names() {
            let connection = mysql_all.get(&source_name).expect("mysql source must exist");
            if source_name == DEFAULT_MYSQL_SOURCE_NAME {
                let mysql = self.mysql.get_or_insert_with(MySqlConfig::default);
                if is_blank(mysql.dsn_env.as_deref()) {
                    mysql.dsn_env = Some(DEFAULT_MYSQL_DSN_ENV.to_string());
                }
                if mysql.max_open_connections.is_none() {
                    mysql.max_open_connections = Some(DEFAULT_MYSQL_MAX_OPEN_CONNECTIONS);
                }
                if mysql.max_idle_connections.is_none() {
                    mysql.max_idle_connections = Some(DEFAULT_MYSQL_MAX_IDLE_CONNECTIONS);
                }
                assignments.push(ConnectionEnvVar {
                    name: mysql.dsn_env.clone().unwrap_or_else(|| DEFAULT_MYSQL_DSN_ENV.to_string()),
                    value: connection.mysql_dsn(),
                });
                continue;
            }

            let default_open = self
                .mysql
                .as_ref()
                .and_then(|mysql| mysql.max_open_connections)
                .unwrap_or(DEFAULT_MYSQL_MAX_OPEN_CONNECTIONS);
            let default_idle = self
                .mysql
                .as_ref()
                .and_then(|mysql| mysql.max_idle_connections)
                .unwrap_or(DEFAULT_MYSQL_MAX_IDLE_CONNECTIONS);

            let mysql_source = self.mysql_sources.entry(source_name.clone()).or_default();
            if is_blank(mysql_source.dsn_env.as_deref()) {
                mysql_source.dsn_env = Some(format!("MYSQL_{}_DSN", source_name.to_ascii_uppercase()));
            }
            if mysql_source.max_open_connections.is_none() {
                mysql_source.max_open_connections = Some(default_open);
            }
            if mysql_source.max_idle_connections.is_none() {
                mysql_source.max_idle_connections = Some(default_idle);
            }
            assignments.push(ConnectionEnvVar {
                name: mysql_source
                    .dsn_env
                    .clone()
                    .unwrap_or_else(|| format!("MYSQL_{}_DSN", source_name.to_ascii_uppercase())),
                value: connection.mysql_dsn(),
            });
        }

        self.apply_defaults();
        Ok(assignments)
    }

    fn validate_table(&self, table_name: &str, table: &TableConfig) -> Result<(), ConfigError> {
        require_identifier("tables", table_name)?;
        require_identifier_path(format!("tables.{table_name}.source_table"), &table.source_table)?;
        require_identifier_path(format!("tables.{table_name}.target_table"), &table.target_table)?;

        if let Some(filter) = &table.source_filter {
            require_safe_operator_sql(format!("tables.{table_name}.source_filter"), filter)?;
        }
        match table.mysql_source.as_deref() {
            Some(source_name) => self.validate_mysql_source(table_name, source_name)?,
            None => {
                return Err(validation(
                    format!("tables.{table_name}.mysql_source"),
                    "is required when multiple mysql sources exist and no default is available",
                ))
            }
        }

        let mode = table
            .mode
            .as_ref()
            .ok_or_else(|| validation(format!("tables.{table_name}.mode"), "mode is required"))?;
        require_identifier("resource_class", &table.resource_class)?;
        self.resource_classes.get(&table.resource_class).ok_or_else(|| {
            validation(
                format!("tables.{table_name}.resource_class"),
                format!("unknown resource class `{}`", table.resource_class),
            )
        })?;

        for dependency in &table.depends_on {
            if !self.tables.contains_key(dependency) {
                return Err(validation(
                    format!("tables.{table_name}.depends_on"),
                    format!("unknown dependency `{dependency}`"),
                ));
            }
        }
        validate_optional_identifier_path(format!("tables.{table_name}.staging_schema"), table.staging_schema.as_deref())?;
        validate_optional_identifier_path(format!("tables.{table_name}.target_schema"), table.target_schema.as_deref())?;
        validate_optional_identifier_path(format!("tables.{table_name}.mapping_schema"), table.mapping_schema.as_deref())?;

        if mode.requires_mapping() {
            validate_primary_key(table_name, table.primary_key.as_ref())?;
            validate_mapping(table_name, table.mapping.as_ref())?;
        }

        if mode == &TableMode::HugeTable || table.resource_class == "large" || table.resource_class == "huge" {
            validate_chunk(table_name, table.chunk.as_ref())?;
        }

        for foreign_key in &table.foreign_keys {
            validate_foreign_key(table_name, foreign_key)?;
        }
        if table.columns.is_empty() {
            return Err(validation(format!("tables.{table_name}.columns"), "at least one column is required"));
        }
        for column in &table.columns {
            validate_column(table_name, column)?;
        }

        Ok(())
    }

    fn validate_mysql_source(&self, table_name: &str, source_name: &str) -> Result<(), ConfigError> {
        if self.resolved_mysql_sources().contains_key(source_name) {
            return Ok(());
        }
        Err(validation(
            format!("tables.{table_name}.mysql_source"),
            format!("unknown mysql source `{source_name}`"),
        ))
    }

    fn merge_from(&mut self, included: MigrationConfig) -> Result<(), ConfigError> {
        merge_option("project", &mut self.project, included.project)?;
        merge_option("runtime", &mut self.runtime, included.runtime)?;
        merge_option("mysql", &mut self.mysql, included.mysql)?;
        merge_option("postgres", &mut self.postgres, included.postgres)?;
        merge_option("paths", &mut self.paths, included.paths)?;
        merge_option("defaults", &mut self.defaults, included.defaults)?;
        merge_map("mysql_sources", &mut self.mysql_sources, included.mysql_sources)?;
        merge_map("resource_classes", &mut self.resource_classes, included.resource_classes)?;
        merge_map("tables", &mut self.tables, included.tables)?;
        merge_map("migration_groups", &mut self.migration_groups, included.migration_groups)?;
        Ok(())
    }
}

impl ConnectionFile {
    /// Validate a parsed connection file.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Validation`] when source names are invalid or a
    /// connection lacks enough information to build a DSN.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.mysql.is_some() && self.mysql_sources.contains_key(DEFAULT_MYSQL_SOURCE_NAME) {
            return Err(validation(
                "connection.mysql_sources.default",
                "cannot be defined while the mysql block is present",
            ));
        }

        for (name, connection) in self.all_mysql() {
            require_identifier("connection.mysql_sources", &name)?;
            connection.validate(&format!("connection.mysql_sources.{name}"))?;
        }
        if let Some(postgres) = &self.postgres {
            postgres.validate("connection.postgres")?;
        }
        Ok(())
    }

    #[must_use]
    pub fn all_mysql(&self) -> BTreeMap<String, ConnectionSettings> {
        let mut sources = BTreeMap::new();
        if let Some(mysql) = &self.mysql {
            sources.insert(DEFAULT_MYSQL_SOURCE_NAME.to_string(), mysql.clone());
        }
        for (name, connection) in &self.mysql_sources {
            sources.insert(name.clone(), connection.clone());
        }
        sources
    }

    #[must_use]
    pub fn sorted_mysql_names(&self) -> Vec<String> {
        self.all_mysql().keys().cloned().collect()
    }
}

impl ConnectionSettings {
    fn validate(&self, where_path: &str) -> Result<(), ConfigError> {
        if !is_blank(self.dsn.as_deref()) {
            return Ok(());
        }
        if is_blank(self.user.as_deref()) {
            return Err(validation(format!("{where_path}.user"), "is required when dsn is absent"));
        }
        if is_blank(self.database.as_deref()) {
            return Err(validation(
                format!("{where_path}.database"),
                "is required when dsn is absent",
            ));
        }
        Ok(())
    }

    #[must_use]
    pub fn mysql_dsn(&self) -> String {
        if let Some(dsn) = &self.dsn {
            if !dsn.trim().is_empty() {
                return dsn.clone();
            }
        }

        let host = self.host.as_deref().unwrap_or("127.0.0.1");
        let port = self.port.unwrap_or(3306);
        let user = self.user.as_deref().unwrap_or_default();
        let password = self.password.as_deref().unwrap_or_default();
        let database = self.database.as_deref().unwrap_or_default();

        let mut params = vec![
            ("charset".to_string(), "utf8mb4".to_string()),
            ("loc".to_string(), "UTC".to_string()),
        ];
        params.extend(self.params.iter().map(|(key, value)| (key.clone(), value.clone())));
        params.sort_by(|left, right| left.0.cmp(&right.0));
        let query = params
            .into_iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join("&");
        format!("{user}:{password}@tcp({host}:{port})/{database}?{query}")
    }

    pub fn postgres_dsn(&self) -> Result<String, ConfigError> {
        if let Some(dsn) = &self.dsn {
            if !dsn.trim().is_empty() {
                return Ok(dsn.clone());
            }
        }

        let host = self.host.as_deref().unwrap_or("127.0.0.1");
        let port = self.port.unwrap_or(5432);
        let user = self.user.as_deref().unwrap_or_default();
        let password = self.password.as_deref().unwrap_or_default();
        let database = self.database.as_deref().unwrap_or_default();

        let mut url = Url::parse("postgres://localhost").expect("static postgres URL must parse");
        url.set_username(user)
            .map_err(|_| validation("connection.postgres.user", "contains unsupported characters"))?;
        url.set_password(Some(password))
            .map_err(|_| validation("connection.postgres.password", "contains unsupported characters"))?;
        url.set_host(Some(host))
            .map_err(|_| validation("connection.postgres.host", "contains unsupported characters"))?;
        url.set_port(Some(port))
            .map_err(|_| validation("connection.postgres.port", "is invalid"))?;
        url.set_path(&format!("/{database}"));

        {
            let mut query = url.query_pairs_mut();
            query.append_pair("sslmode", self.sslmode.as_deref().unwrap_or("disable"));
            for (key, value) in &self.params {
                query.append_pair(key, value);
            }
        }

        Ok(url.into())
    }
}

impl TableMode {
    fn requires_mapping(&self) -> bool {
        matches!(
            self,
            Self::ParentWithMapping | Self::ChildWithMapping | Self::DetailWithMapping | Self::HugeTable
        )
    }
}

impl TableConfig {
    #[must_use]
    pub const fn cdc_delete_policy(&self) -> CdcDeletePolicy {
        self.cdc.delete_policy
    }
}

fn load_config_inner(path: &Path, visited: &mut BTreeSet<PathBuf>) -> Result<MigrationConfig, ConfigError> {
    let canonical_path = fs::canonicalize(path).map_err(|source| ConfigError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    if !visited.insert(canonical_path.clone()) {
        return Err(ConfigError::IncludeCycle { path: canonical_path });
    }

    let yaml = fs::read_to_string(&canonical_path).map_err(|source| ConfigError::Read {
        path: canonical_path.clone(),
        source,
    })?;
    let mut config: MigrationConfig = serde_yaml::from_str(&yaml).map_err(|source| ConfigError::Parse {
        path: canonical_path.clone(),
        source,
    })?;

    let base_dir = canonical_path.parent().unwrap_or_else(|| Path::new("."));
    for include in config.includes.clone() {
        for include_path in expand_include(base_dir, &include)? {
            let included = load_config_inner(&include_path, visited)?;
            config.merge_from(included)?;
        }
    }
    visited.remove(&canonical_path);

    Ok(config)
}

fn expand_include(base_dir: &Path, include: &str) -> Result<Vec<PathBuf>, ConfigError> {
    if !include.contains('*') {
        return Ok(vec![base_dir.join(include)]);
    }

    let include_path = Path::new(include);
    let Some(pattern) = include_path.file_name().and_then(|name| name.to_str()) else {
        return Err(ConfigError::UnsupportedIncludePattern {
            pattern: include.to_string(),
        });
    };
    let Some(directory) = include_path.parent() else {
        return Err(ConfigError::UnsupportedIncludePattern {
            pattern: include.to_string(),
        });
    };
    if pattern.matches('*').count() != 1 {
        return Err(ConfigError::UnsupportedIncludePattern {
            pattern: include.to_string(),
        });
    }

    let directory = base_dir.join(directory);
    let mut paths = Vec::new();
    for entry in fs::read_dir(&directory).map_err(|source| ConfigError::Read {
        path: directory.clone(),
        source,
    })? {
        let entry = entry.map_err(|source| ConfigError::Read {
            path: directory.clone(),
            source,
        })?;
        let file_name = entry.file_name();
        let file_name = file_name.to_string_lossy();
        if wildcard_match(pattern, &file_name) {
            paths.push(entry.path());
        }
    }
    paths.sort();
    Ok(paths)
}

fn wildcard_match(pattern: &str, value: &str) -> bool {
    let Some((prefix, suffix)) = pattern.split_once('*') else {
        return pattern == value;
    };
    value.starts_with(prefix) && value.ends_with(suffix)
}

fn merge_option<T>(kind: &'static str, target: &mut Option<T>, incoming: Option<T>) -> Result<(), ConfigError> {
    if let Some(value) = incoming {
        if target.is_some() {
            return Err(ConfigError::DuplicateIncludeEntry {
                kind,
                name: kind.to_string(),
            });
        }
        *target = Some(value);
    }
    Ok(())
}

fn merge_map<T>(
    kind: &'static str,
    target: &mut BTreeMap<String, T>,
    incoming: BTreeMap<String, T>,
) -> Result<(), ConfigError> {
    for (key, value) in incoming {
        if target.insert(key.clone(), value).is_some() {
            return Err(ConfigError::DuplicateIncludeEntry { kind, name: key });
        }
    }
    Ok(())
}

fn is_blank(value: Option<&str>) -> bool {
    value.is_none_or(|value| value.trim().is_empty())
}

fn validate_primary_key(table_name: &str, primary_key: Option<&PrimaryKeyConfig>) -> Result<(), ConfigError> {
    let primary_key = primary_key.ok_or_else(|| {
        validation(
            format!("tables.{table_name}.primary_key"),
            "primary_key is required for mapping modes",
        )
    })?;
    require_identifier(format!("tables.{table_name}.primary_key.source"), &primary_key.source)?;
    require_identifier(format!("tables.{table_name}.primary_key.target"), &primary_key.target)?;
    Ok(())
}

fn validate_mapping(table_name: &str, mapping: Option<&MappingConfig>) -> Result<(), ConfigError> {
    let mapping = mapping.ok_or_else(|| {
        validation(
            format!("tables.{table_name}.mapping"),
            "mapping is required for mapping modes",
        )
    })?;
    require_identifier_path(format!("tables.{table_name}.mapping.table"), &mapping.table)?;
    require_identifier(format!("tables.{table_name}.mapping.old_column"), &mapping.old_column)?;
    require_identifier(format!("tables.{table_name}.mapping.new_column"), &mapping.new_column)?;
    Ok(())
}

fn validate_chunk(table_name: &str, chunk: Option<&ChunkConfig>) -> Result<(), ConfigError> {
    let chunk = chunk.ok_or_else(|| validation(format!("tables.{table_name}.chunk"), "chunk config is required"))?;
    let chunk_type = chunk
        .chunk_type
        .as_ref()
        .ok_or_else(|| validation(format!("tables.{table_name}.chunk.type"), "chunk type is required"))?;
    match chunk_type {
        ChunkType::IdRange | ChunkType::DateRange | ChunkType::UuidHashRange => {
            let Some(column) = &chunk.column else {
                return Err(validation(format!("tables.{table_name}.chunk.column"), "column is required"));
            };
            require_identifier(format!("tables.{table_name}.chunk.column"), column)?;
        }
        ChunkType::ParentDateRange => {
            require_optional_string(format!("tables.{table_name}.chunk.parent_table"), chunk.parent_table.as_deref())?;
            require_optional_string(
                format!("tables.{table_name}.chunk.parent_date_column"),
                chunk.parent_date_column.as_deref(),
            )?;
            require_optional_string(
                format!("tables.{table_name}.chunk.parent_join_column"),
                chunk.parent_join_column.as_deref(),
            )?;
        }
        ChunkType::CustomSql => {
            let sql = chunk
                .sql
                .as_deref()
                .ok_or_else(|| validation(format!("tables.{table_name}.chunk.sql"), "sql is required"))?;
            require_safe_operator_sql(format!("tables.{table_name}.chunk.sql"), sql)?;
        }
    }
    Ok(())
}

fn validate_foreign_key(table_name: &str, foreign_key: &ForeignKeyConfig) -> Result<(), ConfigError> {
    require_identifier(format!("tables.{table_name}.foreign_keys.source_column"), &foreign_key.source_column)?;
    require_identifier(format!("tables.{table_name}.foreign_keys.target_column"), &foreign_key.target_column)?;
    require_identifier_path(format!("tables.{table_name}.foreign_keys.mapping_table"), &foreign_key.mapping_table)?;
    require_identifier(
        format!("tables.{table_name}.foreign_keys.mapping_old_column"),
        &foreign_key.mapping_old_column,
    )?;
    require_identifier(
        format!("tables.{table_name}.foreign_keys.mapping_new_column"),
        &foreign_key.mapping_new_column,
    )?;
    Ok(())
}

fn validate_column(table_name: &str, column: &ColumnConfig) -> Result<(), ConfigError> {
    require_identifier(format!("tables.{table_name}.columns.target"), &column.target)?;
    let kind = column
        .kind
        .as_ref()
        .ok_or_else(|| validation(format!("tables.{table_name}.columns.kind"), "column kind is required"))?;

    match kind {
        ColumnKind::Direct | ColumnKind::PrimaryKeyMapping | ColumnKind::ForeignKeyMapping => {
            let Some(source) = &column.source else {
                return Err(validation(
                    format!("tables.{table_name}.columns.source"),
                    "source is required for this column kind",
                ));
            };
            require_identifier(format!("tables.{table_name}.columns.source"), source)?;
        }
        ColumnKind::Expression => {
            let expression = column.expression.as_deref().ok_or_else(|| {
                validation(
                    format!("tables.{table_name}.columns.expression"),
                    "expression is required for expression columns",
                )
            })?;
            if let Some(source) = &column.source {
                require_identifier(format!("tables.{table_name}.columns.source"), source)?;
            }
            require_safe_operator_sql(format!("tables.{table_name}.columns.expression"), expression)?;
        }
    }
    Ok(())
}

fn validate_optional_identifier_path(path: impl Into<String>, value: Option<&str>) -> Result<(), ConfigError> {
    if let Some(value) = value {
        require_identifier_path(path, value)?;
    }
    Ok(())
}

fn require_optional_string(path: impl Into<String>, value: Option<&str>) -> Result<(), ConfigError> {
    let path = path.into();
    let Some(value) = value else {
        return Err(validation(path, "value is required"));
    };
    require_identifier(path, value)
}

fn require_non_empty(path: impl Into<String>, value: &str) -> Result<(), ConfigError> {
    let path = path.into();
    if value.trim().is_empty() {
        return Err(validation(path, "must not be empty"));
    }
    Ok(())
}

fn require_identifier(path: impl Into<String>, value: &str) -> Result<(), ConfigError> {
    let path = path.into();
    if !is_valid_identifier(value) {
        return Err(validation(path, format!("invalid identifier `{value}`")));
    }
    Ok(())
}

fn require_identifier_path(path: impl Into<String>, value: &str) -> Result<(), ConfigError> {
    let path = path.into();
    if value.split('.').all(is_valid_identifier) {
        return Ok(());
    }
    Err(validation(path, format!("invalid identifier path `{value}`")))
}

fn is_valid_identifier(value: &str) -> bool {
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first == '_' || first.is_ascii_alphabetic()) && chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric())
}

fn require_safe_operator_sql(path: impl Into<String>, sql: &str) -> Result<(), ConfigError> {
    let path = path.into();
    let lowered = sql.to_ascii_lowercase();
    let dangerous = [";", "--", "/*", "*/", " drop ", " truncate ", " alter ", " create ", " grant ", " revoke "];
    if dangerous.iter().any(|pattern| lowered.contains(pattern)) {
        return Err(validation(path, "operator-supplied SQL contains a forbidden pattern"));
    }
    Ok(())
}

fn validation(path: impl Into<String>, message: impl Into<String>) -> ConfigError {
    ConfigError::Validation {
        path: path.into(),
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Mutex, OnceLock};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn env_lock() -> &'static Mutex<()> {
        static ENV_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        ENV_LOCK.get_or_init(|| Mutex::new(()))
    }

    #[test]
    fn loads_valid_minimal_config() -> Result<(), ConfigError> {
        let config = load_config_str(valid_config())?;

        assert_eq!(config.project.as_ref().map(|project| project.name.as_str()), Some("demo"));
        assert!(config.tables.contains_key("users"));
        Ok(())
    }

    #[test]
    fn rejects_source_filter_with_semicolon() {
        let yaml = valid_config().replace("source_filter: \"active = 1\"", "source_filter: \"active = 1; drop table users\"");

        let error = load_config_str(&yaml).expect_err("source filter with semicolon must fail");

        assert!(error.to_string().contains("operator-supplied SQL"));
    }

    #[test]
    fn rejects_mapping_mode_without_mapping() {
        let yaml = valid_config().replace(
            "    mapping:\n      table: migration.map_users\n      old_column: old_id\n      new_column: new_id\n",
            "",
        );

        let error = load_config_str(&yaml).expect_err("missing mapping must fail");

        assert!(error.to_string().contains("mapping is required"));
    }

    #[test]
    fn rejects_unknown_mysql_source() {
        let yaml = valid_config().replace("mysql_source: default", "mysql_source: archive");

        let error = load_config_str(&yaml).expect_err("unknown source must fail");

        assert!(error.to_string().contains("unknown mysql source `archive`"));
    }

    #[test]
    fn rejects_foreign_key_with_invalid_identifier() {
        let yaml = r#"
project: { name: demo }
runtime: { max_parallel_tables: 1 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
resource_classes:
  small: { max_parallel_tables: 1, max_parallel_chunks: 1 }
tables:
  transactions:
    source_table: transactions
    target_table: transactions
    mysql_source: default
    mode: parent_with_mapping
    resource_class: small
    primary_key: { source: id, target: id }
    mapping: { table: migration.map_transactions, old_column: old_id, new_column: new_id }
    foreign_keys:
      - { source_column: "user id", target_column: user_id, mapping_table: migration.map_users, mapping_old_column: old_id, mapping_new_column: new_id, nullable: false }
    columns:
      - { source: id, target: id, kind: primary_key_mapping }
"#;

        let error = load_config_str(yaml).expect_err("invalid FK identifier must fail");

        assert!(error.to_string().contains("foreign_keys.source_column"));
        assert!(error.to_string().contains("invalid identifier"));
    }

    #[test]
    fn rejects_large_table_without_chunk() {
        let yaml = r#"
project: { name: demo }
runtime: { max_parallel_tables: 1 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
resource_classes:
  large: { max_parallel_tables: 1, max_parallel_chunks: 4 }
tables:
  events:
    source_table: events
    target_table: events
    mysql_source: default
    mode: direct_copy
    resource_class: large
    columns:
      - { source: id, target: id, kind: direct }
"#;

        let error = load_config_str(yaml).expect_err("large table without chunk must fail");

        assert!(error.to_string().contains("chunk config is required"));
    }

    #[test]
    fn validates_resource_class_limits_and_references() {
        // A resource class must declare clear table/chunk limits (> 0).
        let zero_limit = r#"
project: { name: demo }
runtime: { max_parallel_tables: 1 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
resource_classes:
  small: { max_parallel_tables: 0, max_parallel_chunks: 1 }
tables:
  events:
    source_table: events
    target_table: events
    mysql_source: default
    mode: direct_copy
    resource_class: small
    columns: [{ source: id, target: id, kind: direct }]
"#;
        let error = load_config_str(zero_limit).expect_err("zero table limit must fail");
        assert!(error.to_string().contains("resource_classes.small.max_parallel_tables"));

        // A table must reference a defined resource class.
        let unknown = r#"
project: { name: demo }
runtime: { max_parallel_tables: 1 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
resource_classes:
  small: { max_parallel_tables: 1, max_parallel_chunks: 1 }
tables:
  events:
    source_table: events
    target_table: events
    mysql_source: default
    mode: direct_copy
    resource_class: gigantic
    columns: [{ source: id, target: id, kind: direct }]
"#;
        let error = load_config_str(unknown).expect_err("unknown resource class must fail");
        assert!(error.to_string().contains("unknown resource class"));
    }

    #[test]
    fn aggregates_all_validation_problems_like_go() {
        // Several independent problems must be reported together in one pass,
        // framed as a `config invalid (N problems)` report.
        let yaml = r#"
project: { name: "" }
runtime: { max_parallel_tables: 0 }
postgres: { dsn_env: "" }
"#;
        let error = load_config_str(yaml).expect_err("invalid config must fail");
        let text = error.to_string();
        assert!(text.starts_with("config invalid ("), "got: {text}");
        assert!(text.contains("project.name"), "got: {text}");
        assert!(text.contains("runtime.max_parallel_tables"), "got: {text}");
        assert!(text.contains("postgres.dsn_env"), "got: {text}");
        assert!(text.contains("at least one mysql source"), "got: {text}");
        assert!(text.contains("resource_classes"), "got: {text}");
        assert!(text.contains("tables"), "got: {text}");
    }

    #[test]
    fn loads_conventional_resource_classes_with_limits() -> Result<(), ConfigError> {
        // The conventional small/medium/large/huge classes load with clear
        // per-class table/chunk limits. Classes are fully config-driven, not a
        // hardcoded required set.
        let yaml = r#"
project: { name: demo }
runtime: { max_parallel_tables: 4 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
resource_classes:
  small:  { max_parallel_tables: 8, max_parallel_chunks: 1 }
  medium: { max_parallel_tables: 4, max_parallel_chunks: 2 }
  large:  { max_parallel_tables: 2, max_parallel_chunks: 4 }
  huge:   { max_parallel_tables: 1, max_parallel_chunks: 8 }
tables:
  big:
    source_table: big
    target_table: big
    mysql_source: default
    mode: direct_copy
    resource_class: huge
    chunk: { type: id_range, column: id, size: 100000 }
    columns: [{ source: id, target: id, kind: direct }]
"#;
        let config = load_config_str(yaml)?;
        assert_eq!(config.resource_classes.len(), 4);
        assert_eq!(
            config.resource_classes.get("huge").and_then(|class| class.max_parallel_chunks),
            Some(8)
        );
        Ok(())
    }

        #[test]
        fn loads_cdc_delete_policy() -> Result<(), ConfigError> {
                let yaml = r#"
project: { name: demo }
runtime: { max_parallel_tables: 1 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
resource_classes:
    small: { max_parallel_tables: 1, max_parallel_chunks: 1 }
tables:
    users_apply:
        source_table: users
        target_table: users
        mode: cdc_apply
        resource_class: small
        cdc:
            delete_policy: apply
        columns:
            - { source: id, target: id, kind: direct }
"#;

                let config = load_config_str(yaml)?;

                assert_eq!(
                        config.tables.get("users_apply").map(TableConfig::cdc_delete_policy),
                        Some(CdcDeletePolicy::Apply)
                );
                Ok(())
        }

    #[test]
    fn merges_includes_in_deterministic_order() -> Result<(), Box<dyn std::error::Error>> {
        let root = unique_temp_dir("migrator-config-include")?;
        fs::create_dir(root.join("tables"))?;
        fs::write(
            root.join("migration.yaml"),
            r#"
project: { name: demo }
runtime: { max_parallel_tables: 2 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
resource_classes:
  small: { max_parallel_tables: 2, max_parallel_chunks: 1 }
includes:
  - tables/*.yaml
"#,
        )?;
        fs::write(
            root.join("tables/200_orders.yaml"),
            r#"
tables:
  orders:
    source_table: orders
    target_table: orders
    mysql_source: default
    mode: direct_copy
    resource_class: small
    columns:
      - { source: id, target: id, kind: direct }
"#,
        )?;
        fs::write(
            root.join("tables/100_users.yaml"),
            r#"
tables:
  users:
    source_table: users
    target_table: users
    mysql_source: default
    mode: direct_copy
    resource_class: small
    columns:
      - { source: id, target: id, kind: direct }
"#,
        )?;

        let config = load_config(root.join("migration.yaml"))?;
        let table_names = config.tables.keys().cloned().collect::<Vec<_>>();

        assert_eq!(table_names, vec!["orders".to_string(), "users".to_string()]);

        fs::remove_dir_all(root)?;
        Ok(())
    }

        #[test]
        fn loads_optional_connection_file() -> Result<(), Box<dyn std::error::Error>> {
                let root = unique_temp_dir("migrator-config-connection")?;
                let path = root.join("connection.yaml");
                fs::write(
                        &path,
                        r#"
postgres: { host: pg, user: pu, password: pp, database: dst }
mysql_sources:
    default: { host: m1, user: mu, password: mp, database: src }
    pelanggan: { host: m2, user: mu, password: mp, database: pel }
"#,
                )?;

                let file = load_connection_file(&path)?.expect("connection file must load");

                assert_eq!(file.sorted_mysql_names(), vec!["default".to_string(), "pelanggan".to_string()]);
                assert_eq!(file.postgres.as_ref().and_then(|postgres| postgres.host.as_deref()), Some("pg"));

                fs::remove_dir_all(root)?;
                Ok(())
        }

        #[test]
        fn applies_connection_file_and_synthesizes_sources() -> Result<(), Box<dyn std::error::Error>> {
            let _guard = env_lock().lock().expect("env lock");
                let mut config = load_config_no_validate_str(
                        r#"
project: { name: demo }
runtime: { max_parallel_tables: 2 }
resource_classes:
    medium: { max_parallel_tables: 2, max_parallel_chunks: 2 }
tables:
    users:
        source_table: users
        target_table: users
        mode: parent_with_mapping
        resource_class: medium
        primary_key: { source: id_user, target: id }
        mapping: { table: migration.map_user, old_column: old_id_user, new_column: new_user_id }
        chunk: { type: id_range, column: id_user, size: 100 }
        mysql_source: pelanggan
        columns:
            - { source: id_user, target: id, kind: primary_key_mapping }
"#,
                )?;
                let connection_file = load_connection_file_str(
                        r#"
postgres: { host: pg, user: pu, password: pp, database: dst }
mysql_sources:
    pelanggan: { host: m2, user: mu, password: mp, database: pel }
"#,
                )?;

                let assignments = config.apply_connection_file(&connection_file)?;
                validate_config(&config)?;

                assert_eq!(config.postgres.as_ref().and_then(|postgres| postgres.dsn_env.as_deref()), Some("POSTGRES_DSN"));
                assert_eq!(config.mysql_sources.get("pelanggan").and_then(|mysql| mysql.dsn_env.as_deref()), Some("MYSQL_PELANGGAN_DSN"));
                assert!(assignments.iter().any(|assignment| assignment.name == "MYSQL_PELANGGAN_DSN"));
                std::env::remove_var("MYSQL_PELANGGAN_DSN");
                std::env::remove_var("POSTGRES_DSN");
                Ok(())
        }

        #[test]
        fn rejects_connection_default_source_clash() {
                let error = load_connection_file_str(
                        r#"
mysql: { host: m1, user: mu, password: mp, database: src }
mysql_sources:
    default: { host: m2, user: mu, password: mp, database: other }
"#,
                )
                .expect_err("default clash must fail");

                assert!(error.to_string().contains("cannot be defined while the mysql block is present"));
        }

        #[test]
        fn postgres_dsn_percent_encodes_password() -> Result<(), ConfigError> {
                let settings = ConnectionSettings {
                        host: Some("h".to_string()),
                        port: Some(5433),
                        user: Some("u".to_string()),
                        password: Some("p@s/s:x".to_string()),
                        database: Some("db".to_string()),
                        sslmode: Some("require".to_string()),
                        ..ConnectionSettings::default()
                };
                let dsn = settings.postgres_dsn()?;

                assert!(!dsn.contains("p@s/s:x"));
                assert!(dsn.contains("sslmode=require"));
                Ok(())
        }

    fn valid_config() -> &'static str {
        r#"
project:
  name: demo
runtime:
  max_parallel_tables: 4
mysql:
  dsn_env: MYSQL_DSN
postgres:
  dsn_env: POSTGRES_DSN
resource_classes:
  small:
    max_parallel_tables: 2
    max_parallel_chunks: 1
tables:
  users:
    source_table: users
    target_table: users
    source_filter: "active = 1"
    mysql_source: default
    mode: parent_with_mapping
    resource_class: small
    primary_key:
      source: id
      target: id
      source_type: int
      target_type: uuid
      strategy: uuidv7
    mapping:
      table: migration.map_users
      old_column: old_id
      new_column: new_id
    columns:
      - { source: id, target: id, kind: primary_key_mapping }
      - { source: name, target: name, kind: direct }
      - { target: migrated_at, kind: expression, expression: "now()" }
"#
    }

    fn load_connection_file_str(yaml: &str) -> Result<ConnectionFile, ConfigError> {
        let file: ConnectionFile = serde_yaml::from_str(yaml).map_err(|source| ConfigError::ParseConnection {
            path: PathBuf::from("<memory>"),
            source,
        })?;
        file.validate()?;
        Ok(file)
    }

    fn load_config_no_validate_str(yaml: &str) -> Result<MigrationConfig, ConfigError> {
        let mut config: MigrationConfig = serde_yaml::from_str(yaml).map_err(|source| ConfigError::Parse {
            path: PathBuf::from("<memory>"),
            source,
        })?;
        config.apply_defaults();
        Ok(config)
    }

    fn unique_temp_dir(prefix: &str) -> Result<PathBuf, std::io::Error> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        let path = std::env::temp_dir().join(format!("{prefix}-{nanos}"));
        fs::create_dir(&path)?;
        Ok(path)
    }
}