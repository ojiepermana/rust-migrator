//! Source-side planning for MySQL reads and chunk templates.

use std::collections::BTreeMap;
use std::env;

use chrono::{Datelike, Duration, Months, NaiveDate, NaiveDateTime};
use migrator_config::{ChunkType, MigrationConfig, TableConfig, TableMode};
use migrator_sqlbuilder::{build_source_read_sql, SourceReadPredicate, SourceReadSpec, SqlBuilderError};
use mysql::{prelude::Queryable, Opts, Pool};
use serde::{Deserialize, Serialize};
use thiserror::Error;

const DEFAULT_STREAM_BATCH_ROWS: u64 = 10_000;
const DEFAULT_MYSQL_MAX_OPEN_CONNECTIONS: u32 = 8;
const DEFAULT_MYSQL_MAX_IDLE_CONNECTIONS: u32 = 4;

/// Resolved connection settings for a MySQL source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MySqlConnectionSpec {
    pub name: String,
    pub dsn_env: String,
    pub dsn: String,
    pub max_open_connections: u32,
    pub max_idle_connections: u32,
}

/// High-level runtime bundle for a table source plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceExecutionPlan {
    pub connection: MySqlConnectionSpec,
    pub table: SourceTablePlan,
    pub chunks: Vec<RuntimeSourceChunk>,
}

/// Typed runtime parameter values used by chunked MySQL reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChunkParameterValue {
    Unsigned(u64),
    Text(String),
}

impl ChunkParameterValue {
    #[must_use]
    pub fn display_value(&self) -> String {
        match self {
            Self::Unsigned(value) => value.to_string(),
            Self::Text(value) => value.clone(),
        }
    }
}

/// Structured chunk predicate that later SQL builders can compile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChunkPredicate {
    FullTable,
    IdRange {
        column: String,
        size: u64,
    },
    DateRange {
        column: String,
        size: u64,
        unit: String,
    },
    ParentDateRange {
        parent_table: String,
        parent_date_column: String,
        parent_join_column: String,
        size: u64,
        unit: String,
    },
    UuidHashRange {
        column: String,
        buckets: u64,
    },
    CustomSql {
        sql: String,
    },
}

/// Streaming contract for a source read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadContract {
    pub projection: Vec<String>,
    pub order_by: Vec<String>,
    pub predicate: ChunkPredicate,
    pub source_filter: Option<String>,
    pub stream_batch_rows: u64,
    pub sql: String,
}

/// Logical source read strategy for a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChunkStrategy {
    FullTable,
    IdRange,
    DateRange,
    ParentDateRange,
    UuidHashRange,
    CustomSql,
}

impl ChunkStrategy {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FullTable => "full_table",
            Self::IdRange => "id_range",
            Self::DateRange => "date_range",
            Self::ParentDateRange => "parent_date_range",
            Self::UuidHashRange => "uuid_hash_range",
            Self::CustomSql => "custom_sql",
        }
    }
}

/// Stable chunk identifier used by jobs/checkpoints.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ChunkKey(pub String);

/// A single deterministic source read template.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceChunkSpec {
    pub key: ChunkKey,
    pub mysql_source: String,
    pub source_table: String,
    pub strategy: ChunkStrategy,
    pub boundary_label: String,
    pub source_filter: Option<String>,
    pub read_contract: ReadContract,
}

/// A concrete runtime chunk with materialized boundary parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeSourceChunk {
    pub key: ChunkKey,
    pub mysql_source: String,
    pub source_table: String,
    pub strategy: ChunkStrategy,
    pub boundary_label: String,
    pub source_filter: Option<String>,
    pub read_contract: ReadContract,
    pub parameters: BTreeMap<String, ChunkParameterValue>,
}

/// The full source-side execution plan for a table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceTablePlan {
    pub table: String,
    pub mode: String,
    pub mysql_source: String,
    pub source_table: String,
    pub chunks: Vec<SourceChunkSpec>,
}

/// Errors returned while building source-side execution plans.
#[derive(Debug, Error)]
pub enum SourcePlanError {
    #[error("unknown table `{table}`")]
    UnknownTable { table: String },
    #[error("table `{table}` is missing mysql_source")]
    MissingMySqlSource { table: String },
    #[error("mysql source `{source_name}` is missing dsn_env")]
    MissingDsnEnv { source_name: String },
    #[error("environment variable `{env_name}` for mysql source `{source_name}` is not set")]
    MissingDsnValue { source_name: String, env_name: String },
    #[error("table `{table}` chunk config is missing type")]
    MissingChunkType { table: String },
    #[error("table `{table}` chunk config is missing field `{field}`")]
    MissingChunkField { table: String, field: &'static str },
    #[error("table `{table}` chunk unit `{unit}` is unsupported")]
    UnsupportedChunkUnit { table: String, unit: String },
    #[error("table `{table}` has invalid numeric boundary `{value}`")]
    InvalidNumericBoundary { table: String, value: String },
    #[error("table `{table}` has invalid temporal boundary `{value}`")]
    InvalidTemporalBoundary { table: String, value: String },
    #[error("invalid MySQL DSN for source `{source_name}`: {source}")]
    InvalidMySqlDsn {
        source_name: String,
        #[source]
        source: mysql::UrlError,
    },
    #[error("failed to connect to MySQL source `{source_name}`: {source}")]
    MySqlConnection {
        source_name: String,
        #[source]
        source: mysql::Error,
    },
    #[error("failed to discover chunk bounds for table `{table}`: {source}")]
    MySqlDiscovery {
        table: String,
        #[source]
        source: mysql::Error,
    },
    #[error(transparent)]
    Sql(#[from] SqlBuilderError),
}

/// Resolve all configured MySQL sources against the current process environment.
///
/// # Errors
///
/// Returns [`SourcePlanError`] when a configured source is missing its DSN env
/// name or the referenced environment variable is absent.
pub fn resolve_mysql_connections(
    config: &MigrationConfig,
) -> Result<BTreeMap<String, MySqlConnectionSpec>, SourcePlanError> {
    config
        .resolved_mysql_sources()
        .into_iter()
        .map(|(name, source)| {
            let Some(dsn_env) = source.dsn_env else {
                return Err(SourcePlanError::MissingDsnEnv {
                    source_name: name.clone(),
                });
            };
            let dsn = env::var(&dsn_env).map_err(|_| SourcePlanError::MissingDsnValue {
                source_name: name.clone(),
                env_name: dsn_env.clone(),
            })?;
            Ok((
                name.clone(),
                MySqlConnectionSpec {
                    name,
                    dsn_env,
                    dsn,
                    max_open_connections: source
                        .max_open_connections
                        .unwrap_or(DEFAULT_MYSQL_MAX_OPEN_CONNECTIONS),
                    max_idle_connections: source
                        .max_idle_connections
                        .unwrap_or(DEFAULT_MYSQL_MAX_IDLE_CONNECTIONS),
                },
            ))
        })
        .collect()
}

/// Build source plans paired with resolved connection settings.
///
/// # Errors
///
/// Returns [`SourcePlanError`] when either planning or connection resolution
/// fails.
pub fn build_runtime_source_plans(
    config: &MigrationConfig,
) -> Result<BTreeMap<String, SourceExecutionPlan>, SourcePlanError> {
    let connections = resolve_mysql_connections(config)?;
    build_source_plans(config)?
        .into_iter()
        .map(|(table_name, table)| {
            let connection = connections
                .get(&table.mysql_source)
                .cloned()
                .ok_or(SourcePlanError::MissingMySqlSource {
                    table: table_name.clone(),
                })?;
            Ok((
                table_name,
                SourceExecutionPlan {
                    connection,
                    chunks: runtime_chunks_from_templates(&table),
                    table,
                },
            ))
        })
        .collect()
}

/// Build source plans with live chunk discovery against the configured MySQL sources.
///
/// # Errors
///
/// Returns [`SourcePlanError`] when planning, connection resolution, or range
/// discovery fails.
pub fn discover_runtime_source_plans(
    config: &MigrationConfig,
) -> Result<BTreeMap<String, SourceExecutionPlan>, SourcePlanError> {
    let connections = resolve_mysql_connections(config)?;
    let source_plans = build_source_plans(config)?;
    let mut pools: BTreeMap<String, Pool> = BTreeMap::new();

    source_plans
        .into_iter()
        .map(|(table_name, table)| {
            let connection = connections
                .get(&table.mysql_source)
                .cloned()
                .ok_or(SourcePlanError::MissingMySqlSource {
                    table: table_name.clone(),
                })?;
            let pool = if let Some(pool) = pools.get(&connection.name) {
                pool.clone()
            } else {
                let pool = mysql_pool(&connection)?;
                pools.insert(connection.name.clone(), pool.clone());
                pool
            };
            let chunks = discover_table_chunks(&table, &pool)?;

            Ok((
                table_name,
                SourceExecutionPlan {
                    connection,
                    table,
                    chunks,
                },
            ))
        })
        .collect()
}

/// Build source plans for every configured table.
///
/// # Errors
///
/// Returns [`SourcePlanError`] when a table cannot be converted into a source
/// read template.
pub fn build_source_plans(config: &MigrationConfig) -> Result<BTreeMap<String, SourceTablePlan>, SourcePlanError> {
    config
        .tables
        .keys()
        .map(|table_name| build_source_plan(config, table_name).map(|plan| (table_name.clone(), plan)))
        .collect()
}

/// Build a deterministic source read plan for a single table.
///
/// # Errors
///
/// Returns [`SourcePlanError`] when the table is missing required chunk fields.
pub fn build_source_plan(config: &MigrationConfig, table_name: &str) -> Result<SourceTablePlan, SourcePlanError> {
    let Some(table) = config.tables.get(table_name) else {
        return Err(SourcePlanError::UnknownTable {
            table: table_name.to_string(),
        });
    };
    let Some(mysql_source) = table.mysql_source.clone() else {
        return Err(SourcePlanError::MissingMySqlSource {
            table: table_name.to_string(),
        });
    };

    Ok(SourceTablePlan {
        table: table_name.to_string(),
        mode: table_mode_label(table.mode.as_ref()),
        mysql_source: mysql_source.clone(),
        source_table: table.source_table.clone(),
        chunks: build_chunk_specs(config, table_name, &mysql_source, table)?,
    })
}

fn build_chunk_specs(
    config: &MigrationConfig,
    table_name: &str,
    mysql_source: &str,
    table: &TableConfig,
) -> Result<Vec<SourceChunkSpec>, SourcePlanError> {
    let projection = source_projection(table);

    let Some(chunk) = table.chunk.as_ref() else {
        let boundary_label = format!("table={}", table.source_table);
        let predicate = ChunkPredicate::FullTable;
        let read_contract = build_read_contract(config, table_name, table, projection, predicate.clone())?;
        return Ok(vec![SourceChunkSpec {
            key: build_chunk_key(table_name, mysql_source, ChunkStrategy::FullTable, &boundary_label),
            mysql_source: mysql_source.to_string(),
            source_table: table.source_table.clone(),
            strategy: ChunkStrategy::FullTable,
            boundary_label,
            source_filter: table.source_filter.clone(),
            read_contract,
        }]);
    };

    let Some(chunk_type) = chunk.chunk_type.as_ref() else {
        return Err(SourcePlanError::MissingChunkType {
            table: table_name.to_string(),
        });
    };

    let (strategy, boundary_label, predicate) = match chunk_type {
        ChunkType::IdRange => {
            let column = chunk.column.as_deref().ok_or(SourcePlanError::MissingChunkField {
                table: table_name.to_string(),
                field: "column",
            })?;
            let size = non_zero_chunk_size(chunk.size);
            (
                ChunkStrategy::IdRange,
                format!("column={column}:size={size}"),
                ChunkPredicate::IdRange {
                    column: column.to_string(),
                    size,
                },
            )
        }
        ChunkType::DateRange => {
            let column = chunk.column.as_deref().ok_or(SourcePlanError::MissingChunkField {
                table: table_name.to_string(),
                field: "column",
            })?;
            let size = non_zero_chunk_size(chunk.size);
            (
                ChunkStrategy::DateRange,
                format!(
                    "column={column}:size={}:unit={}",
                    size,
                    chunk.unit.as_deref().unwrap_or("unspecified")
                ),
                ChunkPredicate::DateRange {
                    column: column.to_string(),
                    size,
                    unit: chunk.unit.clone().unwrap_or_else(|| "unspecified".to_string()),
                },
            )
        }
        ChunkType::ParentDateRange => {
            let parent_table = chunk.parent_table.as_deref().ok_or(SourcePlanError::MissingChunkField {
                table: table_name.to_string(),
                field: "parent_table",
            })?;
            let parent_date_column =
                chunk
                    .parent_date_column
                    .as_deref()
                    .ok_or(SourcePlanError::MissingChunkField {
                        table: table_name.to_string(),
                        field: "parent_date_column",
                    })?;
            let parent_join_column =
                chunk
                    .parent_join_column
                    .as_deref()
                    .ok_or(SourcePlanError::MissingChunkField {
                        table: table_name.to_string(),
                        field: "parent_join_column",
                    })?;
            let size = non_zero_chunk_size(chunk.size);
            (
                ChunkStrategy::ParentDateRange,
                format!(
                    "parent={parent_table}:date={parent_date_column}:join={parent_join_column}:size={}:unit={}",
                    size,
                    chunk.unit.as_deref().unwrap_or("unspecified")
                ),
                ChunkPredicate::ParentDateRange {
                    parent_table: parent_table.to_string(),
                    parent_date_column: parent_date_column.to_string(),
                    parent_join_column: parent_join_column.to_string(),
                    size,
                    unit: chunk.unit.clone().unwrap_or_else(|| "unspecified".to_string()),
                },
            )
        }
        ChunkType::UuidHashRange => {
            let column = chunk.column.as_deref().ok_or(SourcePlanError::MissingChunkField {
                table: table_name.to_string(),
                field: "column",
            })?;
            let buckets = non_zero_chunk_size(chunk.size);
            (
                ChunkStrategy::UuidHashRange,
                format!("column={column}:buckets={buckets}"),
                ChunkPredicate::UuidHashRange {
                    column: column.to_string(),
                    buckets,
                },
            )
        }
        ChunkType::CustomSql => {
            let sql = chunk.sql.as_deref().ok_or(SourcePlanError::MissingChunkField {
                table: table_name.to_string(),
                field: "sql",
            })?;
            (
                ChunkStrategy::CustomSql,
                format!("sql={}", sql.replace(char::is_whitespace, " ").trim()),
                ChunkPredicate::CustomSql {
                    sql: sql.to_string(),
                },
            )
        }
    };

    let read_contract = build_read_contract(config, table_name, table, projection, predicate.clone())?;

    Ok(vec![SourceChunkSpec {
        key: build_chunk_key(table_name, mysql_source, strategy, &boundary_label),
        mysql_source: mysql_source.to_string(),
        source_table: table.source_table.clone(),
        strategy,
        boundary_label,
        source_filter: table.source_filter.clone(),
        read_contract,
    }])
}

fn build_read_contract(
    config: &MigrationConfig,
    _table_name: &str,
    table: &TableConfig,
    projection: Vec<String>,
    predicate: ChunkPredicate,
) -> Result<ReadContract, SourcePlanError> {
    let order_by = read_ordering(table, &predicate);
    let sql = build_source_read_sql(&SourceReadSpec {
        source_table: table.source_table.clone(),
        projection: projection.clone(),
        source_filter: table.source_filter.clone(),
        predicate: sql_read_predicate(config, &predicate),
        order_by: order_by.clone(),
    })?;

    Ok(ReadContract {
        projection,
        order_by,
        predicate,
        source_filter: table.source_filter.clone(),
        stream_batch_rows: DEFAULT_STREAM_BATCH_ROWS,
        sql,
    })
}

fn sql_read_predicate(config: &MigrationConfig, predicate: &ChunkPredicate) -> SourceReadPredicate {
    match predicate {
        ChunkPredicate::FullTable => SourceReadPredicate::FullTable,
        ChunkPredicate::IdRange { column, .. } | ChunkPredicate::DateRange { column, .. } => {
            SourceReadPredicate::Range {
                column: column.clone(),
                lower_bound_param: "chunk_start".to_string(),
                upper_bound_param: "chunk_end".to_string(),
            }
        }
        ChunkPredicate::ParentDateRange {
            parent_table,
            parent_date_column,
            parent_join_column,
            ..
        } => SourceReadPredicate::ParentRange {
            parent_table: parent_table.clone(),
            parent_date_column: parent_date_column.clone(),
            parent_join_column: parent_join_column.clone(),
            parent_key_column: find_table_by_name_or_source_table(config, parent_table)
                .and_then(|table| table.primary_key.as_ref().map(|primary_key| primary_key.source.clone()))
                .unwrap_or_else(|| parent_join_column.clone()),
            lower_bound_param: "chunk_start".to_string(),
            upper_bound_param: "chunk_end".to_string(),
        },
        ChunkPredicate::UuidHashRange { column, buckets } => SourceReadPredicate::HashBucket {
            column: column.clone(),
            buckets: *buckets,
            bucket_param: "bucket_index".to_string(),
        },
        ChunkPredicate::CustomSql { sql } => SourceReadPredicate::RawSql { sql: sql.clone() },
    }
}

fn source_projection(table: &TableConfig) -> Vec<String> {
    let mut projection = Vec::new();

    if let Some(primary_key) = &table.primary_key {
        push_unique(&mut projection, &primary_key.source);
    }
    for column in &table.columns {
        if let Some(source) = column.source.as_deref() {
            push_unique(&mut projection, source);
        }
    }
    for foreign_key in &table.foreign_keys {
        push_unique(&mut projection, &foreign_key.source_column);
    }
    if let Some(chunk) = &table.chunk {
        if let Some(column) = chunk.column.as_deref() {
            push_unique(&mut projection, column);
        }
        if let Some(parent_join_column) = chunk.parent_join_column.as_deref() {
            push_unique(&mut projection, parent_join_column);
        }
    }

    projection
}

fn read_ordering(table: &TableConfig, predicate: &ChunkPredicate) -> Vec<String> {
    let mut order_by = Vec::new();

    match predicate {
        ChunkPredicate::IdRange { column, .. }
        | ChunkPredicate::DateRange { column, .. }
        | ChunkPredicate::UuidHashRange { column, .. } => push_unique(&mut order_by, column),
        ChunkPredicate::ParentDateRange {
            parent_join_column, ..
        } => push_unique(&mut order_by, parent_join_column),
        ChunkPredicate::CustomSql { .. } | ChunkPredicate::FullTable => {}
    }

    if let Some(primary_key) = &table.primary_key {
        push_unique(&mut order_by, &primary_key.source);
    } else if let Some(first_projection) = source_projection(table).into_iter().next() {
        push_unique(&mut order_by, &first_projection);
    }

    order_by
}

fn push_unique(values: &mut Vec<String>, candidate: &str) {
    if !values.iter().any(|value| value == candidate) {
        values.push(candidate.to_string());
    }
}

fn runtime_chunks_from_templates(table: &SourceTablePlan) -> Vec<RuntimeSourceChunk> {
    table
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
        .collect()
}

fn discover_table_chunks(table: &SourceTablePlan, pool: &Pool) -> Result<Vec<RuntimeSourceChunk>, SourcePlanError> {
    let mut chunks = Vec::new();
    for chunk in &table.chunks {
        chunks.extend(discover_chunk(table, chunk, pool)?);
    }
    Ok(chunks)
}

fn discover_chunk(
    table: &SourceTablePlan,
    template: &SourceChunkSpec,
    pool: &Pool,
) -> Result<Vec<RuntimeSourceChunk>, SourcePlanError> {
    match &template.read_contract.predicate {
        ChunkPredicate::FullTable | ChunkPredicate::CustomSql { .. } => {
            Ok(vec![runtime_chunk(table, template, template.boundary_label.clone(), BTreeMap::new())])
        }
        ChunkPredicate::UuidHashRange { buckets, .. } => Ok(expand_hash_chunks(table, template, *buckets)),
        ChunkPredicate::IdRange { column, size } => {
            let Some((min, max)) = query_numeric_bounds(template, column, pool)? else {
                return Ok(Vec::new());
            };
            Ok(expand_id_range_chunks(table, template, column, min, max, *size))
        }
        ChunkPredicate::DateRange { column, size, unit } => {
            let Some((min, max)) = query_temporal_bounds(
                template,
                &template.source_table,
                column,
                template.source_filter.as_deref(),
                pool,
            )? else {
                return Ok(Vec::new());
            };
            expand_temporal_range_chunks(table, template, min, max, *size, unit, TemporalRangeKind::Direct)
        }
        ChunkPredicate::ParentDateRange {
            parent_table,
            parent_date_column,
            ..
        } => {
            let Some((min, max)) = query_temporal_bounds(template, parent_table, parent_date_column, None, pool)? else {
                return Ok(Vec::new());
            };
            let ChunkPredicate::ParentDateRange { size, unit, .. } = &template.read_contract.predicate else {
                unreachable!("parent range predicate should stay parent range")
            };
            expand_temporal_range_chunks(table, template, min, max, *size, unit, TemporalRangeKind::Parent)
        }
    }
}

fn mysql_pool(connection: &MySqlConnectionSpec) -> Result<Pool, SourcePlanError> {
    let opts = Opts::from_url(&connection.dsn).map_err(|source| SourcePlanError::InvalidMySqlDsn {
        source_name: connection.name.clone(),
        source,
    })?;

    Pool::new(opts).map_err(|source| SourcePlanError::MySqlConnection {
        source_name: connection.name.clone(),
        source,
    })
}

fn query_numeric_bounds(
    template: &SourceChunkSpec,
    column: &str,
    pool: &Pool,
) -> Result<Option<(u64, u64)>, SourcePlanError> {
    let sql = min_max_sql(&template.source_table, column, template.source_filter.as_deref())?;
    let mut conn = pool.get_conn().map_err(|source| SourcePlanError::MySqlDiscovery {
        table: template.source_table.clone(),
        source,
    })?;
    let bounds = conn
        .query_first::<(Option<String>, Option<String>), _>(sql)
        .map_err(|source| SourcePlanError::MySqlDiscovery {
            table: template.source_table.clone(),
            source,
        })?;

    parse_numeric_bounds(&template.source_table, bounds)
}

fn query_temporal_bounds(
    template: &SourceChunkSpec,
    table_name: &str,
    column: &str,
    source_filter: Option<&str>,
    pool: &Pool,
) -> Result<Option<(TemporalBound, TemporalBound)>, SourcePlanError> {
    let sql = min_max_sql(table_name, column, source_filter)?;
    let mut conn = pool.get_conn().map_err(|source| SourcePlanError::MySqlDiscovery {
        table: template.source_table.clone(),
        source,
    })?;
    let bounds = conn
        .query_first::<(Option<String>, Option<String>), _>(sql)
        .map_err(|source| SourcePlanError::MySqlDiscovery {
            table: template.source_table.clone(),
            source,
        })?;

    parse_temporal_bounds(&template.source_table, bounds)
}

fn min_max_sql(
    table_name: &str,
    column: &str,
    source_filter: Option<&str>,
) -> Result<String, SourcePlanError> {
    let table_name = migrator_sqlbuilder::quote_mysql_identifier(table_name)?;
    let column = migrator_sqlbuilder::quote_mysql_identifier(column)?;
    let mut sql = format!(
        "SELECT CAST(MIN(src.{column}) AS CHAR) AS chunk_min, CAST(MAX(src.{column}) AS CHAR) AS chunk_max FROM {table_name} AS src"
    );
    if let Some(source_filter) = source_filter {
        sql.push_str(" WHERE (");
        sql.push_str(source_filter);
        sql.push(')');
    }
    Ok(sql)
}

fn parse_numeric_bounds(
    table_name: &str,
    bounds: Option<(Option<String>, Option<String>)>,
) -> Result<Option<(u64, u64)>, SourcePlanError> {
    let Some((Some(min), Some(max))) = bounds else {
        return Ok(None);
    };
    let min = min.parse::<u64>().map_err(|_| SourcePlanError::InvalidNumericBoundary {
        table: table_name.to_string(),
        value: min.clone(),
    })?;
    let max = max.parse::<u64>().map_err(|_| SourcePlanError::InvalidNumericBoundary {
        table: table_name.to_string(),
        value: max.clone(),
    })?;
    Ok(Some((min, max)))
}

fn parse_temporal_bounds(
    table_name: &str,
    bounds: Option<(Option<String>, Option<String>)>,
) -> Result<Option<(TemporalBound, TemporalBound)>, SourcePlanError> {
    let Some((Some(min), Some(max))) = bounds else {
        return Ok(None);
    };
    Ok(Some((
        TemporalBound::parse(table_name, &min)?,
        TemporalBound::parse(table_name, &max)?,
    )))
}

fn expand_id_range_chunks(
    table: &SourceTablePlan,
    template: &SourceChunkSpec,
    column: &str,
    min: u64,
    max: u64,
    size: u64,
) -> Vec<RuntimeSourceChunk> {
    let mut chunks = Vec::new();
    let mut current = min;
    while current <= max {
        let end = current.saturating_add(size);
        let boundary_label = format!("column={column}:start={current}:end={end}:size={size}");
        let mut parameters = BTreeMap::new();
        parameters.insert("chunk_start".to_string(), ChunkParameterValue::Unsigned(current));
        parameters.insert("chunk_end".to_string(), ChunkParameterValue::Unsigned(end));
        chunks.push(runtime_chunk(table, template, boundary_label, parameters));
        current = end;
    }
    chunks
}

fn expand_hash_chunks(
    table: &SourceTablePlan,
    template: &SourceChunkSpec,
    buckets: u64,
) -> Vec<RuntimeSourceChunk> {
    (0..buckets)
        .map(|bucket_index| {
            let boundary_label = format!("bucket={bucket_index}:count={buckets}");
            let mut parameters = BTreeMap::new();
            parameters.insert(
                "bucket_index".to_string(),
                ChunkParameterValue::Unsigned(bucket_index),
            );
            runtime_chunk(table, template, boundary_label, parameters)
        })
        .collect()
}

fn expand_temporal_range_chunks(
    table: &SourceTablePlan,
    template: &SourceChunkSpec,
    min: TemporalBound,
    max: TemporalBound,
    size: u64,
    unit: &str,
    range_kind: TemporalRangeKind,
) -> Result<Vec<RuntimeSourceChunk>, SourcePlanError> {
    let mut chunks = Vec::new();
    let mut current = min.floor(unit, &table.table)?;
    let limit = max.floor(unit, &table.table)?.add(unit, 1, &table.table)?;

    while current < limit {
        let next = current.add(unit, size, &table.table)?;
        let boundary_label = match range_kind {
            TemporalRangeKind::Direct => format!(
                "start={}:end={}:size={size}:unit={unit}",
                current.parameter_value(),
                next.parameter_value(),
            ),
            TemporalRangeKind::Parent => format!(
                "parent_start={}:parent_end={}:size={size}:unit={unit}",
                current.parameter_value(),
                next.parameter_value(),
            ),
        };
        let mut parameters = BTreeMap::new();
        parameters.insert(
            "chunk_start".to_string(),
            ChunkParameterValue::Text(current.parameter_value()),
        );
        parameters.insert(
            "chunk_end".to_string(),
            ChunkParameterValue::Text(next.parameter_value()),
        );
        chunks.push(runtime_chunk(table, template, boundary_label, parameters));
        current = next;
    }

    Ok(chunks)
}

fn runtime_chunk(
    table: &SourceTablePlan,
    template: &SourceChunkSpec,
    boundary_label: String,
    parameters: BTreeMap<String, ChunkParameterValue>,
) -> RuntimeSourceChunk {
    RuntimeSourceChunk {
        key: build_chunk_key(&table.table, &template.mysql_source, template.strategy, &boundary_label),
        mysql_source: template.mysql_source.clone(),
        source_table: template.source_table.clone(),
        strategy: template.strategy,
        boundary_label,
        source_filter: template.source_filter.clone(),
        read_contract: template.read_contract.clone(),
        parameters,
    }
}

fn non_zero_chunk_size(size: Option<u64>) -> u64 {
    size.unwrap_or(1).max(1)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TemporalRangeKind {
    Direct,
    Parent,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum TemporalBound {
    Date(NaiveDate),
    DateTime(NaiveDateTime),
}

impl TemporalBound {
    fn parse(table: &str, value: &str) -> Result<Self, SourcePlanError> {
        if let Ok(parsed) = NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S") {
            return Ok(Self::DateTime(parsed));
        }
        if let Ok(parsed) = NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f") {
            return Ok(Self::DateTime(parsed));
        }
        if let Ok(parsed) = NaiveDate::parse_from_str(value, "%Y-%m-%d") {
            return Ok(Self::Date(parsed));
        }
        Err(SourcePlanError::InvalidTemporalBoundary {
            table: table.to_string(),
            value: value.to_string(),
        })
    }

    fn floor(&self, unit: &str, table: &str) -> Result<Self, SourcePlanError> {
        let date = self.date();
        let floored = match unit {
            "day" => date,
            "week" => date - Duration::days(i64::from(date.weekday().num_days_from_monday())),
            "month" => NaiveDate::from_ymd_opt(date.year(), date.month(), 1)
                .expect("first day of month should be valid"),
            "year" => {
                NaiveDate::from_ymd_opt(date.year(), 1, 1).expect("first day of year should be valid")
            }
            _ => {
                return Err(SourcePlanError::UnsupportedChunkUnit {
                    table: table.to_string(),
                    unit: unit.to_string(),
                })
            }
        };

        Ok(match self {
            Self::Date(_) => Self::Date(floored),
            Self::DateTime(_) => Self::DateTime(start_of_day(floored)),
        })
    }

    fn add(&self, unit: &str, size: u64, table: &str) -> Result<Self, SourcePlanError> {
        let date = self.date();
        let next_date = match unit {
            "day" => date.checked_add_signed(Duration::days(size as i64)),
            "week" => date.checked_add_signed(Duration::days((size as i64) * 7)),
            "month" => {
                let months = u32::try_from(size).map_err(|_| SourcePlanError::UnsupportedChunkUnit {
                    table: table.to_string(),
                    unit: unit.to_string(),
                })?;
                date.checked_add_months(Months::new(months))
            }
            "year" => {
                let months = u32::try_from(size.saturating_mul(12)).map_err(|_| SourcePlanError::UnsupportedChunkUnit {
                    table: table.to_string(),
                    unit: unit.to_string(),
                })?;
                date.checked_add_months(Months::new(months))
            }
            _ => {
                return Err(SourcePlanError::UnsupportedChunkUnit {
                    table: table.to_string(),
                    unit: unit.to_string(),
                })
            }
        }
        .expect("valid next temporal boundary");

        Ok(match self {
            Self::Date(_) => Self::Date(next_date),
            Self::DateTime(_) => Self::DateTime(start_of_day(next_date)),
        })
    }

    fn parameter_value(&self) -> String {
        match self {
            Self::Date(value) => value.format("%Y-%m-%d").to_string(),
            Self::DateTime(value) => value.format("%Y-%m-%d %H:%M:%S").to_string(),
        }
    }

    fn date(&self) -> NaiveDate {
        match self {
            Self::Date(value) => *value,
            Self::DateTime(value) => value.date(),
        }
    }
}

fn start_of_day(date: NaiveDate) -> NaiveDateTime {
    date.and_hms_opt(0, 0, 0).expect("midnight should be valid")
}

fn find_table_by_name_or_source_table<'a>(
    config: &'a MigrationConfig,
    table_name: &str,
) -> Option<&'a TableConfig> {
    config
        .tables
        .get(table_name)
        .or_else(|| config.tables.values().find(|table| table.source_table == table_name))
}

fn build_chunk_key(
    table_name: &str,
    mysql_source: &str,
    strategy: ChunkStrategy,
    boundary_label: &str,
) -> ChunkKey {
    ChunkKey(format!(
        "{table_name}:{mysql_source}:{}:{boundary_label}",
        strategy.as_str()
    ))
}

fn table_mode_label(mode: Option<&TableMode>) -> String {
    match mode {
        Some(TableMode::DirectCopy) => "direct_copy".to_string(),
        Some(TableMode::ReferenceTable) => "reference_table".to_string(),
        Some(TableMode::ParentWithMapping) => "parent_with_mapping".to_string(),
        Some(TableMode::ChildWithMapping) => "child_with_mapping".to_string(),
        Some(TableMode::DetailWithMapping) => "detail_with_mapping".to_string(),
        Some(TableMode::HugeTable) => "huge_table".to_string(),
        Some(TableMode::CdcApply) => "cdc_apply".to_string(),
        None => "unknown".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use migrator_config::{
        load_config_str, ChunkConfig, ChunkType, ColumnConfig, ColumnKind, MigrationConfig, MySqlConfig,
        PostgresConfig, ResourceClassConfig, TableConfig, TableMode,
    };
    use std::sync::{Mutex, OnceLock};

    fn env_lock() -> &'static Mutex<()> {
        static ENV_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        ENV_LOCK.get_or_init(|| Mutex::new(()))
    }

    #[test]
    fn builds_full_table_chunk_for_unchunked_table() -> Result<(), Box<dyn std::error::Error>> {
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

        let plan = build_source_plan(&config, "users")?;

        assert_eq!(plan.chunks.len(), 1);
        assert_eq!(plan.chunks[0].strategy, ChunkStrategy::FullTable);
        assert_eq!(plan.chunks[0].key.0, "users:default:full_table:table=users");
        assert_eq!(plan.chunks[0].read_contract.projection, vec!["id"]);
        assert_eq!(plan.chunks[0].read_contract.order_by, vec!["id"]);
        assert_eq!(plan.chunks[0].read_contract.sql, "SELECT src.`id` FROM `users` AS src ORDER BY src.`id`");
        Ok(())
    }

    #[test]
    fn builds_deterministic_id_range_chunk_key() -> Result<(), Box<dyn std::error::Error>> {
        let config = load_config_str(&base_config(
            r#"
  users:
    source_table: users
    target_table: users
    mysql_source: default
    mode: huge_table
    resource_class: large
    chunk: { type: id_range, column: id_user, size: 5000 }
    primary_key: { source: id_user, target: id }
    mapping: { table: migration.map_users, old_column: old_id_user, new_column: new_user_id }
    columns: [{ source: id_user, target: id, kind: primary_key_mapping }]
"#,
        ))?;

        let left = build_source_plan(&config, "users")?;
        let right = build_source_plan(&config, "users")?;

        assert_eq!(left.chunks[0].key, right.chunks[0].key);
        assert_eq!(left.chunks[0].key.0, "users:default:id_range:column=id_user:size=5000");
        assert_eq!(left.chunks[0].read_contract.order_by, vec!["id_user"]);
        assert!(left.chunks[0].read_contract.sql.contains("src.`id_user` >= :chunk_start"));
        Ok(())
    }

    #[test]
    fn builds_parent_date_range_descriptor() -> Result<(), Box<dyn std::error::Error>> {
        let config = load_config_str(&base_config(
            r#"
  transaction_items:
    source_table: transaction_items
    target_table: transaction_items
    mysql_source: default
    mode: detail_with_mapping
    resource_class: large
    chunk:
      type: parent_date_range
      parent_table: transactions
      parent_date_column: created_at
      parent_join_column: transaction_id
      size: 1
      unit: month
    primary_key: { source: id_item, target: id }
    mapping: { table: migration.map_items, old_column: old_id_item, new_column: new_item_id }
    columns: [{ source: id_item, target: id, kind: primary_key_mapping }]
"#,
        ))?;

        let plan = build_source_plan(&config, "transaction_items")?;

        assert_eq!(plan.chunks[0].strategy, ChunkStrategy::ParentDateRange);
        assert!(plan.chunks[0].boundary_label.contains("parent=transactions"));
        assert!(plan.chunks[0].boundary_label.contains("join=transaction_id"));
        assert!(plan.chunks[0].read_contract.projection.contains(&"transaction_id".to_string()));
        assert_eq!(plan.chunks[0].read_contract.order_by, vec!["transaction_id", "id_item"]);
        assert!(plan.chunks[0].read_contract.sql.contains("JOIN `transactions` AS parent"));
        assert!(plan.chunks[0].read_contract.sql.contains("parent.`created_at` >= :chunk_start"));
        Ok(())
    }

        #[test]
        fn defaults_missing_date_range_size_to_one() -> Result<(), Box<dyn std::error::Error>> {
                let config = date_range_config();

                let plan = build_source_plan(&config, "transactions")?;

                assert_eq!(
                        plan.chunks[0].boundary_label,
                        "column=created_at:size=1:unit=month"
                );
                Ok(())
        }

    #[test]
    fn builds_uuid_hash_range_descriptor() -> Result<(), Box<dyn std::error::Error>> {
        let config = load_config_str(&base_config(
            r#"
  users:
    source_table: users
    target_table: users
    mysql_source: default
    mode: huge_table
    resource_class: large
    chunk: { type: uuid_hash_range, column: external_uuid, size: 16 }
    primary_key: { source: external_uuid, target: id }
    mapping: { table: migration.map_users, old_column: old_uuid, new_column: new_user_id }
    columns: [{ source: external_uuid, target: id, kind: primary_key_mapping }]
"#,
        ))?;

        let left = build_source_plan(&config, "users")?;
        let right = build_source_plan(&config, "users")?;

        assert_eq!(left.chunks[0].strategy, ChunkStrategy::UuidHashRange);
        assert_eq!(left.chunks[0].boundary_label, "column=external_uuid:buckets=16");
        assert_eq!(
            left.chunks[0].key.0,
            "users:default:uuid_hash_range:column=external_uuid:buckets=16"
        );
        // Buckets are stable across runs for the same config.
        assert_eq!(left.chunks[0].key, right.chunks[0].key);
        assert_eq!(
            left.chunks[0].read_contract.predicate,
            ChunkPredicate::UuidHashRange {
                column: "external_uuid".to_string(),
                buckets: 16,
            }
        );
        assert!(left.chunks[0]
            .read_contract
            .sql
            .contains("MOD(CRC32(CAST(COALESCE(src.`external_uuid`, '') AS CHAR)), 16) = :bucket_index"));
        Ok(())
    }

    #[test]
    fn builds_custom_sql_descriptor() -> Result<(), Box<dyn std::error::Error>> {
        let config = load_config_str(&base_config(
            r#"
  events:
    source_table: events
    target_table: events
    mysql_source: default
    mode: direct_copy
    resource_class: small
    chunk: { type: custom_sql, sql: "MOD(id_event, 4) = 0" }
    columns: [{ source: id_event, target: id, kind: direct }]
"#,
        ))?;

        let plan = build_source_plan(&config, "events")?;

        assert_eq!(plan.chunks[0].strategy, ChunkStrategy::CustomSql);
        assert_eq!(plan.chunks[0].boundary_label, "sql=MOD(id_event, 4) = 0");
        assert_eq!(
            plan.chunks[0].read_contract.predicate,
            ChunkPredicate::CustomSql {
                sql: "MOD(id_event, 4) = 0".to_string(),
            }
        );
        // The operator predicate is wrapped and applied verbatim after guarding.
        assert!(plan.chunks[0].read_contract.sql.contains("(MOD(id_event, 4) = 0)"));
        Ok(())
    }

    #[test]
    fn resolves_mysql_connections_from_env() -> Result<(), Box<dyn std::error::Error>> {
        let _guard = env_lock().lock().expect("env lock");
        std::env::set_var("MYSQL_DSN", "mysql://default");
        std::env::set_var("MYSQL_ARCHIVE_DSN", "mysql://archive");

        let config = load_config_str(&base_config(
            r#"
  users:
    source_table: users
    target_table: users
    mysql_source: archive
    mode: direct_copy
    resource_class: small
    columns: [{ source: id, target: id, kind: direct }]
mysql_sources:
  archive:
    dsn_env: MYSQL_ARCHIVE_DSN
    max_open_connections: 3
    max_idle_connections: 2
"#,
        ))?;

        let connections = resolve_mysql_connections(&config)?;

        assert_eq!(connections.get("default").map(|connection| connection.dsn.as_str()), Some("mysql://default"));
        assert_eq!(connections.get("archive").map(|connection| connection.dsn.as_str()), Some("mysql://archive"));
        assert_eq!(connections.get("archive").map(|connection| connection.max_open_connections), Some(3));

        std::env::remove_var("MYSQL_DSN");
        std::env::remove_var("MYSQL_ARCHIVE_DSN");
        Ok(())
    }

    #[test]
    fn builds_runtime_source_plan_with_connection_bundle() -> Result<(), Box<dyn std::error::Error>> {
        let _guard = env_lock().lock().expect("env lock");
        std::env::set_var("MYSQL_DSN", "mysql://default");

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

        let plans = build_runtime_source_plans(&config)?;

        assert_eq!(plans.get("users").map(|plan| plan.connection.dsn.as_str()), Some("mysql://default"));
        assert_eq!(plans.get("users").map(|plan| plan.chunks.len()), Some(1));

        std::env::remove_var("MYSQL_DSN");
        Ok(())
    }

    #[test]
    fn expands_id_ranges_into_runtime_chunks() -> Result<(), Box<dyn std::error::Error>> {
        let config = load_config_str(&base_config(
            r#"
  users:
    source_table: users
    target_table: users
    mysql_source: default
    mode: direct_copy
    resource_class: large
    chunk:
      type: id_range
      column: id_user
      size: 100
    columns:
      - source: id_user
        target: id_user
        kind: direct
"#,
        ))?;
        let plan = build_source_plan(&config, "users")?;
        let chunks = expand_id_range_chunks(&plan, &plan.chunks[0], "id_user", 1, 220, 100);

        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].parameters.get("chunk_start"), Some(&ChunkParameterValue::Unsigned(1)));
        assert_eq!(chunks[1].parameters.get("chunk_end"), Some(&ChunkParameterValue::Unsigned(201)));
        assert!(chunks[2].boundary_label.contains("start=201:end=301"));
        Ok(())
    }

    #[test]
    fn expands_monthly_temporal_ranges() -> Result<(), Box<dyn std::error::Error>> {
                let config = date_range_config();
        let plan = build_source_plan(&config, "transactions")?;
        let chunks = expand_temporal_range_chunks(
            &plan,
            &plan.chunks[0],
            TemporalBound::Date(NaiveDate::from_ymd_opt(2024, 1, 15).expect("date")),
            TemporalBound::Date(NaiveDate::from_ymd_opt(2024, 3, 2).expect("date")),
            1,
            "month",
            TemporalRangeKind::Direct,
        )?;

        assert_eq!(chunks.len(), 3);
        assert_eq!(
            chunks[0].parameters.get("chunk_start"),
            Some(&ChunkParameterValue::Text("2024-01-01".to_string()))
        );
        assert_eq!(
            chunks[2].parameters.get("chunk_end"),
            Some(&ChunkParameterValue::Text("2024-04-01".to_string()))
        );
        Ok(())
    }

    fn date_range_config() -> MigrationConfig {
        let mut config = MigrationConfig::default();
        config.mysql = Some(MySqlConfig {
            dsn_env: Some("MYSQL_DSN".to_string()),
            ..Default::default()
        });
        config.postgres = Some(PostgresConfig {
            dsn_env: Some("POSTGRES_DSN".to_string()),
            ..Default::default()
        });
        config.resource_classes.insert(
            "large".to_string(),
            ResourceClassConfig {
                max_parallel_tables: Some(1),
                max_parallel_chunks: Some(1),
            },
        );
        config.tables.insert(
            "transactions".to_string(),
            TableConfig {
                source_table: "transactions".to_string(),
                target_table: "transactions".to_string(),
                mysql_source: Some("default".to_string()),
                mode: Some(TableMode::DirectCopy),
                resource_class: "large".to_string(),
                chunk: Some(ChunkConfig {
                    chunk_type: Some(ChunkType::DateRange),
                    column: Some("created_at".to_string()),
                    unit: Some("month".to_string()),
                    ..Default::default()
                }),
                columns: vec![ColumnConfig {
                    source: Some("id_transaction".to_string()),
                    target: "id_transaction".to_string(),
                    kind: Some(ColumnKind::Direct),
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        config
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
  large: {{ max_parallel_tables: 1, max_parallel_chunks: 1 }}
tables:
{tables}
"#
        )
    }
}