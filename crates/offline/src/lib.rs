//! Offline export/import helpers for chunked COPY-text bundles.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::hash::{Hash, Hasher};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use migrator_config::MigrationConfig;
use migrator_mysql_source::{
	build_source_plans, discover_runtime_source_plans, ChunkParameterValue, RuntimeSourceChunk,
	SourceExecutionPlan, SourcePlanError, SourceTablePlan,
};
use mysql::{prelude::Queryable, Opts, Pool, Value as MySqlValue};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const MANIFEST_VERSION: u32 = 1;
pub const MANIFEST_FILE_NAME: &str = "manifest.yaml";
pub const COPY_FORMAT_TEXT: &str = "text";

const CHUNKS_DIR_NAME: &str = "chunks";
const COPY_FILE_EXTENSION: &str = "copy";
const FNV_OFFSET_BASIS: u64 = 0xcbf29ce484222325;
const FNV_PRIME: u64 = 0x100000001b3;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflineManifest {
	pub version: u32,
	pub project: String,
	pub config_fingerprint: String,
	#[serde(default = "default_copy_format")]
	pub copy_format: String,
	pub tables: Vec<OfflineManifestTable>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflineManifestTable {
	pub table: String,
	pub mysql_source: String,
	pub source_table: String,
	#[serde(default)]
	pub projection: Vec<String>,
	pub chunks: Vec<OfflineChunkManifest>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflineChunkManifest {
	pub key: String,
	pub strategy: String,
	pub boundary_label: String,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub file: Option<String>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub row_count: Option<u64>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checksum: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfflineExportReport {
	pub manifest_path: PathBuf,
	pub manifest: OfflineManifest,
	pub chunk_files: usize,
	pub row_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfflineImportReport {
	pub manifest: OfflineManifest,
	pub chunk_files: usize,
	pub row_count: u64,
}

#[derive(Debug, Error)]
pub enum OfflineError {
	#[error("failed to build source plans: {0}")]
	SourcePlan(#[from] SourcePlanError),
	#[error("failed to serialize offline manifest")]
	Serialize(#[from] serde_yaml::Error),
	#[error("failed to read offline artifact {path}: {source}")]
	Read {
		path: PathBuf,
		#[source]
		source: std::io::Error,
	},
	#[error("failed to write offline artifact {path}: {source}")]
	Write {
		path: PathBuf,
		#[source]
		source: std::io::Error,
	},
	#[error("offline manifest missing at {path}")]
	MissingManifest { path: PathBuf },
	#[error("offline chunk file missing at {path}")]
	MissingChunkFile { path: PathBuf },
	#[error("offline manifest version {found} is unsupported, expected {expected}")]
	UnsupportedVersion { expected: u32, found: u32 },
	#[error("offline manifest copy format `{found}` is unsupported, expected `{expected}`")]
	UnsupportedCopyFormat { expected: &'static str, found: String },
	#[error("offline manifest project `{found}` does not match config project `{expected}`")]
	ProjectMismatch { expected: String, found: String },
	#[error("offline manifest fingerprint `{found}` does not match config fingerprint `{expected}`")]
	FingerprintMismatch { expected: String, found: String },
	#[error("offline manifest table set does not match config tables")]
	TableMismatch,
	#[error("offline manifest chunks for table `{table}` do not match config source plan")]
	ChunkMismatch { table: String },
	#[error("offline manifest chunk `{chunk}` for table `{table}` is missing field `{field}`")]
	MissingChunkMetadata {
		table: String,
		chunk: String,
		field: &'static str,
	},
	#[error("offline chunk checksum mismatch for `{table}` chunk `{chunk}`: expected {expected}, found {found}")]
	ChecksumMismatch {
		table: String,
		chunk: String,
		expected: String,
		found: String,
	},
	#[error("offline chunk row count mismatch for `{table}` chunk `{chunk}`: expected {expected}, found {found}")]
	RowCountMismatch {
		table: String,
		chunk: String,
		expected: u64,
		found: u64,
	},
	#[error("failed to parse MySQL DSN for table `{table}`: {source}")]
	MySqlUrl {
		table: String,
		#[source]
		source: mysql::UrlError,
	},
	#[error("failed to query MySQL source for table `{table}`: {source}")]
	MySqlQuery {
		table: String,
		#[source]
		source: mysql::Error,
	},
	#[error("invalid COPY text record in {path} at line {line}: {message}")]
	InvalidCopyRecord {
		path: PathBuf,
		line: usize,
		message: String,
	},
}

/// Build a structural offline manifest from source-plan templates.
///
/// # Errors
///
/// Returns [`OfflineError`] when source planning fails.
pub fn build_manifest(config: &MigrationConfig) -> Result<OfflineManifest, OfflineError> {
	let source_plans = build_source_plans(config)?;
	Ok(OfflineManifest {
		version: MANIFEST_VERSION,
		project: project_name(config).to_string(),
		config_fingerprint: config_fingerprint(config)?,
		copy_format: default_copy_format(),
		tables: source_plans
			.into_values()
			.map(template_manifest_table)
			.collect(),
	})
}

/// Export MySQL source chunks into PostgreSQL COPY-text files plus a manifest.
///
/// # Errors
///
/// Returns [`OfflineError`] when source discovery, file I/O, or MySQL reads fail.
pub fn export_bundle(
	config: &MigrationConfig,
	export_dir: impl AsRef<Path>,
) -> Result<OfflineExportReport, OfflineError> {
	let export_dir = export_dir.as_ref();
	let runtime_plans = discover_runtime_source_plans(config)?;
	let mut pools: BTreeMap<String, Pool> = BTreeMap::new();
	let mut tables = Vec::with_capacity(runtime_plans.len());
	let mut total_rows = 0u64;
	let mut total_files = 0usize;

	create_dir_all(export_dir)?;
	create_dir_all(&export_dir.join(CHUNKS_DIR_NAME))?;

	for execution in runtime_plans.into_values() {
		let pool = if let Some(pool) = pools.get(&execution.connection.name) {
			pool.clone()
		} else {
			let opts = Opts::from_url(&execution.connection.dsn).map_err(|source| OfflineError::MySqlUrl {
				table: execution.table.table.clone(),
				source,
			})?;
			let pool = Pool::new(opts).map_err(|source| OfflineError::MySqlQuery {
				table: execution.table.table.clone(),
				source,
			})?;
			pools.insert(execution.connection.name.clone(), pool.clone());
			pool
		};

		let (table_manifest, file_count, row_count) =
			export_table_bundle(export_dir, &execution, &pool)?;
		tables.push(table_manifest);
		total_files += file_count;
		total_rows += row_count;
	}

	tables.sort_by(|left, right| left.table.cmp(&right.table));
	let manifest = OfflineManifest {
		version: MANIFEST_VERSION,
		project: project_name(config).to_string(),
		config_fingerprint: config_fingerprint(config)?,
		copy_format: default_copy_format(),
		tables,
	};
	let manifest_path = write_manifest(export_dir, &manifest)?;

	Ok(OfflineExportReport {
		manifest_path,
		manifest,
		chunk_files: total_files,
		row_count: total_rows,
	})
}

/// Validate and inspect an exported offline bundle before a future import.
///
/// # Errors
///
/// Returns [`OfflineError`] when the manifest is incompatible or chunk files fail verification.
pub fn import_bundle(
	config: &MigrationConfig,
	export_dir: impl AsRef<Path>,
) -> Result<OfflineImportReport, OfflineError> {
	let export_dir = export_dir.as_ref();
	let manifest = load_manifest(export_dir)?;
	validate_manifest(&manifest, config)?;

	let mut total_rows = 0u64;
	let mut total_files = 0usize;
	for table in &manifest.tables {
		for chunk in &table.chunks {
			let file = chunk.file.as_ref().ok_or_else(|| OfflineError::MissingChunkMetadata {
				table: table.table.clone(),
				chunk: chunk.key.clone(),
				field: "file",
			})?;
			let row_count = chunk.row_count.ok_or_else(|| OfflineError::MissingChunkMetadata {
				table: table.table.clone(),
				chunk: chunk.key.clone(),
				field: "row_count",
			})?;
			let checksum = chunk.checksum.as_ref().ok_or_else(|| OfflineError::MissingChunkMetadata {
				table: table.table.clone(),
				chunk: chunk.key.clone(),
				field: "checksum",
			})?;
			let path = export_dir.join(file);
			let inspection = inspect_copy_file(&path)?;
			if inspection.row_count != row_count {
				return Err(OfflineError::RowCountMismatch {
					table: table.table.clone(),
					chunk: chunk.key.clone(),
					expected: row_count,
					found: inspection.row_count,
				});
			}
			if inspection.checksum != *checksum {
				return Err(OfflineError::ChecksumMismatch {
					table: table.table.clone(),
					chunk: chunk.key.clone(),
					expected: checksum.clone(),
					found: inspection.checksum,
				});
			}
			total_rows += inspection.row_count;
			total_files += 1;
		}
	}

	Ok(OfflineImportReport {
		manifest,
		chunk_files: total_files,
		row_count: total_rows,
	})
}

/// Write an offline manifest into an export directory.
///
/// # Errors
///
/// Returns [`OfflineError`] when the directory cannot be created or the file cannot be written.
pub fn write_manifest(export_dir: impl AsRef<Path>, manifest: &OfflineManifest) -> Result<PathBuf, OfflineError> {
	let export_dir = export_dir.as_ref();
	create_dir_all(export_dir)?;

	let path = export_dir.join(MANIFEST_FILE_NAME);
	let yaml = serde_yaml::to_string(manifest)?;
	fs::write(&path, yaml).map_err(|source| OfflineError::Write {
		path: path.clone(),
		source,
	})?;
	Ok(path)
}

/// Load an offline manifest from an export directory.
///
/// # Errors
///
/// Returns [`OfflineError`] when the manifest is missing or unreadable.
pub fn load_manifest(export_dir: impl AsRef<Path>) -> Result<OfflineManifest, OfflineError> {
	let path = export_dir.as_ref().join(MANIFEST_FILE_NAME);
	let yaml = fs::read_to_string(&path).map_err(|source| {
		if source.kind() == std::io::ErrorKind::NotFound {
			OfflineError::MissingManifest { path: path.clone() }
		} else {
			OfflineError::Read {
				path: path.clone(),
				source,
			}
		}
	})?;
	serde_yaml::from_str(&yaml).map_err(OfflineError::Serialize)
}

/// Read a COPY-text file produced by [`export_bundle`].
///
/// # Errors
///
/// Returns [`OfflineError`] when the file is missing, unreadable, or malformed.
pub fn read_copy_file(path: impl AsRef<Path>) -> Result<Vec<Vec<Option<String>>>, OfflineError> {
	let path = path.as_ref();
	let file = open_chunk_file(path)?;
	let mut reader = BufReader::new(file);
	let mut rows = Vec::new();
	let mut line_number = 0usize;
	let mut buffer = Vec::new();

	loop {
		buffer.clear();
		let read = reader
			.read_until(b'\n', &mut buffer)
			.map_err(|source| OfflineError::Read {
				path: path.to_path_buf(),
				source,
			})?;
		if read == 0 {
			break;
		}
		line_number += 1;
		rows.push(parse_copy_record(path, line_number, strip_line_ending(&buffer))?);
	}

	Ok(rows)
}

/// Validate that an offline manifest still matches the active config structure.
///
/// # Errors
///
/// Returns [`OfflineError`] when the manifest no longer matches the config.
pub fn validate_manifest(manifest: &OfflineManifest, config: &MigrationConfig) -> Result<(), OfflineError> {
	if manifest.version != MANIFEST_VERSION {
		return Err(OfflineError::UnsupportedVersion {
			expected: MANIFEST_VERSION,
			found: manifest.version,
		});
	}
	if manifest.copy_format != COPY_FORMAT_TEXT {
		return Err(OfflineError::UnsupportedCopyFormat {
			expected: COPY_FORMAT_TEXT,
			found: manifest.copy_format.clone(),
		});
	}

	let expected_project = project_name(config).to_string();
	if manifest.project != expected_project {
		return Err(OfflineError::ProjectMismatch {
			expected: expected_project,
			found: manifest.project.clone(),
		});
	}
	let expected_fingerprint = config_fingerprint(config)?;
	if manifest.config_fingerprint != expected_fingerprint {
		return Err(OfflineError::FingerprintMismatch {
			expected: expected_fingerprint,
			found: manifest.config_fingerprint.clone(),
		});
	}

	let expected = build_source_plans(config)?;
	if manifest.tables.len() != expected.len() {
		return Err(OfflineError::TableMismatch);
	}
	for table in &manifest.tables {
		let Some(expected_table) = expected.get(&table.table) else {
			return Err(OfflineError::TableMismatch);
		};
		if table.mysql_source != expected_table.mysql_source || table.source_table != expected_table.source_table {
			return Err(OfflineError::TableMismatch);
		}
		if table.projection != projection_for_table(expected_table) {
			return Err(OfflineError::TableMismatch);
		}
		validate_table_chunks(table, expected_table)?;
	}
	Ok(())
}

fn export_table_bundle(
	export_dir: &Path,
	execution: &SourceExecutionPlan,
	pool: &Pool,
) -> Result<(OfflineManifestTable, usize, u64), OfflineError> {
	let table_dir = export_dir
		.join(CHUNKS_DIR_NAME)
		.join(sanitize_path_component(&execution.table.table));
	create_dir_all(&table_dir)?;

	let mut chunks = Vec::with_capacity(execution.chunks.len());
	let mut row_count = 0u64;
	for chunk in &execution.chunks {
		let file_name = format!(
			"{}.{}",
			sanitize_path_component(&chunk.key.0),
			COPY_FILE_EXTENSION
		);
		let absolute_path = table_dir.join(&file_name);
		let relative_path = PathBuf::from(CHUNKS_DIR_NAME)
			.join(sanitize_path_component(&execution.table.table))
			.join(&file_name);
		let metadata = export_chunk_file(pool, &execution.table.table, chunk, &absolute_path)?;
		row_count += metadata.row_count;
		chunks.push(OfflineChunkManifest {
			key: chunk.key.0.clone(),
			strategy: chunk.strategy.as_str().to_string(),
			boundary_label: chunk.boundary_label.clone(),
			file: Some(relative_path.to_string_lossy().to_string()),
			row_count: Some(metadata.row_count),
			checksum: Some(metadata.checksum),
		});
	}

	Ok((
		OfflineManifestTable {
			table: execution.table.table.clone(),
			mysql_source: execution.table.mysql_source.clone(),
			source_table: execution.table.source_table.clone(),
			projection: projection_for_execution(execution),
			chunks,
		},
		execution.chunks.len(),
		row_count,
	))
}

fn export_chunk_file(
	pool: &Pool,
	table: &str,
	chunk: &RuntimeSourceChunk,
	path: &Path,
) -> Result<ChunkFileMetadata, OfflineError> {
	let rendered_sql = render_mysql_sql(&chunk.read_contract.sql, &chunk.parameters);
	let mut conn = pool.get_conn().map_err(|source| OfflineError::MySqlQuery {
		table: table.to_string(),
		source,
	})?;
	let result = conn
		.query_iter(rendered_sql)
		.map_err(|source| OfflineError::MySqlQuery {
			table: table.to_string(),
			source,
		})?;

	let file = File::create(path).map_err(|source| OfflineError::Write {
		path: path.to_path_buf(),
		source,
	})?;
	let mut writer = BufWriter::new(file);
	let mut hasher = Fnv1a64::default();
	let mut row_count = 0u64;

	for row in result {
		let row = row.map_err(|source| OfflineError::MySqlQuery {
			table: table.to_string(),
			source,
		})?;
		let values = row.unwrap();
		let record = encode_copy_record(&values);
		hasher.write_all(&record);
		writer.write_all(&record).map_err(|source| OfflineError::Write {
			path: path.to_path_buf(),
			source,
		})?;
		row_count += 1;
	}
	writer.flush().map_err(|source| OfflineError::Write {
		path: path.to_path_buf(),
		source,
	})?;

	Ok(ChunkFileMetadata {
		row_count,
		checksum: hasher.finish_hex(),
	})
}

fn inspect_copy_file(path: &Path) -> Result<ChunkFileMetadata, OfflineError> {
	let file = open_chunk_file(path)?;
	let mut reader = BufReader::new(file);
	let mut hasher = Fnv1a64::default();
	let mut row_count = 0u64;
	let mut buffer = Vec::new();

	loop {
		buffer.clear();
		let read = reader
			.read_until(b'\n', &mut buffer)
			.map_err(|source| OfflineError::Read {
				path: path.to_path_buf(),
				source,
			})?;
		if read == 0 {
			break;
		}
		row_count += 1;
		hasher.write_all(&buffer);
		let _ = parse_copy_record(path, row_count as usize, strip_line_ending(&buffer))?;
	}

	Ok(ChunkFileMetadata {
		row_count,
		checksum: hasher.finish_hex(),
	})
}

fn open_chunk_file(path: &Path) -> Result<File, OfflineError> {
	File::open(path).map_err(|source| {
		if source.kind() == std::io::ErrorKind::NotFound {
			OfflineError::MissingChunkFile {
				path: path.to_path_buf(),
			}
		} else {
			OfflineError::Read {
				path: path.to_path_buf(),
				source,
			}
		}
	})
}

fn validate_table_chunks(
	manifest_table: &OfflineManifestTable,
	expected_table: &SourceTablePlan,
) -> Result<(), OfflineError> {
	let expected_strategy = expected_table
		.chunks
		.first()
		.map(|chunk| chunk.strategy.as_str())
		.unwrap_or("full_table");
	if manifest_table
		.chunks
		.iter()
		.any(|chunk| chunk.key.trim().is_empty() || chunk.boundary_label.trim().is_empty())
	{
		return Err(OfflineError::ChunkMismatch {
			table: manifest_table.table.clone(),
		});
	}
	if manifest_table
		.chunks
		.iter()
		.any(|chunk| chunk.strategy != expected_strategy)
	{
		return Err(OfflineError::ChunkMismatch {
			table: manifest_table.table.clone(),
		});
	}
	if matches!(expected_strategy, "full_table" | "custom_sql")
		&& manifest_table.chunks.len() != expected_table.chunks.len()
	{
		return Err(OfflineError::ChunkMismatch {
			table: manifest_table.table.clone(),
		});
	}
	Ok(())
}

fn template_manifest_table(table: SourceTablePlan) -> OfflineManifestTable {
	let projection = projection_for_table(&table);
	OfflineManifestTable {
		table: table.table,
		mysql_source: table.mysql_source,
		source_table: table.source_table,
		projection,
		chunks: table
			.chunks
			.into_iter()
			.map(|chunk| OfflineChunkManifest {
				key: chunk.key.0,
				strategy: chunk.strategy.as_str().to_string(),
				boundary_label: chunk.boundary_label,
				file: None,
				row_count: None,
				checksum: None,
			})
			.collect(),
	}
}

fn projection_for_execution(execution: &SourceExecutionPlan) -> Vec<String> {
	execution
		.chunks
		.first()
		.map(|chunk| chunk.read_contract.projection.clone())
		.unwrap_or_else(|| projection_for_table(&execution.table))
}

fn projection_for_table(table: &SourceTablePlan) -> Vec<String> {
	table
		.chunks
		.first()
		.map(|chunk| chunk.read_contract.projection.clone())
		.unwrap_or_default()
}

fn render_mysql_sql(sql: &str, parameters: &BTreeMap<String, ChunkParameterValue>) -> String {
	let mut rendered = sql.to_string();
	for (name, value) in parameters {
		rendered = rendered.replace(&format!(":{name}"), &mysql_literal(value));
	}
	rendered
}

fn mysql_literal(value: &ChunkParameterValue) -> String {
	match value {
		ChunkParameterValue::Unsigned(value) => value.to_string(),
		ChunkParameterValue::Text(value) => {
			format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
		}
	}
}

fn encode_copy_record(values: &[MySqlValue]) -> Vec<u8> {
	let mut record = String::new();
	for (index, value) in values.iter().enumerate() {
		if index > 0 {
			record.push('\t');
		}
		record.push_str(&encode_copy_value(value));
	}
	record.push('\n');
	record.into_bytes()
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

fn parse_copy_record(
	path: &Path,
	line: usize,
	record: &[u8],
) -> Result<Vec<Option<String>>, OfflineError> {
	let text = std::str::from_utf8(record).map_err(|source| OfflineError::InvalidCopyRecord {
		path: path.to_path_buf(),
		line,
		message: source.to_string(),
	})?;
	text
		.split('\t')
		.map(|field| parse_copy_field(path, line, field))
		.collect()
}

fn parse_copy_field(path: &Path, line: usize, field: &str) -> Result<Option<String>, OfflineError> {
	if field == "\\N" {
		return Ok(None);
	}

	let mut decoded = String::with_capacity(field.len());
	let mut chars = field.chars();
	while let Some(ch) = chars.next() {
		if ch != '\\' {
			decoded.push(ch);
			continue;
		}

		let Some(escaped) = chars.next() else {
			return Err(OfflineError::InvalidCopyRecord {
				path: path.to_path_buf(),
				line,
				message: "trailing escape sequence".to_string(),
			});
		};

		match escaped {
			'\\' => decoded.push('\\'),
			't' => decoded.push('\t'),
			'n' => decoded.push('\n'),
			'r' => decoded.push('\r'),
			other => {
				return Err(OfflineError::InvalidCopyRecord {
					path: path.to_path_buf(),
					line,
					message: format!("unsupported escape sequence \\{other}"),
				});
			}
		}
	}

	Ok(Some(decoded))
}

fn strip_line_ending(buffer: &[u8]) -> &[u8] {
	if let Some(stripped) = buffer.strip_suffix(b"\n") {
		return stripped.strip_suffix(b"\r").unwrap_or(stripped);
	}
	buffer
}

fn create_dir_all(path: &Path) -> Result<(), OfflineError> {
	fs::create_dir_all(path).map_err(|source| OfflineError::Write {
		path: path.to_path_buf(),
		source,
	})
}

fn sanitize_path_component(value: &str) -> String {
	let mut sanitized = String::with_capacity(value.len());
	for ch in value.chars() {
		if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
			sanitized.push(ch);
		} else {
			sanitized.push('_');
		}
	}
	if sanitized.is_empty() {
		"chunk".to_string()
	} else {
		sanitized
	}
}

fn config_fingerprint(config: &MigrationConfig) -> Result<String, OfflineError> {
	let yaml = serde_yaml::to_string(config)?;
	let mut hasher = std::collections::hash_map::DefaultHasher::new();
	yaml.hash(&mut hasher);
	Ok(format!("{:016x}", hasher.finish()))
}

fn project_name(config: &MigrationConfig) -> &str {
	config
		.project
		.as_ref()
		.map(|project| project.name.as_str())
		.unwrap_or("unknown")
}

fn default_copy_format() -> String {
	COPY_FORMAT_TEXT.to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ChunkFileMetadata {
	row_count: u64,
	checksum: String,
}

#[derive(Debug, Clone, Copy)]
struct Fnv1a64 {
	state: u64,
}

impl Default for Fnv1a64 {
	fn default() -> Self {
		Self {
			state: FNV_OFFSET_BASIS,
		}
	}
}

impl Fnv1a64 {
	fn write_all(&mut self, bytes: &[u8]) {
		for byte in bytes {
			self.state ^= u64::from(*byte);
			self.state = self.state.wrapping_mul(FNV_PRIME);
		}
	}

	fn finish_hex(self) -> String {
		format!("{:016x}", self.state)
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use migrator_config::{
		ChunkConfig, ChunkType, ColumnConfig, ColumnKind, MigrationConfig, MySqlConfig,
		PostgresConfig, ProjectConfig, ResourceClassConfig, RuntimeConfig, TableConfig,
		TableMode,
	};

	fn fixture_config(project_name: &str) -> MigrationConfig {
		MigrationConfig {
			project: Some(ProjectConfig {
				name: project_name.to_string(),
				environment: None,
			}),
			runtime: Some(RuntimeConfig {
				max_parallel_tables: Some(2),
				..Default::default()
			}),
			mysql: Some(MySqlConfig {
				dsn_env: Some("MYSQL_DSN".to_string()),
				..Default::default()
			}),
			postgres: Some(PostgresConfig {
				dsn_env: Some("POSTGRES_DSN".to_string()),
				..Default::default()
			}),
			resource_classes: std::collections::BTreeMap::from([(
				"small".to_string(),
				ResourceClassConfig {
					max_parallel_tables: Some(2),
					max_parallel_chunks: Some(1),
				},
			)]),
			tables: std::collections::BTreeMap::from([
				(
					"users".to_string(),
					TableConfig {
						source_table: "users".to_string(),
						target_table: "users".to_string(),
						mysql_source: Some("default".to_string()),
						mode: Some(TableMode::DirectCopy),
						resource_class: "small".to_string(),
						columns: vec![ColumnConfig {
							source: Some("id".to_string()),
							target: "id".to_string(),
							kind: Some(ColumnKind::Direct),
							target_type: None,
							expression: None,
						}],
						..Default::default()
					},
				),
				(
					"transactions".to_string(),
					TableConfig {
						source_table: "transactions".to_string(),
						target_table: "transactions".to_string(),
						mysql_source: Some("default".to_string()),
						mode: Some(TableMode::DirectCopy),
						resource_class: "small".to_string(),
						chunk: Some(ChunkConfig {
							chunk_type: Some(ChunkType::IdRange),
							column: Some("id_transaction".to_string()),
							size: Some(100),
							..Default::default()
						}),
						columns: vec![ColumnConfig {
							source: Some("id_transaction".to_string()),
							target: "id".to_string(),
							kind: Some(ColumnKind::Direct),
							target_type: None,
							expression: None,
						}],
						..Default::default()
					},
				),
			]),
			..Default::default()
		}
	}

	fn single_table_config(project_name: &str) -> MigrationConfig {
		MigrationConfig {
			project: Some(ProjectConfig {
				name: project_name.to_string(),
				environment: None,
			}),
			mysql: Some(MySqlConfig {
				dsn_env: Some("MYSQL_DSN".to_string()),
				..Default::default()
			}),
			postgres: Some(PostgresConfig {
				dsn_env: Some("POSTGRES_DSN".to_string()),
				..Default::default()
			}),
			resource_classes: std::collections::BTreeMap::from([(
				"small".to_string(),
				ResourceClassConfig {
					max_parallel_tables: Some(1),
					max_parallel_chunks: Some(1),
				},
			)]),
			tables: std::collections::BTreeMap::from([(
				"users".to_string(),
				TableConfig {
					source_table: "users".to_string(),
					target_table: "users".to_string(),
					mysql_source: Some("default".to_string()),
					mode: Some(TableMode::DirectCopy),
					resource_class: "small".to_string(),
					columns: vec![
						ColumnConfig {
							source: Some("id".to_string()),
							target: "id".to_string(),
							kind: Some(ColumnKind::Direct),
							target_type: None,
							expression: None,
						},
						ColumnConfig {
							source: Some("name".to_string()),
							target: "name".to_string(),
							kind: Some(ColumnKind::Direct),
							target_type: None,
							expression: None,
						},
					],
					..Default::default()
				},
			)]),
			..Default::default()
		}
	}

	#[test]
	fn builds_writes_and_validates_manifest() -> Result<(), Box<dyn std::error::Error>> {
		let config = fixture_config("demo");

		let manifest = build_manifest(&config)?;
		assert_eq!(manifest.version, MANIFEST_VERSION);
		assert_eq!(manifest.project, "demo");
		assert_eq!(manifest.copy_format, COPY_FORMAT_TEXT);
		assert_eq!(manifest.tables.len(), 2);
		assert_eq!(manifest.tables[1].chunks.len(), 1);
		let users_table = manifest
			.tables
			.iter()
			.find(|table| table.table == "users")
			.expect("users table should exist in manifest");
		assert_eq!(users_table.projection, vec!["id".to_string()]);

		let root = std::env::temp_dir().join(format!(
			"migrator-offline-{}",
			std::time::SystemTime::now()
				.duration_since(std::time::UNIX_EPOCH)
				.map_or(0, |duration| duration.as_nanos())
		));
		let path = write_manifest(&root, &manifest)?;
		let reloaded = load_manifest(&root)?;
		assert_eq!(path.file_name().and_then(|name| name.to_str()), Some(MANIFEST_FILE_NAME));
		assert_eq!(reloaded, manifest);
		validate_manifest(&reloaded, &config)?;

		fs::remove_dir_all(root)?;
		Ok(())
	}

	#[test]
	fn import_bundle_verifies_chunk_files_and_reader() -> Result<(), Box<dyn std::error::Error>> {
		let config = single_table_config("demo");
		let root = std::env::temp_dir().join(format!(
			"migrator-offline-import-{}",
			std::time::SystemTime::now()
				.duration_since(std::time::UNIX_EPOCH)
				.map_or(0, |duration| duration.as_nanos())
		));
		let chunk_dir = root.join(CHUNKS_DIR_NAME).join("users");
		fs::create_dir_all(&chunk_dir)?;
		let chunk_path = chunk_dir.join("users_full.copy");
		let contents = "1\tAlice\\nAdmin\n2\t\\N\n";
		fs::write(&chunk_path, contents)?;

		let mut manifest = build_manifest(&config)?;
		manifest.tables[0].chunks[0].file = Some(format!("{CHUNKS_DIR_NAME}/users/users_full.copy"));
		manifest.tables[0].chunks[0].row_count = Some(2);
		let mut checksum = Fnv1a64::default();
		checksum.write_all(contents.as_bytes());
		manifest.tables[0].chunks[0].checksum = Some(checksum.finish_hex());
		write_manifest(&root, &manifest)?;

		let report = import_bundle(&config, &root)?;
		assert_eq!(report.chunk_files, 1);
		assert_eq!(report.row_count, 2);

		let rows = read_copy_file(&chunk_path)?;
		assert_eq!(rows.len(), 2);
		assert_eq!(
			rows[0],
			vec![Some("1".to_string()), Some("Alice\nAdmin".to_string())]
		);
		assert_eq!(rows[1], vec![Some("2".to_string()), None]);

		fs::remove_dir_all(root)?;
		Ok(())
	}

	#[test]
	fn rejects_manifest_from_different_config() -> Result<(), Box<dyn std::error::Error>> {
		let config = fixture_config("demo");
		let other_config = fixture_config("other");

		let manifest = build_manifest(&config)?;
		let error = validate_manifest(&manifest, &other_config)
			.expect_err("mismatched config must fail");
		assert!(matches!(
			error,
			OfflineError::ProjectMismatch { .. } | OfflineError::FingerprintMismatch { .. }
		));
		Ok(())
	}
}
