//! Offline export/import manifest helpers.

use std::fs;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};

use migrator_config::MigrationConfig;
use migrator_mysql_source::{build_source_plans, SourcePlanError};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const MANIFEST_VERSION: u32 = 1;
pub const MANIFEST_FILE_NAME: &str = "manifest.yaml";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflineManifest {
	pub version: u32,
	pub project: String,
	pub config_fingerprint: String,
	pub tables: Vec<OfflineManifestTable>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflineManifestTable {
	pub table: String,
	pub mysql_source: String,
	pub source_table: String,
	pub chunks: Vec<OfflineChunkManifest>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflineChunkManifest {
	pub key: String,
	pub strategy: String,
	pub boundary_label: String,
}

#[derive(Debug, Error)]
pub enum OfflineError {
	#[error("failed to build source plans: {0}")]
	SourcePlan(#[from] SourcePlanError),
	#[error("failed to serialize offline manifest")]
	Serialize(#[from] serde_yaml::Error),
	#[error("failed to read offline manifest {path}: {source}")]
	Read {
		path: PathBuf,
		#[source]
		source: std::io::Error,
	},
	#[error("failed to write offline manifest {path}: {source}")]
	Write {
		path: PathBuf,
		#[source]
		source: std::io::Error,
	},
	#[error("offline manifest missing at {path}")]
	MissingManifest { path: PathBuf },
	#[error("offline manifest version {found} is unsupported, expected {expected}")]
	UnsupportedVersion { expected: u32, found: u32 },
	#[error("offline manifest project `{found}` does not match config project `{expected}`")]
	ProjectMismatch { expected: String, found: String },
	#[error("offline manifest fingerprint `{found}` does not match config fingerprint `{expected}`")]
	FingerprintMismatch { expected: String, found: String },
	#[error("offline manifest table set does not match config tables")]
	TableMismatch,
	#[error("offline manifest chunks for table `{table}` do not match config source plan")]
	ChunkMismatch { table: String },
}

/// Build an offline manifest from record-mode source plans.
///
/// # Errors
///
/// Returns [`OfflineError`] when source planning fails.
pub fn build_manifest(config: &MigrationConfig) -> Result<OfflineManifest, OfflineError> {
	let source_plans = build_source_plans(config)?;
	let mut tables = source_plans
		.into_values()
		.map(|table| OfflineManifestTable {
			table: table.table,
			mysql_source: table.mysql_source,
			source_table: table.source_table,
			chunks: table
				.chunks
				.into_iter()
				.map(|chunk| OfflineChunkManifest {
					key: chunk.key.0,
					strategy: chunk.strategy.as_str().to_string(),
					boundary_label: chunk.boundary_label,
				})
				.collect(),
		})
		.collect::<Vec<_>>();
	tables.sort_by(|left, right| left.table.cmp(&right.table));

	Ok(OfflineManifest {
		version: MANIFEST_VERSION,
		project: project_name(config).to_string(),
		config_fingerprint: config_fingerprint(config)?,
		tables,
	})
}

/// Write an offline manifest into an export directory.
///
/// # Errors
///
/// Returns [`OfflineError`] when the directory cannot be created or the file cannot be written.
pub fn write_manifest(export_dir: impl AsRef<Path>, manifest: &OfflineManifest) -> Result<PathBuf, OfflineError> {
	let export_dir = export_dir.as_ref();
	fs::create_dir_all(export_dir).map_err(|source| OfflineError::Write {
		path: export_dir.to_path_buf(),
		source,
	})?;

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

/// Validate that an offline manifest still matches the active config and source plan.
///
/// # Errors
///
/// Returns [`OfflineError`] when the manifest no longer matches the config or source plan.
pub fn validate_manifest(manifest: &OfflineManifest, config: &MigrationConfig) -> Result<(), OfflineError> {
	if manifest.version != MANIFEST_VERSION {
		return Err(OfflineError::UnsupportedVersion {
			expected: MANIFEST_VERSION,
			found: manifest.version,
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

	let expected = build_manifest(config)?;
	if manifest.tables.len() != expected.tables.len() {
		return Err(OfflineError::TableMismatch);
	}
	for (manifest_table, expected_table) in manifest.tables.iter().zip(expected.tables.iter()) {
		if manifest_table.table != expected_table.table {
			return Err(OfflineError::TableMismatch);
		}
		if manifest_table.mysql_source != expected_table.mysql_source
			|| manifest_table.source_table != expected_table.source_table
		{
			return Err(OfflineError::TableMismatch);
		}
		if manifest_table.chunks != expected_table.chunks {
			return Err(OfflineError::ChunkMismatch {
				table: manifest_table.table.clone(),
			});
		}
	}
	Ok(())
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

#[cfg(test)]
mod tests {
	use super::*;
	use migrator_config::{ChunkConfig, ChunkType, ColumnConfig, ColumnKind, MigrationConfig, ProjectConfig, ResourceClassConfig, RuntimeConfig, TableConfig, TableMode};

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
			mysql: Some(migrator_config::MySqlConfig {
				dsn_env: Some("MYSQL_DSN".to_string()),
				..Default::default()
			}),
			postgres: Some(migrator_config::PostgresConfig {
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

	#[test]
	fn builds_writes_and_validates_manifest() -> Result<(), Box<dyn std::error::Error>> {
		let config = fixture_config("demo");

		let manifest = build_manifest(&config)?;
		assert_eq!(manifest.version, MANIFEST_VERSION);
		assert_eq!(manifest.project, "demo");
		assert_eq!(manifest.tables.len(), 2);
		assert_eq!(manifest.tables[1].chunks.len(), 1);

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
	fn rejects_manifest_from_different_config() -> Result<(), Box<dyn std::error::Error>> {
		let config = fixture_config("demo");
		let other_config = fixture_config("other");

		let manifest = build_manifest(&config)?;
		let error = validate_manifest(&manifest, &other_config).expect_err("mismatched config must fail");
		assert!(matches!(error, OfflineError::ProjectMismatch { .. } | OfflineError::FingerprintMismatch { .. }));
		Ok(())
	}
}