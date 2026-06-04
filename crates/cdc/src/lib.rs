//! JSONL CDC event contracts and summaries.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    Insert,
    Update,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventEnvelope {
    pub table: String,
    pub kind: EventKind,
    pub source_key: String,
    #[serde(default)]
    pub payload: serde_json::Value,
    #[serde(default)]
    pub ordering_key: Option<String>,
    #[serde(default)]
    pub source_timestamp: Option<String>,
    #[serde(default)]
    pub source_id: Option<String>,
    #[serde(default)]
    pub mapping_aware: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventSummary {
    pub total_events: usize,
    pub table_counts: BTreeMap<String, usize>,
    pub inserts: usize,
    pub updates: usize,
    pub deletes: usize,
    pub mapping_aware_events: usize,
    pub delete_anomalies: usize,
}

#[derive(Debug, Error)]
pub enum CdcError {
    #[error("failed to read CDC event file {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse CDC event at {path}:{line}: {source}")]
    Parse {
        path: PathBuf,
        line: usize,
        #[source]
        source: serde_json::Error,
    },
}

/// Read a JSONL CDC event file into typed envelopes.
///
/// # Errors
///
/// Returns [`CdcError`] when the file cannot be read or a line is not valid JSON.
pub fn read_event_file(path: impl AsRef<Path>) -> Result<Vec<EventEnvelope>, CdcError> {
    let path = path.as_ref();
    let file = File::open(path).map_err(|source| CdcError::Read {
        path: path.to_path_buf(),
        source,
    })?;

    let mut events = Vec::new();
    for (line_index, line) in BufReader::new(file).lines().enumerate() {
        let line = line.map_err(|source| CdcError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        if line.trim().is_empty() {
            continue;
        }

        let event = serde_json::from_str::<EventEnvelope>(&line).map_err(|source| CdcError::Parse {
            path: path.to_path_buf(),
            line: line_index + 1,
            source,
        })?;
        events.push(event);
    }

    Ok(events)
}

/// Summarize event mix, table counts, and delete anomalies for operator reporting.
#[must_use]
pub fn summarize_events(events: &[EventEnvelope]) -> EventSummary {
    let mut table_counts = BTreeMap::new();
    let mut inserts = 0usize;
    let mut updates = 0usize;
    let mut deletes = 0usize;
    let mut mapping_aware_events = 0usize;
    let mut delete_anomalies = 0usize;

    for event in events {
        *table_counts.entry(event.table.clone()).or_insert(0) += 1;
        if event.mapping_aware {
            mapping_aware_events += 1;
        }
        match event.kind {
            EventKind::Insert => inserts += 1,
            EventKind::Update => updates += 1,
            EventKind::Delete => {
                deletes += 1;
                delete_anomalies += 1;
            }
        }
    }

    EventSummary {
        total_events: events.len(),
        table_counts,
        inserts,
        updates,
        deletes,
        mapping_aware_events,
        delete_anomalies,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn reads_and_summarizes_jsonl_events() -> Result<(), Box<dyn std::error::Error>> {
        let root = std::env::temp_dir().join(format!(
            "migrator-cdc-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |duration| duration.as_nanos())
        ));
        fs::create_dir_all(&root)?;
        let path = root.join("events.jsonl");
        fs::write(
            &path,
            concat!(
                "{\"table\":\"users\",\"kind\":\"insert\",\"source_key\":\"1\",\"payload\":{\"id\":1},\"source_timestamp\":\"2024-01-01T00:00:00Z\",\"mapping_aware\":true}\n",
                "{\"table\":\"transactions\",\"kind\":\"update\",\"source_key\":\"10\",\"payload\":{\"amount\":20},\"ordering_key\":\"binlog:1\",\"mapping_aware\":true}\n",
                "{\"table\":\"transactions\",\"kind\":\"delete\",\"source_key\":\"11\",\"payload\":{},\"source_id\":\"mysql-primary\",\"mapping_aware\":false}\n"
            ),
        )?;

        let events = read_event_file(&path)?;
        let summary = summarize_events(&events);

        assert_eq!(events.len(), 3);
        assert_eq!(summary.total_events, 3);
        assert_eq!(summary.table_counts.get("transactions"), Some(&2));
        assert_eq!(summary.inserts, 1);
        assert_eq!(summary.updates, 1);
        assert_eq!(summary.deletes, 1);
        assert_eq!(summary.mapping_aware_events, 2);
        assert_eq!(summary.delete_anomalies, 1);

        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn reports_line_number_for_invalid_json() -> Result<(), Box<dyn std::error::Error>> {
        let root = std::env::temp_dir().join(format!(
            "migrator-cdc-invalid-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |duration| duration.as_nanos())
        ));
        fs::create_dir_all(&root)?;
        let path = root.join("events.jsonl");
        fs::write(&path, "{\"table\":\"users\",\"kind\":\"insert\",\"source_key\":\"1\"}\nnot-json\n")?;

        let error = read_event_file(&path).expect_err("invalid json should fail");
        assert!(matches!(error, CdcError::Parse { line: 2, .. }));

        fs::remove_dir_all(root)?;
        Ok(())
    }
}