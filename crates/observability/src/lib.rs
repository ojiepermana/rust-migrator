use std::fmt;

use anyhow::Error;
use tracing_subscriber::EnvFilter;
use url::Url;

pub const LOG_FIELDS: &[&str] = &[
    "run_id",
    "table",
    "chunk_key",
    "status",
    "duration_ms",
    "source_rows",
    "staging_rows",
    "target_rows",
    "error_type",
    "error_message",
];

/// Operational classification for a migration failure.
///
/// Operators triage on this class rather than on the raw error string: only
/// [`ErrorClass::Retryable`] failures are safe to re-run automatically.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorClass {
    /// Transient failure (deadlock, timeout) safe to retry as-is.
    Retryable,
    /// Permanent failure that will recur on retry without intervention.
    Fatal,
    /// Source/target mismatch surfaced by validation (count, mapping, aggregate).
    DataQuality,
    /// Operator configuration is invalid or contradictory.
    Configuration,
    /// Connectivity or environment failure outside the migration logic.
    Infrastructure,
}

impl ErrorClass {
    /// Stable lowercase token used in logs and the validation report.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            ErrorClass::Retryable => "retryable",
            ErrorClass::Fatal => "fatal",
            ErrorClass::DataQuality => "data_quality",
            ErrorClass::Configuration => "configuration",
            ErrorClass::Infrastructure => "infrastructure",
        }
    }

    /// Whether a failure of this class is safe to re-run without operator action.
    #[must_use]
    pub const fn is_retryable(self) -> bool {
        matches!(self, ErrorClass::Retryable)
    }
}

impl fmt::Display for ErrorClass {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// A single operator-facing progress observation for a table or chunk.
///
/// This is the decoupling boundary between execution and observability: the
/// engine and scheduler emit [`ProgressEvent`]s through a [`ProgressSink`], so
/// neither has to reach into the jobs repository or a database to report status.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProgressEvent {
    pub run_id: String,
    pub table: String,
    pub chunk_key: Option<String>,
    pub status: String,
    pub duration_ms: Option<u64>,
    pub source_rows: Option<u64>,
    pub staging_rows: Option<u64>,
    pub target_rows: Option<u64>,
    pub error_type: Option<ErrorClass>,
    pub error_message: Option<String>,
}

impl ProgressEvent {
    /// Start a table/run-scoped event with the given status; optional fields stay unset.
    #[must_use]
    pub fn new(run_id: impl Into<String>, table: impl Into<String>, status: impl Into<String>) -> Self {
        Self {
            run_id: run_id.into(),
            table: table.into(),
            status: status.into(),
            ..Self::default()
        }
    }

    /// Scope this event to a specific chunk.
    #[must_use]
    pub fn with_chunk(mut self, chunk_key: impl Into<String>) -> Self {
        self.chunk_key = Some(chunk_key.into());
        self
    }

    /// Attach a classified failure, masking the message before it is stored.
    #[must_use]
    pub fn with_error(mut self, class: ErrorClass, message: impl AsRef<str>) -> Self {
        self.error_type = Some(class);
        self.error_message = Some(mask_secrets(message.as_ref()));
        self
    }
}

/// Render a [`ProgressEvent`] as a stable, masked `key=value` line.
///
/// Every key in [`LOG_FIELDS`] is always present and in order so that downstream
/// log parsers see a fixed schema; unset optionals render with an empty value.
/// The error message is masked again here as a defense-in-depth measure.
#[must_use]
pub fn render_progress_line(event: &ProgressEvent) -> String {
    fn opt<T: fmt::Display>(value: &Option<T>) -> String {
        value.as_ref().map(ToString::to_string).unwrap_or_default()
    }

    let error_message = event
        .error_message
        .as_deref()
        .map(mask_secrets)
        .unwrap_or_default();

    format!(
        "run_id={} table={} chunk_key={} status={} duration_ms={} source_rows={} staging_rows={} target_rows={} error_type={} error_message={}",
        event.run_id,
        event.table,
        opt(&event.chunk_key),
        event.status,
        opt(&event.duration_ms),
        opt(&event.source_rows),
        opt(&event.staging_rows),
        opt(&event.target_rows),
        opt(&event.error_type),
        error_message,
    )
}

/// Receiver for [`ProgressEvent`]s emitted during a run.
///
/// Implementations must be cheap and non-blocking; they must never call into the
/// jobs repository or a database so that observability stays decoupled from
/// checkpoint persistence.
pub trait ProgressSink: Send + Sync {
    fn record(&self, event: &ProgressEvent);
}

/// A [`ProgressSink`] that drops every event; useful as a default.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopProgressSink;

impl ProgressSink for NoopProgressSink {
    fn record(&self, _event: &ProgressEvent) {}
}

/// A [`ProgressSink`] that emits each event as a structured `tracing` record.
#[derive(Debug, Clone, Copy, Default)]
pub struct TracingProgressSink;

impl ProgressSink for TracingProgressSink {
    fn record(&self, event: &ProgressEvent) {
        tracing::info!(target: "migrator::progress", "{}", render_progress_line(event));
    }
}

/// Initialize tracing with the workspace default env-filter behavior.
pub fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).without_time().init();
}

/// Format an operator-facing error message with secret masking applied.
#[must_use]
pub fn format_operator_error(error: &Error) -> String {
    format!("error: {}", mask_secrets(&format!("{error:#}")))
}

/// Mask sensitive values such as DSNs, passwords, and tokens before rendering.
#[must_use]
pub fn mask_secrets(input: &str) -> String {
    let mut masked = input.to_string();
    for scheme in ["mysql://", "postgres://", "postgresql://"] {
        masked = mask_url_sequence(&masked, scheme);
    }
    for key in ["password", "token", "secret", "dsn"] {
        masked = mask_key_value(&masked, key);
    }
    masked
}

fn mask_url_sequence(input: &str, scheme: &str) -> String {
    let mut output = String::new();
    let mut rest = input;

    while let Some(start) = rest.find(scheme) {
        output.push_str(&rest[..start]);
        let candidate = &rest[start..];
        let end = candidate
            .find(|ch: char| ch.is_whitespace() || matches!(ch, '\'' | '"' | ')' | ']' | '}' | ','))
            .unwrap_or(candidate.len());
        output.push_str(&mask_url_token(&candidate[..end]));
        rest = &candidate[end..];
    }

    output.push_str(rest);
    output
}

fn mask_url_token(token: &str) -> String {
    let Ok(mut url) = Url::parse(token) else {
        return token.to_string();
    };

    if !url.username().is_empty() {
        let _ = url.set_username("***");
    }
    if url.password().is_some() {
        let _ = url.set_password(Some("***"));
    }
    url.to_string()
}

fn mask_key_value(input: &str, key: &str) -> String {
    let lower = input.to_ascii_lowercase();
    let mut output = String::with_capacity(input.len());
    let mut index = 0usize;

    while let Some(found) = lower[index..].find(key) {
        let start = index + found;
        let key_end = start + key.len();
        let boundary_ok = start == 0
            || !input[..start]
                .chars()
                .next_back()
                .is_some_and(|ch| ch.is_ascii_alphanumeric() || ch == '_');
        if !boundary_ok {
            output.push_str(&input[index..key_end]);
            index = key_end;
            continue;
        }

        output.push_str(&input[index..key_end]);
        let mut cursor = key_end;
        while let Some(ch) = input[cursor..].chars().next() {
            if !ch.is_whitespace() {
                break;
            }
            output.push(ch);
            cursor += ch.len_utf8();
        }

        let Some(separator) = input[cursor..].chars().next() else {
            index = cursor;
            break;
        };
        if !matches!(separator, '=' | ':') {
            index = cursor;
            continue;
        }

        output.push(separator);
        cursor += separator.len_utf8();
        while let Some(ch) = input[cursor..].chars().next() {
            if !ch.is_whitespace() {
                break;
            }
            output.push(ch);
            cursor += ch.len_utf8();
        }

        let value_end = input[cursor..]
            .find(|ch: char| ch.is_whitespace() || matches!(ch, ',' | ';' | ')' | ']' | '}'))
            .map(|offset| cursor + offset)
            .unwrap_or(input.len());
        output.push_str("***");
        index = value_end;
    }

    output.push_str(&input[index..]);
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masks_url_credentials() {
        let masked = mask_secrets("failed to connect using mysql://demo:secret@db.internal:3306/app");

        assert!(masked.contains("mysql://***:***@db.internal:3306/app"));
        assert!(!masked.contains("secret@"));
    }

    #[test]
    fn masks_key_value_pairs() {
        let masked = mask_secrets("password=hunter2 token: abc123 dsn=postgres://user:pass@localhost/db");

        assert!(masked.contains("password=***"));
        assert!(masked.contains("token: ***"));
        assert!(masked.contains("dsn=***"));
        assert!(!masked.contains("hunter2"));
        assert!(!masked.contains("abc123"));
    }

    #[test]
    fn formats_operator_errors_with_masking() {
        let error = anyhow::anyhow!("connect failed for postgres://user:pass@localhost/app");

        let rendered = format_operator_error(&error);

        assert!(rendered.starts_with("error: "));
        assert!(rendered.contains("postgres://***:***@localhost/app"));
        assert!(!rendered.contains("user:pass"));
    }

    #[test]
    fn error_class_tokens_are_stable_and_retryable_is_isolated() {
        assert_eq!(ErrorClass::Retryable.as_str(), "retryable");
        assert_eq!(ErrorClass::Fatal.as_str(), "fatal");
        assert_eq!(ErrorClass::DataQuality.as_str(), "data_quality");
        assert_eq!(ErrorClass::Configuration.as_str(), "configuration");
        assert_eq!(ErrorClass::Infrastructure.as_str(), "infrastructure");
        assert!(ErrorClass::Retryable.is_retryable());
        for class in [
            ErrorClass::Fatal,
            ErrorClass::DataQuality,
            ErrorClass::Configuration,
            ErrorClass::Infrastructure,
        ] {
            assert!(!class.is_retryable());
        }
    }

    #[test]
    fn progress_line_keeps_required_fields_and_masks_secrets() {
        let event = ProgressEvent::new("run-1", "transactions", "failed")
            .with_chunk("transactions:id_range:0-100")
            .with_error(
                ErrorClass::Infrastructure,
                "connect failed for postgres://user:pass@localhost/app",
            );
        let event = ProgressEvent {
            duration_ms: Some(1200),
            source_rows: Some(100),
            staging_rows: Some(100),
            target_rows: Some(100),
            ..event
        };

        let line = render_progress_line(&event);

        // Every required field key is present and in order regardless of value.
        for key in LOG_FIELDS {
            assert!(line.contains(&format!("{key}=")), "missing field key `{key}` in `{line}`");
        }
        assert!(line.contains("error_type=infrastructure"));
        assert!(line.contains("postgres://***:***@localhost/app"));
        assert!(!line.contains("user:pass"));
    }

    #[test]
    fn progress_line_renders_unset_optionals_as_empty() {
        let event = ProgressEvent::new("run-1", "users", "running");

        let line = render_progress_line(&event);

        assert!(line.contains("chunk_key= "));
        assert!(line.contains("duration_ms= "));
        assert!(line.ends_with("error_message="));
    }
}