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
}