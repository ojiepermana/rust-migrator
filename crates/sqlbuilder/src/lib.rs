use thiserror::Error;

pub const UUIDV7_SQL: &str = "uuidv7()";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceReadSpec {
    pub source_table: String,
    pub projection: Vec<String>,
    pub source_filter: Option<String>,
    pub predicate: SourceReadPredicate,
    pub order_by: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceReadPredicate {
    FullTable,
    Range {
        column: String,
        lower_bound_param: String,
        upper_bound_param: String,
    },
    ParentRange {
        parent_table: String,
        parent_date_column: String,
        parent_join_column: String,
        parent_key_column: String,
        lower_bound_param: String,
        upper_bound_param: String,
    },
    HashBucket {
        column: String,
        buckets: u64,
        bucket_param: String,
    },
    RawSql {
        sql: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagingColumnSpec {
    pub name: String,
    pub sql_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagingTableSpec {
    pub table: String,
    pub columns: Vec<StagingColumnSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappingTableSpec {
    pub table: String,
    pub old_id_column: String,
    pub new_id_column: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexSpec {
    pub name: String,
    pub table: String,
    pub columns: Vec<String>,
    pub unique: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappingUpsertSpec {
    pub staging_table: String,
    pub mapping_table: String,
    pub source_column: String,
    pub old_id_column: String,
    pub new_id_column: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyIntoStagingSpec {
    pub table: String,
    pub columns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LoadIntoTargetSpec {
    pub staging_table: String,
    pub target_table: String,
    pub columns: Vec<LoadColumnSpec>,
    /// Target columns that make a re-run idempotent. When non-empty the final
    /// insert appends `ON CONFLICT (..) DO NOTHING` so loading the same chunk
    /// twice never duplicates target rows.
    pub conflict_columns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpsertIntoTargetSpec {
    pub staging_table: String,
    pub target_table: String,
    pub columns: Vec<LoadColumnSpec>,
    pub conflict_columns: Vec<String>,
}

/// Inputs for a deferred foreign-key constraint hook (`ADD CONSTRAINT .. NOT
/// VALID`, later `VALIDATE CONSTRAINT`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeyConstraintSpec {
    pub table: String,
    pub constraint: String,
    pub column: String,
    pub referenced_table: String,
    pub referenced_column: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadColumnSpec {
    pub target_column: String,
    pub expression: LoadValueExpression,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoadValueExpression {
    StagingColumn {
        source_column: String,
    },
    PrimaryKeyMapping {
        mapping_table: String,
        source_column: String,
        mapping_old_column: String,
        mapping_new_column: String,
    },
    ForeignKeyMapping {
        mapping_table: String,
        source_column: String,
        mapping_old_column: String,
        mapping_new_column: String,
        nullable: bool,
    },
    RawExpression {
        sql: String,
        source_column: Option<String>,
    },
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SqlBuilderError {
    #[error("unsafe identifier `{value}`")]
    UnsafeIdentifier { value: String },
    #[error("{context} requires at least one column")]
    MissingColumns { context: &'static str },
    #[error("target upsert requires at least one conflict column")]
    MissingConflictColumns,
    #[error("expression `{sql}` references {{source}} but source_column is missing")]
    MissingExpressionSource { sql: String },
    #[error("{context} contains forbidden operator SQL: `{sql}`")]
    UnsafeOperatorSql { context: &'static str, sql: String },
}

/// Patterns operator-supplied SQL fragments must never contain.
///
/// This mirrors the config-layer guard so the builder is a defense-in-depth
/// backstop: even a spec constructed directly in code cannot smuggle a statement
/// terminator, SQL comment, or DDL/DCL verb into a generated query.
const FORBIDDEN_SQL_PATTERNS: &[&str] = &[
    ";", "--", "/*", "*/", " drop ", " truncate ", " alter ", " create ", " grant ", " revoke ",
];

/// Returns `true` when an operator-supplied SQL fragment is free of forbidden patterns.
#[must_use]
pub fn is_safe_operator_sql(sql: &str) -> bool {
    let lowered = sql.to_ascii_lowercase();
    !FORBIDDEN_SQL_PATTERNS
        .iter()
        .any(|pattern| lowered.contains(pattern))
}

/// Guard an operator-supplied SQL fragment used in `expression`, `source_filter`,
/// or `custom_sql`.
///
/// # Errors
///
/// Returns [`SqlBuilderError::UnsafeOperatorSql`] when the fragment contains a
/// statement terminator, SQL comment, or DDL/DCL verb.
pub fn guard_operator_sql(context: &'static str, sql: &str) -> Result<(), SqlBuilderError> {
    if is_safe_operator_sql(sql) {
        Ok(())
    } else {
        Err(SqlBuilderError::UnsafeOperatorSql {
            context,
            sql: sql.to_string(),
        })
    }
}

pub fn is_safe_identifier(input: &str) -> bool {
    let mut chars = input.chars();
    match chars.next() {
        Some(first) if first == '_' || first.is_ascii_alphabetic() => {}
        _ => return false,
    }

    chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric())
}

pub fn quote_mysql_identifier(input: &str) -> Result<String, SqlBuilderError> {
    quote_identifier_parts(input, '`')
}

pub fn quote_postgres_identifier(input: &str) -> Result<String, SqlBuilderError> {
    quote_identifier_parts(input, '"')
}

pub fn build_source_read_sql(spec: &SourceReadSpec) -> Result<String, SqlBuilderError> {
    if spec.projection.is_empty() {
        return Err(SqlBuilderError::MissingColumns {
            context: "source read",
        });
    }

    let projection = spec
        .projection
        .iter()
        .map(|column| alias_mysql_column("src", column))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    let source_table = quote_mysql_identifier(&spec.source_table)?;
    let mut sql = format!("SELECT {projection} FROM {source_table} AS src");
    let mut predicates = Vec::new();

    match &spec.predicate {
        SourceReadPredicate::FullTable => {}
        SourceReadPredicate::Range {
            column,
            lower_bound_param,
            upper_bound_param,
        } => {
            let column = alias_mysql_column("src", column)?;
            predicates.push(format!("{column} >= :{lower_bound_param}"));
            predicates.push(format!("{column} < :{upper_bound_param}"));
        }
        SourceReadPredicate::ParentRange {
            parent_table,
            parent_date_column,
            parent_join_column,
            parent_key_column,
            lower_bound_param,
            upper_bound_param,
        } => {
            let parent_table = quote_mysql_identifier(parent_table)?;
            let child_join = alias_mysql_column("src", parent_join_column)?;
            let parent_join = alias_mysql_column("parent", parent_key_column)?;
            let parent_date = alias_mysql_column("parent", parent_date_column)?;
            sql.push_str(&format!(" JOIN {parent_table} AS parent ON {child_join} = {parent_join}"));
            predicates.push(format!("{parent_date} >= :{lower_bound_param}"));
            predicates.push(format!("{parent_date} < :{upper_bound_param}"));
        }
        SourceReadPredicate::HashBucket {
            column,
            buckets,
            bucket_param,
        } => {
            let column = alias_mysql_column("src", column)?;
            predicates.push(format!(
                "MOD(CRC32(CAST(COALESCE({column}, '') AS CHAR)), {buckets}) = :{bucket_param}"
            ));
        }
        SourceReadPredicate::RawSql { sql: predicate_sql } => {
            guard_operator_sql("custom_sql", predicate_sql)?;
            predicates.push(format!("({predicate_sql})"));
        }
    }

    if let Some(source_filter) = &spec.source_filter {
        guard_operator_sql("source_filter", source_filter)?;
        predicates.push(format!("({source_filter})"));
    }
    if !predicates.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&predicates.join(" AND "));
    }
    if !spec.order_by.is_empty() {
        let order_by = spec
            .order_by
            .iter()
            .map(|column| alias_mysql_column("src", column))
            .collect::<Result<Vec<_>, _>>()?
            .join(", ");
        sql.push_str(" ORDER BY ");
        sql.push_str(&order_by);
    }

    Ok(sql)
}

pub fn build_create_staging_table_sql(spec: &StagingTableSpec) -> Result<String, SqlBuilderError> {
    if spec.columns.is_empty() {
        return Err(SqlBuilderError::MissingColumns {
            context: "staging table",
        });
    }

    let table = quote_postgres_identifier(&spec.table)?;
    let columns = spec
        .columns
        .iter()
        .map(|column| {
            Ok(format!(
                "{} {}",
                quote_postgres_identifier(&column.name)?,
                normalize_sql_type(&column.sql_type)
            ))
        })
        .collect::<Result<Vec<_>, SqlBuilderError>>()?
        .join(", ");

    // Staging is UNLOGGED: it is rebuilt per chunk and never the source of
    // truth, so skipping WAL makes bulk COPY loads faster. The mapping table,
    // by contrast, stays LOGGED.
    Ok(format!("CREATE UNLOGGED TABLE IF NOT EXISTS {table} ({columns})"))
}

/// Build a repeatable `CREATE SCHEMA IF NOT EXISTS` statement.
///
/// # Errors
///
/// Returns [`SqlBuilderError::UnsafeIdentifier`] when `schema` is not a safe identifier.
pub fn build_create_schema_sql(schema: &str) -> Result<String, SqlBuilderError> {
    let schema = quote_postgres_identifier(schema)?;
    Ok(format!("CREATE SCHEMA IF NOT EXISTS {schema}"))
}

/// Build a repeatable `CREATE [UNIQUE] INDEX IF NOT EXISTS` statement.
///
/// # Errors
///
/// Returns [`SqlBuilderError::MissingColumns`] when no columns are given, or
/// [`SqlBuilderError::UnsafeIdentifier`] when any identifier is unsafe.
pub fn build_create_index_sql(spec: &IndexSpec) -> Result<String, SqlBuilderError> {
    if spec.columns.is_empty() {
        return Err(SqlBuilderError::MissingColumns { context: "index" });
    }

    let name = quote_postgres_identifier(&spec.name)?;
    let table = quote_postgres_identifier(&spec.table)?;
    let columns = spec
        .columns
        .iter()
        .map(|column| quote_postgres_identifier(column))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    let unique = if spec.unique { "UNIQUE " } else { "" };

    Ok(format!(
        "CREATE {unique}INDEX IF NOT EXISTS {name} ON {table} ({columns})"
    ))
}

pub fn build_create_mapping_table_sql(spec: &MappingTableSpec) -> Result<String, SqlBuilderError> {
    let table = quote_postgres_identifier(&spec.table)?;
    let old_id_column = quote_postgres_identifier(&spec.old_id_column)?;
    let new_id_column = quote_postgres_identifier(&spec.new_id_column)?;

    Ok(format!(
        "CREATE TABLE IF NOT EXISTS {table} ({old_id_column} TEXT PRIMARY KEY, {new_id_column} UUID NOT NULL UNIQUE)"
    ))
}

/// Constraint hook: add a foreign key as `NOT VALID` so existing rows are not
/// scanned during load, then validate it later in a separate step. All
/// identifiers are validated.
pub fn build_add_foreign_key_not_valid_sql(spec: &ForeignKeyConstraintSpec) -> Result<String, SqlBuilderError> {
    let table = quote_postgres_identifier(&spec.table)?;
    let constraint = quote_postgres_identifier(&spec.constraint)?;
    let column = quote_postgres_identifier(&spec.column)?;
    let referenced_table = quote_postgres_identifier(&spec.referenced_table)?;
    let referenced_column = quote_postgres_identifier(&spec.referenced_column)?;

    Ok(format!(
        "ALTER TABLE {table} ADD CONSTRAINT {constraint} FOREIGN KEY ({column}) REFERENCES {referenced_table} ({referenced_column}) NOT VALID"
    ))
}

/// Constraint hook: validate a previously `NOT VALID` constraint.
pub fn build_validate_constraint_sql(table: &str, constraint: &str) -> Result<String, SqlBuilderError> {
    let table = quote_postgres_identifier(table)?;
    let constraint = quote_postgres_identifier(constraint)?;
    Ok(format!("ALTER TABLE {table} VALIDATE CONSTRAINT {constraint}"))
}

pub fn build_mapping_upsert_sql(spec: &MappingUpsertSpec) -> Result<String, SqlBuilderError> {
    let mapping_table = quote_postgres_identifier(&spec.mapping_table)?;
    let staging_table = quote_postgres_identifier(&spec.staging_table)?;
    let source_column = alias_postgres_column("staging", &spec.source_column)?;
    let old_id_column = quote_postgres_identifier(&spec.old_id_column)?;
    let new_id_column = quote_postgres_identifier(&spec.new_id_column)?;
    let existing_old_id = alias_postgres_column("existing", &spec.old_id_column)?;

    Ok(format!(
        "INSERT INTO {mapping_table} ({old_id_column}, {new_id_column}) SELECT DISTINCT {source_column}, {UUIDV7_SQL} FROM {staging_table} AS staging LEFT JOIN {mapping_table} AS existing ON {existing_old_id} = {source_column} WHERE {source_column} IS NOT NULL AND {existing_old_id} IS NULL"
    ))
}

pub fn build_copy_into_staging_sql(spec: &CopyIntoStagingSpec) -> Result<String, SqlBuilderError> {
    if spec.columns.is_empty() {
        return Err(SqlBuilderError::MissingColumns {
            context: "copy into staging",
        });
    }

    let table = quote_postgres_identifier(&spec.table)?;
    let columns = spec
        .columns
        .iter()
        .map(|column| quote_postgres_identifier(column))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");

    Ok(format!(
        "COPY {table} ({columns}) FROM STDIN WITH (FORMAT text)"
    ))
}

pub fn build_load_into_target_sql(spec: &LoadIntoTargetSpec) -> Result<String, SqlBuilderError> {
    let rendered = render_target_insert_select(spec)?;

    if spec.conflict_columns.is_empty() {
        return Ok(rendered.sql);
    }

    let conflict_columns = spec
        .conflict_columns
        .iter()
        .map(|column| quote_postgres_identifier(column))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");

    Ok(format!(
        "{} ON CONFLICT ({conflict_columns}) DO NOTHING",
        rendered.sql
    ))
}

pub fn build_upsert_into_target_sql(spec: &UpsertIntoTargetSpec) -> Result<String, SqlBuilderError> {
    if spec.conflict_columns.is_empty() {
        return Err(SqlBuilderError::MissingConflictColumns);
    }

    let rendered = render_target_insert_select(&LoadIntoTargetSpec {
        staging_table: spec.staging_table.clone(),
        target_table: spec.target_table.clone(),
        columns: spec.columns.clone(),
        conflict_columns: Vec::new(),
    })?;
    let conflict_columns = spec
        .conflict_columns
        .iter()
        .map(|column| quote_postgres_identifier(column))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    let update_assignments = spec
        .columns
        .iter()
        .filter(|column| !spec.conflict_columns.iter().any(|conflict| conflict == &column.target_column))
        .map(|column| {
            let target_column = quote_postgres_identifier(&column.target_column)?;
            Ok(format!("{target_column} = EXCLUDED.{target_column}"))
        })
        .collect::<Result<Vec<_>, SqlBuilderError>>()?;

    if update_assignments.is_empty() {
        return Ok(format!(
            "{} ON CONFLICT ({conflict_columns}) DO NOTHING",
            rendered.sql
        ));
    }

    Ok(format!(
        "{} ON CONFLICT ({conflict_columns}) DO UPDATE SET {}",
        rendered.sql,
        update_assignments.join(", ")
    ))
}

fn render_target_insert_select(spec: &LoadIntoTargetSpec) -> Result<RenderedTargetInsert, SqlBuilderError> {
    if spec.columns.is_empty() {
        return Err(SqlBuilderError::MissingColumns {
            context: "target load",
        });
    }

    let target_table = quote_postgres_identifier(&spec.target_table)?;
    let staging_table = quote_postgres_identifier(&spec.staging_table)?;
    let mut join_clauses = Vec::new();
    let mut select_expressions = Vec::new();

    for (index, column) in spec.columns.iter().enumerate() {
        let select_expression = match &column.expression {
            LoadValueExpression::StagingColumn { source_column } => {
                alias_postgres_column("staging", source_column)?
            }
            LoadValueExpression::PrimaryKeyMapping {
                mapping_table,
                source_column,
                mapping_old_column,
                mapping_new_column,
            } => {
                let alias = format!("pk_map_{index}");
                join_clauses.push(build_mapping_join(
                    MappingJoinKind::Left,
                    &alias,
                    mapping_table,
                    source_column,
                    mapping_old_column,
                )?);
                alias_postgres_column(&alias, mapping_new_column)?
            }
            LoadValueExpression::ForeignKeyMapping {
                mapping_table,
                source_column,
                mapping_old_column,
                mapping_new_column,
                nullable,
            } => {
                let alias = format!("fk_map_{index}");
                // A required FK must INNER JOIN so a missing parent mapping drops
                // the row instead of writing a NULL foreign key; a nullable FK
                // LEFT JOINs and keeps the row with a NULL reference.
                let kind = if *nullable {
                    MappingJoinKind::Left
                } else {
                    MappingJoinKind::Inner
                };
                join_clauses.push(build_mapping_join(
                    kind,
                    &alias,
                    mapping_table,
                    source_column,
                    mapping_old_column,
                )?);
                alias_postgres_column(&alias, mapping_new_column)?
            }
            LoadValueExpression::RawExpression { sql, source_column } => {
                render_raw_expression(sql, source_column.as_deref())?
            }
        };
        select_expressions.push(format!(
            "{} AS {}",
            select_expression,
            quote_postgres_identifier(&column.target_column)?
        ));
    }

    let target_columns = spec
        .columns
        .iter()
        .map(|column| quote_postgres_identifier(&column.target_column))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    let select_list = select_expressions.join(", ");
    let mut sql = format!(
        "INSERT INTO {target_table} ({target_columns}) SELECT {select_list} FROM {staging_table} AS staging"
    );
    if !join_clauses.is_empty() {
        sql.push(' ');
        sql.push_str(&join_clauses.join(" "));
    }

    Ok(RenderedTargetInsert {
        sql,
        target_columns: spec
            .columns
            .iter()
            .map(|column| column.target_column.clone())
            .collect(),
    })
}

struct RenderedTargetInsert {
    sql: String,
    #[allow(dead_code)]
    target_columns: Vec<String>,
}

fn quote_identifier_parts(input: &str, quote_char: char) -> Result<String, SqlBuilderError> {
    input
        .split('.')
        .map(|part| {
            if is_safe_identifier(part) {
                Ok(format!("{quote_char}{part}{quote_char}"))
            } else {
                Err(SqlBuilderError::UnsafeIdentifier {
                    value: input.to_string(),
                })
            }
        })
        .collect::<Result<Vec<_>, _>>()
        .map(|parts| parts.join("."))
}

fn alias_mysql_column(alias: &str, column: &str) -> Result<String, SqlBuilderError> {
    Ok(format!("{alias}.{}", quote_mysql_identifier(column)?))
}

fn alias_postgres_column(alias: &str, column: &str) -> Result<String, SqlBuilderError> {
    Ok(format!("{alias}.{}", quote_postgres_identifier(column)?))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MappingJoinKind {
    /// Keep staging rows even when no mapping row matches (nullable FK / PK).
    Left,
    /// Drop staging rows without a mapping row (required FK) so a NULL foreign
    /// key is never written to the target.
    Inner,
}

impl MappingJoinKind {
    const fn keyword(self) -> &'static str {
        match self {
            MappingJoinKind::Left => "LEFT JOIN",
            MappingJoinKind::Inner => "INNER JOIN",
        }
    }
}

fn build_mapping_join(
    kind: MappingJoinKind,
    alias: &str,
    mapping_table: &str,
    source_column: &str,
    mapping_old_column: &str,
) -> Result<String, SqlBuilderError> {
    let mapping_table = quote_postgres_identifier(mapping_table)?;
    let mapping_old_column = alias_postgres_column(alias, mapping_old_column)?;
    let source_column = alias_postgres_column("staging", source_column)?;
    Ok(format!(
        "{} {mapping_table} AS {alias} ON {mapping_old_column} = {source_column}",
        kind.keyword()
    ))
}

fn render_raw_expression(
    sql: &str,
    source_column: Option<&str>,
) -> Result<String, SqlBuilderError> {
    guard_operator_sql("expression", sql)?;
    if sql.contains("{source}") {
        let source_column = source_column.ok_or_else(|| SqlBuilderError::MissingExpressionSource {
            sql: sql.to_string(),
        })?;
        return Ok(sql.replace("{source}", &alias_postgres_column("staging", source_column)?));
    }

    Ok(sql.to_string())
}

fn normalize_sql_type(input: &str) -> String {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        "TEXT".to_string()
    } else {
        trimmed.to_ascii_uppercase()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quotes_identifiers_per_dialect() -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(quote_mysql_identifier("users")?, "`users`");
        assert_eq!(quote_postgres_identifier("staging.users")?, "\"staging\".\"users\"");
        assert!(quote_postgres_identifier("users;drop").is_err());
        Ok(())
    }

    #[test]
    fn builds_mysql_source_read_sql() -> Result<(), Box<dyn std::error::Error>> {
        let sql = build_source_read_sql(&SourceReadSpec {
            source_table: "users".to_string(),
            projection: vec!["id_user".to_string(), "email".to_string()],
            source_filter: Some("is_deleted = 0".to_string()),
            predicate: SourceReadPredicate::Range {
                column: "id_user".to_string(),
                lower_bound_param: "chunk_start".to_string(),
                upper_bound_param: "chunk_end".to_string(),
            },
            order_by: vec!["id_user".to_string()],
        })?;

        assert_eq!(sql, "SELECT src.`id_user`, src.`email` FROM `users` AS src WHERE src.`id_user` >= :chunk_start AND src.`id_user` < :chunk_end AND (is_deleted = 0) ORDER BY src.`id_user`");
        Ok(())
    }

    #[test]
    fn builds_parent_range_source_sql() -> Result<(), Box<dyn std::error::Error>> {
        let sql = build_source_read_sql(&SourceReadSpec {
            source_table: "transaction_items".to_string(),
            projection: vec!["id_item".to_string(), "transaction_id".to_string()],
            source_filter: None,
            predicate: SourceReadPredicate::ParentRange {
                parent_table: "transactions".to_string(),
                parent_date_column: "created_at".to_string(),
                parent_join_column: "transaction_id".to_string(),
                parent_key_column: "id_transaction".to_string(),
                lower_bound_param: "chunk_start".to_string(),
                upper_bound_param: "chunk_end".to_string(),
            },
            order_by: vec!["transaction_id".to_string(), "id_item".to_string()],
        })?;

        assert!(sql.contains("JOIN `transactions` AS parent ON src.`transaction_id` = parent.`id_transaction`"));
        assert!(sql.contains("parent.`created_at` >= :chunk_start"));
        assert!(sql.contains("ORDER BY src.`transaction_id`, src.`id_item`"));
        Ok(())
    }

    #[test]
    fn builds_staging_mapping_and_copy_sql() -> Result<(), Box<dyn std::error::Error>> {
        let staging = build_create_staging_table_sql(&StagingTableSpec {
            table: "staging.users".to_string(),
            columns: vec![
                StagingColumnSpec {
                    name: "id_user".to_string(),
                    sql_type: "uuid".to_string(),
                },
                StagingColumnSpec {
                    name: "email".to_string(),
                    sql_type: "text".to_string(),
                },
            ],
        })?;
        let mapping = build_create_mapping_table_sql(&MappingTableSpec {
            table: "migration.map_users".to_string(),
            old_id_column: "old_id_user".to_string(),
            new_id_column: "new_user_id".to_string(),
        })?;
        let copy = build_copy_into_staging_sql(&CopyIntoStagingSpec {
            table: "staging.users".to_string(),
            columns: vec!["id_user".to_string(), "email".to_string()],
        })?;

        // Staging is UNLOGGED (rebuilt per chunk); the mapping table stays
        // LOGGED because it is the persistent source of truth (L117/L118).
        assert_eq!(staging, "CREATE UNLOGGED TABLE IF NOT EXISTS \"staging\".\"users\" (\"id_user\" UUID, \"email\" TEXT)");
        assert_eq!(mapping, "CREATE TABLE IF NOT EXISTS \"migration\".\"map_users\" (\"old_id_user\" TEXT PRIMARY KEY, \"new_user_id\" UUID NOT NULL UNIQUE)");
        assert!(!mapping.contains("UNLOGGED"), "mapping table must be LOGGED");
        assert_eq!(copy, "COPY \"staging\".\"users\" (\"id_user\", \"email\") FROM STDIN WITH (FORMAT text)");
        Ok(())
    }

    #[test]
    fn builds_constraint_hooks() -> Result<(), Box<dyn std::error::Error>> {
        let add = build_add_foreign_key_not_valid_sql(&ForeignKeyConstraintSpec {
            table: "public.transactions".to_string(),
            constraint: "fk_transactions_user".to_string(),
            column: "user_id".to_string(),
            referenced_table: "public.users".to_string(),
            referenced_column: "id".to_string(),
        })?;
        assert_eq!(
            add,
            "ALTER TABLE \"public\".\"transactions\" ADD CONSTRAINT \"fk_transactions_user\" FOREIGN KEY (\"user_id\") REFERENCES \"public\".\"users\" (\"id\") NOT VALID"
        );

        let validate = build_validate_constraint_sql("public.transactions", "fk_transactions_user")?;
        assert_eq!(
            validate,
            "ALTER TABLE \"public\".\"transactions\" VALIDATE CONSTRAINT \"fk_transactions_user\""
        );

        // Identifiers are validated.
        assert!(build_validate_constraint_sql("public.transactions", "fk; DROP TABLE x").is_err());
        Ok(())
    }

    #[test]
    fn builds_mapping_upsert_and_target_load_sql() -> Result<(), Box<dyn std::error::Error>> {
        let upsert = build_mapping_upsert_sql(&MappingUpsertSpec {
            staging_table: "staging.users".to_string(),
            mapping_table: "migration.map_users".to_string(),
            source_column: "id_user".to_string(),
            old_id_column: "old_id_user".to_string(),
            new_id_column: "new_user_id".to_string(),
        })?;
        let load = build_load_into_target_sql(&LoadIntoTargetSpec {
            staging_table: "staging.users".to_string(),
            target_table: "public.users".to_string(),
            columns: vec![
                LoadColumnSpec {
                    target_column: "id".to_string(),
                    expression: LoadValueExpression::PrimaryKeyMapping {
                        mapping_table: "migration.map_users".to_string(),
                        source_column: "id_user".to_string(),
                        mapping_old_column: "old_id_user".to_string(),
                        mapping_new_column: "new_user_id".to_string(),
                    },
                },
                LoadColumnSpec {
                    target_column: "email".to_string(),
                    expression: LoadValueExpression::StagingColumn {
                        source_column: "email".to_string(),
                    },
                },
                LoadColumnSpec {
                    target_column: "country_id".to_string(),
                    expression: LoadValueExpression::ForeignKeyMapping {
                        mapping_table: "migration.map_countries".to_string(),
                        source_column: "country_id_old".to_string(),
                        mapping_old_column: "old_country_id".to_string(),
                        mapping_new_column: "new_country_id".to_string(),
                        nullable: false,
                    },
                },
                LoadColumnSpec {
                    target_column: "amount".to_string(),
                    expression: LoadValueExpression::RawExpression {
                        sql: "ROUND({source})::integer".to_string(),
                        source_column: Some("amount_raw".to_string()),
                    },
                },
            ],
            conflict_columns: vec!["id".to_string()],
        })?;

        assert!(upsert.contains("INSERT INTO \"migration\".\"map_users\""));
        assert!(upsert.contains("SELECT DISTINCT staging.\"id_user\", uuidv7()"));
        assert!(load.contains("INSERT INTO \"public\".\"users\" (\"id\", \"email\", \"country_id\", \"amount\")"));
        assert!(load.contains("LEFT JOIN \"migration\".\"map_users\" AS pk_map_0 ON pk_map_0.\"old_id_user\" = staging.\"id_user\""));
        assert!(load.contains("INNER JOIN \"migration\".\"map_countries\" AS fk_map_2 ON fk_map_2.\"old_country_id\" = staging.\"country_id_old\""));
        assert!(load.contains("ROUND(staging.\"amount_raw\")::integer AS \"amount\""));
        // Idempotency guard: re-running a chunk must not duplicate rows.
        assert!(load.ends_with("ON CONFLICT (\"id\") DO NOTHING"));
        Ok(())
    }

    #[test]
    fn builds_upsert_into_target_sql() -> Result<(), Box<dyn std::error::Error>> {
        let upsert = build_upsert_into_target_sql(&UpsertIntoTargetSpec {
            staging_table: "staging.users".to_string(),
            target_table: "public.users".to_string(),
            conflict_columns: vec!["id".to_string()],
            columns: vec![
                LoadColumnSpec {
                    target_column: "id".to_string(),
                    expression: LoadValueExpression::PrimaryKeyMapping {
                        mapping_table: "migration.map_users".to_string(),
                        source_column: "id_user".to_string(),
                        mapping_old_column: "old_id_user".to_string(),
                        mapping_new_column: "new_user_id".to_string(),
                    },
                },
                LoadColumnSpec {
                    target_column: "name".to_string(),
                    expression: LoadValueExpression::StagingColumn {
                        source_column: "name".to_string(),
                    },
                },
            ],
        })?;

        assert!(upsert.contains("INSERT INTO \"public\".\"users\" (\"id\", \"name\")"));
        assert!(upsert.contains("LEFT JOIN \"migration\".\"map_users\" AS pk_map_0 ON pk_map_0.\"old_id_user\" = staging.\"id_user\""));
        assert!(upsert.contains("ON CONFLICT (\"id\") DO UPDATE SET \"name\" = EXCLUDED.\"name\""));
        Ok(())
    }

    #[test]
    fn rejects_source_placeholder_without_source_column() {
        let error = build_load_into_target_sql(&LoadIntoTargetSpec {
            staging_table: "staging.users".to_string(),
            target_table: "public.users".to_string(),
            columns: vec![LoadColumnSpec {
                target_column: "amount".to_string(),
                expression: LoadValueExpression::RawExpression {
                    sql: "ROUND({source})::integer".to_string(),
                    source_column: None,
                },
            }],
            ..Default::default()
        })
        .expect_err("missing source_column should fail");

        assert_eq!(
            error,
            SqlBuilderError::MissingExpressionSource {
                sql: "ROUND({source})::integer".to_string(),
            }
        );
    }

    #[test]
    fn nullable_foreign_key_uses_left_join() -> Result<(), Box<dyn std::error::Error>> {
        let load = build_load_into_target_sql(&LoadIntoTargetSpec {
            staging_table: "staging.users".to_string(),
            target_table: "public.users".to_string(),
            columns: vec![LoadColumnSpec {
                target_column: "manager_id".to_string(),
                expression: LoadValueExpression::ForeignKeyMapping {
                    mapping_table: "migration.map_users".to_string(),
                    source_column: "manager_old_id".to_string(),
                    mapping_old_column: "old_id_user".to_string(),
                    mapping_new_column: "new_user_id".to_string(),
                    nullable: true,
                },
            }],
            ..Default::default()
        })?;

        assert!(load.contains("LEFT JOIN \"migration\".\"map_users\" AS fk_map_0"));
        assert!(!load.contains("INNER JOIN"));
        Ok(())
    }

    #[test]
    fn required_foreign_key_uses_inner_join() -> Result<(), Box<dyn std::error::Error>> {
        let load = build_load_into_target_sql(&LoadIntoTargetSpec {
            staging_table: "staging.orders".to_string(),
            target_table: "public.orders".to_string(),
            columns: vec![LoadColumnSpec {
                target_column: "customer_id".to_string(),
                expression: LoadValueExpression::ForeignKeyMapping {
                    mapping_table: "migration.map_customers".to_string(),
                    source_column: "customer_old_id".to_string(),
                    mapping_old_column: "old_id_customer".to_string(),
                    mapping_new_column: "new_customer_id".to_string(),
                    nullable: false,
                },
            }],
            ..Default::default()
        })?;

        assert!(load.contains("INNER JOIN \"migration\".\"map_customers\" AS fk_map_0"));
        assert!(!load.contains("LEFT JOIN"));
        Ok(())
    }

    #[test]
    fn builds_repeatable_schema_and_index_ddl() -> Result<(), Box<dyn std::error::Error>> {
        let schema = build_create_schema_sql("migration")?;
        let index = build_create_index_sql(&IndexSpec {
            name: "ix_map_users_new".to_string(),
            table: "migration.map_users".to_string(),
            columns: vec!["new_user_id".to_string()],
            unique: true,
        })?;
        let multi = build_create_index_sql(&IndexSpec {
            name: "ix_orders_customer".to_string(),
            table: "public.orders".to_string(),
            columns: vec!["customer_id".to_string(), "created_at".to_string()],
            unique: false,
        })?;

        assert_eq!(schema, "CREATE SCHEMA IF NOT EXISTS \"migration\"");
        assert_eq!(
            index,
            "CREATE UNIQUE INDEX IF NOT EXISTS \"ix_map_users_new\" ON \"migration\".\"map_users\" (\"new_user_id\")"
        );
        assert_eq!(
            multi,
            "CREATE INDEX IF NOT EXISTS \"ix_orders_customer\" ON \"public\".\"orders\" (\"customer_id\", \"created_at\")"
        );
        assert!(build_create_index_sql(&IndexSpec {
            name: "ix".to_string(),
            table: "t".to_string(),
            columns: Vec::new(),
            unique: false,
        })
        .is_err());
        Ok(())
    }

    #[test]
    fn guards_operator_supplied_sql_fragments() {
        assert!(is_safe_operator_sql("amount > 0 AND status = 'ok'"));
        assert!(!is_safe_operator_sql("1=1; DROP TABLE users"));
        assert!(!is_safe_operator_sql("1=1 -- comment"));
        assert!(!is_safe_operator_sql("x = 1 /* hidden */"));

        // source_filter is guarded inside the source read builder.
        let filter_err = build_source_read_sql(&SourceReadSpec {
            source_table: "users".to_string(),
            projection: vec!["id".to_string()],
            source_filter: Some("1=1; DROP TABLE users".to_string()),
            predicate: SourceReadPredicate::FullTable,
            order_by: Vec::new(),
        })
        .expect_err("dangerous source_filter must be rejected");
        assert!(matches!(
            filter_err,
            SqlBuilderError::UnsafeOperatorSql { context: "source_filter", .. }
        ));

        // custom_sql (RawSql predicate) is guarded too.
        let custom_err = build_source_read_sql(&SourceReadSpec {
            source_table: "users".to_string(),
            projection: vec!["id".to_string()],
            source_filter: None,
            predicate: SourceReadPredicate::RawSql {
                sql: "id IN (SELECT id FROM t); DELETE FROM t".to_string(),
            },
            order_by: Vec::new(),
        })
        .expect_err("dangerous custom_sql must be rejected");
        assert!(matches!(
            custom_err,
            SqlBuilderError::UnsafeOperatorSql { context: "custom_sql", .. }
        ));

        // expression is guarded inside the target load builder.
        let expr_err = build_load_into_target_sql(&LoadIntoTargetSpec {
            staging_table: "staging.users".to_string(),
            target_table: "public.users".to_string(),
            columns: vec![LoadColumnSpec {
                target_column: "x".to_string(),
                expression: LoadValueExpression::RawExpression {
                    sql: "1; DROP TABLE users".to_string(),
                    source_column: None,
                },
            }],
            ..Default::default()
        })
        .expect_err("dangerous expression must be rejected");
        assert!(matches!(
            expr_err,
            SqlBuilderError::UnsafeOperatorSql { context: "expression", .. }
        ));
    }

    #[test]
    fn rejects_upsert_without_conflict_columns() {
        let error = build_upsert_into_target_sql(&UpsertIntoTargetSpec {
            staging_table: "staging.users".to_string(),
            target_table: "public.users".to_string(),
            conflict_columns: Vec::new(),
            columns: vec![LoadColumnSpec {
                target_column: "id".to_string(),
                expression: LoadValueExpression::StagingColumn {
                    source_column: "id".to_string(),
                },
            }],
        })
        .expect_err("missing conflict columns should fail");

        assert_eq!(error, SqlBuilderError::MissingConflictColumns);
    }
}