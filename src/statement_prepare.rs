//! Prepare every raw companion statement against a schema without running any.
//!
//! A release proves it can still run on a migrated database by preparing the
//! SQL it ships: a statement that names a dropped or renamed table or column
//! fails to prepare. Unlike query-plan checking this applies no plan policy, so
//! it can check an older tree against a newer schema, and it reports every
//! failing statement instead of stopping at the first.

use std::path::{Path, PathBuf};

use serde::Serialize;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Source(#[from] crate::Error),
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
}

type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Serialize)]
pub struct StatementPrepareReport {
    /// Statements prepared or attempted, one per companion function.
    pub statements: usize,
    pub failures: Vec<StatementPrepareFailure>,
}

impl StatementPrepareReport {
    pub fn passed(&self) -> bool {
        self.failures.is_empty()
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct StatementPrepareFailure {
    /// `path#function`, relative to the label root.
    pub statement: String,
    pub error: String,
}

/// Build an in-memory database from a schema dump, then prepare the statements
/// under each source root. `init_sql` declares the application's SQL functions.
pub fn check_schema(
    schema: &Path,
    source_roots: &[PathBuf],
    init_sql: Option<&Path>,
    label_root: &Path,
) -> Result<StatementPrepareReport> {
    let connection = rusqlite::Connection::open_in_memory()?;
    connection.pragma_update(None, "foreign_keys", true)?;
    if let Some(path) = init_sql {
        let sql = std::fs::read_to_string(path).map_err(|source| crate::Error::ReadInitSql {
            path: path.to_path_buf(),
            source,
        })?;
        crate::analyzer::register_analysis_functions(&connection, path, &sql)?;
    }
    let sql = std::fs::read_to_string(schema).map_err(|source| crate::Error::ReadFile {
        path: schema.to_path_buf(),
        source,
    })?;
    connection.execute_batch(&sql)?;
    check_sources(&connection, source_roots, label_root)
}

pub fn check_sources(
    connection: &rusqlite::Connection,
    source_roots: &[PathBuf],
    label_root: &Path,
) -> Result<StatementPrepareReport> {
    let mut seen_files = std::collections::BTreeSet::new();
    let mut statements = 0;
    let mut failures = Vec::new();
    for root in source_roots {
        for file in crate::discover_sql_files(root)? {
            if !seen_files.insert(file.path.clone()) {
                continue;
            }
            let source =
                std::fs::read_to_string(&file.path).map_err(|source| crate::Error::ReadFile {
                    path: file.path.clone(),
                    source,
                })?;
            let blocks =
                crate::sqlite::blocks::parse_sql_blocks_for_checks(&source).map_err(|reason| {
                    crate::Error::InvalidSqlBlock {
                        path: file.path.clone(),
                        reason,
                    }
                })?;
            for block in blocks {
                statements += 1;
                let label = format!(
                    "{}#{}",
                    file.path
                        .strip_prefix(label_root)
                        .unwrap_or(&file.path)
                        .to_string_lossy()
                        .replace('\\', "/"),
                    block.function_name
                );
                let choices = block
                    .column_substitution
                    .as_ref()
                    .map(|columns| columns.choices.iter().map(|c| Some(c.clone())).collect())
                    .unwrap_or_else(|| vec![None]);
                for column in choices {
                    let sql = column
                        .as_ref()
                        .map(|column| block.sql.replace("{{column}}", &format!("\"{column}\"")))
                        .unwrap_or_else(|| block.sql.clone());
                    let outcome = crate::sql_text::validate_sql(&sql)
                        .map_err(|reason| reason.to_string())
                        .and_then(|sql| {
                            connection
                                .prepare(&crate::analyzer::strip_nullability_overrides(&sql))
                                .map(drop)
                                .map_err(|error| error.to_string())
                        });
                    if let Err(error) = outcome {
                        failures.push(StatementPrepareFailure {
                            statement: label.clone(),
                            error,
                        });
                        break;
                    }
                }
            }
        }
    }
    failures.sort_by(|left, right| left.statement.cmp(&right.statement));
    Ok(StatementPrepareReport {
        statements,
        failures,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tree(sql: &str) -> (tempfile::TempDir, PathBuf) {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("src");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("pages.sql"), sql).unwrap();
        // A companion SQL file belongs to the Rust module beside it.
        std::fs::write(root.join("pages.rs"), "").unwrap();
        (directory, root)
    }

    fn connection(schema: &str) -> rusqlite::Connection {
        let connection = rusqlite::Connection::open_in_memory().unwrap();
        connection.execute_batch(schema).unwrap();
        connection
    }

    const OLD_SQL: &str = "-- func: find_page\n-- cardinality: inferred\nselect id, title from pages where id = @id\n\n\
                           -- func: list_users\nselect id from users\n";

    #[test]
    fn an_additive_schema_change_leaves_every_statement_preparable() {
        let (directory, root) = tree(OLD_SQL);
        let connection = connection(
            "CREATE TABLE pages (id INTEGER PRIMARY KEY, title TEXT, body TEXT);
             CREATE TABLE users (id INTEGER PRIMARY KEY);
             CREATE TABLE page_revisions (id INTEGER PRIMARY KEY);",
        );

        let report = check_sources(&connection, &[root], directory.path()).unwrap();

        assert_eq!(report.statements, 2);
        assert!(report.passed(), "{report:?}");
    }

    #[test]
    fn nullability_markers_are_stripped_before_preparing() {
        let (directory, root) = tree(
            "-- func: find_page\nselect id as id!, title as title? from pages where id = @id\n",
        );
        let connection = connection("CREATE TABLE pages (id INTEGER PRIMARY KEY, title TEXT);");

        let report = check_sources(&connection, &[root], directory.path()).unwrap();

        assert!(report.passed(), "{report:?}");
    }

    #[test]
    fn a_dropped_table_or_column_fails_every_statement_that_reads_it() {
        let (directory, root) = tree(OLD_SQL);
        // pages lost `title` and users was dropped: both statements break.
        let connection = connection("CREATE TABLE pages (id INTEGER PRIMARY KEY, name TEXT);");

        let report = check_sources(&connection, &[root], directory.path()).unwrap();

        assert_eq!(report.statements, 2);
        let failing: Vec<_> = report
            .failures
            .iter()
            .map(|f| f.statement.as_str())
            .collect();
        assert_eq!(
            failing,
            ["src/pages.sql#find_page", "src/pages.sql#list_users"]
        );
        assert!(report.failures[0].error.contains("title"), "{report:?}");
        assert!(report.failures[1].error.contains("users"), "{report:?}");
    }
}
