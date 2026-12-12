use std::path::{Path, PathBuf};
use walkdir::WalkDir;

use crate::config::Target;
use crate::error::{Error, Result};
use crate::model::SqlFile;

pub fn discover_sql_files(source_root: &Path) -> Result<Vec<SqlFile>> {
    discover_sql_files_for(source_root, Target::Rust)
}

/// The extension of the module that owns a `NAME.sql` file: `rs` for Rust and
/// `ts` for TypeScript.
pub fn companion_extension(target: Target) -> &'static str {
    match target {
        Target::Rust => "rs",
        Target::TypeScript => "ts",
    }
}

/// Companion SQL files for a target: `NAME.sql` belongs to a module `NAME.rs`
/// for Rust and `NAME.ts` for TypeScript.
pub fn discover_sql_files_for(source_root: &Path, target: Target) -> Result<Vec<SqlFile>> {
    let mut files = Vec::new();

    for entry in WalkDir::new(source_root)
        .sort_by_file_name()
        .into_iter()
        .filter_entry(|entry| {
            entry.depth() == 0
                || !entry.file_type().is_dir()
                || !entry.path().join("marmot.toml").is_file()
        })
    {
        let entry = entry.map_err(|source| Error::WalkDir {
            path: source_root.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        if path
            .components()
            .any(|component| component.as_os_str() == "generated")
        {
            continue;
        }
        if !path.is_file() || path.extension().and_then(|ext| ext.to_str()) != Some("sql") {
            continue;
        }
        let stem = path
            .file_stem()
            .and_then(|name| name.to_str())
            .unwrap_or("query");
        if path.parent().and_then(|parent| parent.file_name()) == Some("sql".as_ref()) {
            return Err(Error::SqlDirectoryQueryFile {
                path: path.to_path_buf(),
            });
        }
        let Some(module_name) = companion_module_name(source_root, path, stem, target)? else {
            continue;
        };

        files.push(SqlFile {
            path: path.to_path_buf(),
            module_name,
        });
    }

    Ok(files)
}

fn companion_module_name(
    source_root: &Path,
    path: &Path,
    stem: &str,
    target: Target,
) -> Result<Option<String>> {
    if stem == "mod" {
        return Err(Error::ModSqlFile {
            path: path.to_path_buf(),
        });
    }

    let Some(parent) = path.parent() else {
        return Ok(None);
    };
    let companion = parent.join(format!("{stem}.{}", companion_extension(target)));
    if companion.exists() {
        let Some(module_name) = generated_module_name(source_root, path) else {
            return Ok(None);
        };
        return Ok(Some(module_name));
    }

    Ok(None)
}

fn generated_module_name(source_root: &Path, path: &Path) -> Option<String> {
    let relative = path.strip_prefix(source_root).ok()?;
    let without_extension = relative.with_extension("");
    Some(path_to_module_name(without_extension))
}

fn path_to_module_name(path: PathBuf) -> String {
    path.components()
        .filter_map(|component| component.as_os_str().to_str())
        .collect::<Vec<_>>()
        .join("/")
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn nested_sql_owner_is_discovered_only_from_its_own_root() {
        let root = tempfile::tempdir().unwrap();
        let nested = root.path().join("other_database");
        fs::create_dir(&nested).unwrap();
        fs::write(root.path().join("outer.rs"), "").unwrap();
        fs::write(root.path().join("outer.sql"), "-- func: outer\nselect 1;").unwrap();
        fs::write(nested.join("marmot.toml"), "[tools.marmot]").unwrap();
        fs::write(nested.join("inner.rs"), "").unwrap();
        fs::write(nested.join("inner.sql"), "-- func: inner\nselect 1;").unwrap();
        assert_eq!(
            discover_sql_files(root.path())
                .unwrap()
                .iter()
                .map(|file| &file.module_name)
                .collect::<Vec<_>>(),
            vec!["outer"]
        );
        assert_eq!(
            discover_sql_files(&nested)
                .unwrap()
                .iter()
                .map(|file| &file.module_name)
                .collect::<Vec<_>>(),
            vec!["inner"]
        );
    }

    #[test]
    fn finds_colocated_sql_companion_files() {
        let temp = tempfile::tempdir().unwrap();
        let source_root = temp.path().join("src/items");
        fs::create_dir_all(&source_root).unwrap();
        fs::write(source_root.join("show.rs"), "").unwrap();
        fs::write(source_root.join("show.sql"), "-- func: get_by_id\nselect 1").unwrap();
        fs::write(temp.path().join("src/ignored.sql"), "select 1").unwrap();

        let files = discover_sql_files(&temp.path().join("src")).unwrap();

        assert_eq!(files.len(), 1);
        assert_eq!(files[0].module_name, "items/show");
    }

    #[test]
    fn derives_module_names_from_relative_sql_paths() {
        let temp = tempfile::tempdir().unwrap();
        let items_root = temp.path().join("src/admin/items");
        fs::create_dir_all(&items_root).unwrap();
        for stem in ["index", "form", "sql_backup"] {
            fs::write(items_root.join(format!("{stem}.rs")), "").unwrap();
            fs::write(
                items_root.join(format!("{stem}.sql")),
                "-- func: query\nselect 1",
            )
            .unwrap();
        }

        let names = discover_sql_files(&temp.path().join("src"))
            .unwrap()
            .into_iter()
            .map(|file| file.module_name)
            .collect::<Vec<_>>();

        assert_eq!(
            names,
            [
                "admin/items/form",
                "admin/items/index",
                "admin/items/sql_backup",
            ]
        );
    }

    #[test]
    fn rejects_sql_directory_query_files() {
        let temp = tempfile::tempdir().unwrap();
        let forbidden_sql_dir = temp.path().join("src/items/sql");
        fs::create_dir_all(&forbidden_sql_dir).unwrap();
        fs::write(forbidden_sql_dir.join("get_by_id.sql"), "select 1").unwrap();

        let error = discover_sql_files(&temp.path().join("src")).unwrap_err();

        assert!(matches!(error, Error::SqlDirectoryQueryFile { .. }));
    }

    #[test]
    fn rejects_mod_sql_files() {
        let temp = tempfile::tempdir().unwrap();
        let source_root = temp.path().join("src/items");
        fs::create_dir_all(&source_root).unwrap();
        fs::write(source_root.join("mod.rs"), "").unwrap();
        fs::write(source_root.join("mod.sql"), "-- func: query\nselect 1").unwrap();

        let error = discover_sql_files(&temp.path().join("src")).unwrap_err();

        assert!(matches!(error, Error::ModSqlFile { .. }));
    }

    #[test]
    fn ignores_generated_sql_directories() {
        let temp = tempfile::tempdir().unwrap();
        let items_sql = temp.path().join("src/items");
        let generated_sql = temp.path().join("src/generated");
        fs::create_dir_all(&items_sql).unwrap();
        fs::create_dir_all(&generated_sql).unwrap();
        fs::write(items_sql.join("find_user.rs"), "").unwrap();
        fs::write(items_sql.join("find_user.sql"), "-- func: query\nselect 1").unwrap();
        fs::write(generated_sql.join("stale.sql"), "select 1").unwrap();

        let files = discover_sql_files(&temp.path().join("src")).unwrap();

        assert_eq!(files.len(), 1);
        assert_eq!(files[0].module_name, "items/find_user");
    }

    #[test]
    fn skips_db_views_and_unpaired_files_such_as_schema_sql() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("src");
        fs::create_dir_all(src.join("db_views")).unwrap();
        fs::write(
            src.join("db_views/view_users.sql"),
            "create view v as select 1",
        )
        .unwrap();
        fs::write(src.join("schema.sql"), "create table t (id integer)").unwrap();
        fs::write(src.join("users.rs"), "").unwrap();
        fs::write(src.join("users.sql"), "-- func: q\nselect 1").unwrap();
        fs::write(src.join("users.generated.rs"), "// @generated").unwrap();

        let files = discover_sql_files(&src).unwrap();

        assert_eq!(files.len(), 1);
        assert_eq!(files[0].module_name, "users");
    }
}
