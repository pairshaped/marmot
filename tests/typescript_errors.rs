use std::fs;
use std::path::Path;

use marmot::{Config, Target, analyze_project, emit_project};
use rusqlite::Connection;

const SCHEMA: &str = "
CREATE TABLE clubs (id INTEGER PRIMARY KEY, name TEXT NOT NULL) STRICT;
CREATE TABLE items (
    id INTEGER PRIMARY KEY,
    club_id INTEGER NOT NULL,
    status TEXT NOT NULL,
    name TEXT NOT NULL
) STRICT;
";

fn project(root: &Path, files: &[(&str, &str)]) -> Config {
    let database = root.join("app.sqlite3");
    Connection::open(&database)
        .unwrap()
        .execute_batch(SCHEMA)
        .unwrap();
    let source_root = root.join("src");
    fs::create_dir_all(&source_root).unwrap();
    fs::write(source_root.join("items.ts"), "").unwrap();
    for (name, text) in files {
        fs::write(source_root.join(name), text).unwrap();
    }
    Config {
        database,
        output: source_root.join("generated/sql"),
        source_root,
        target: Target::TypeScript,
        check: false,
        temporal: Default::default(),
    }
}

const QUERY: &str = "-- func: find_item\nSELECT id FROM items WHERE club_id = @club_id;\n";

fn failure(files: &[(&str, &str)]) -> String {
    let dir = tempfile::tempdir().unwrap();
    let config = project(dir.path(), files);
    match analyze_project(&config) {
        Err(error) => error.to_string(),
        Ok(project) => emit_project(&config, &project)
            .expect_err("generation should fail")
            .to_string(),
    }
}

fn column_types(body: &str) -> String {
    format!("[types.ClubId]\nmodule = \"@clubskip/base\"\nparse = \"clubId\"\n{body}")
}

#[test]
fn column_types_reject_unknown_columns() {
    let toml = column_types("columns = [\"clubs.nope\"]\n");
    let error = failure(&[("items.sql", QUERY), ("column_types.toml", &toml)]);
    assert!(error.contains("unknown column clubs.nope"), "{error}");
    let toml = column_types("columns = [\"nowhere.id\"]\n");
    let error = failure(&[("items.sql", QUERY), ("column_types.toml", &toml)]);
    assert!(error.contains("unknown column nowhere.id"), "{error}");
}

#[test]
fn column_types_reject_duplicate_bindings() {
    let toml = format!(
        "{}\n[types.Other]\nmodule = \"m\"\nparse = \"other\"\ncolumns = [\"CLUBS.ID\"]\n",
        column_types("columns = [\"clubs.id\"]\n")
    );
    let error = failure(&[("items.sql", QUERY), ("column_types.toml", &toml)]);
    assert!(
        error.contains("duplicate binding for clubs.id") && error.contains("ClubId"),
        "{error}"
    );
    let toml = column_types("columns = [\"clubs.id\", \"clubs.id\"]\n");
    let error = failure(&[("items.sql", QUERY), ("column_types.toml", &toml)]);
    assert!(error.contains("duplicate binding"), "{error}");
}

#[test]
fn a_column_cannot_have_a_value_set_and_a_column_type() {
    let toml = column_types("columns = [\"items.status\"]\n");
    let sets = "[sets.Status]\nvalues = [\"a\", \"b\"]\ncolumns = [\"items.status\"]\n";
    let error = failure(&[
        ("items.sql", QUERY),
        ("column_types.toml", &toml),
        ("value_sets.toml", sets),
    ]);
    assert!(
        error.contains("items.status has value set Status and column type ClubId"),
        "{error}"
    );
}

#[test]
fn malformed_column_type_declarations_fail_with_the_file_named() {
    let cases = [
        ("not toml [", "column_types.toml"),
        (
            "[types.ClubId]\nmodule = \"m\"\ncolumns = [\"clubs.id\"]\n",
            "parse",
        ),
        (
            "[types.ClubId]\nmodule = \"m\"\nparse = \"p\"\ncolumns = [\"clubs.id\"]\nextra = 1\n",
            "extra",
        ),
        (
            "[types.\"Club Id\"]\nmodule = \"m\"\nparse = \"p\"\ncolumns = [\"clubs.id\"]\n",
            "not a valid TypeScript type name",
        ),
        (
            "[types.ClubId]\nmodule = \"m\"\nparse = \"not valid\"\ncolumns = [\"clubs.id\"]\n",
            "not a valid TypeScript function name",
        ),
        (
            "[types.ClubId]\nmodule = \" \"\nparse = \"p\"\ncolumns = [\"clubs.id\"]\n",
            "module must not be empty",
        ),
        (
            "[types.ClubId]\nmodule = \"m\"\nparse = \"p\"\ncolumns = []\n",
            "requires nonempty columns",
        ),
        (
            "[types.ClubId]\nmodule = \"m\"\nparse = \"p\"\ncolumns = [\"clubs\"]\n",
            "expected table.column",
        ),
    ];
    for (toml, expected) in cases {
        let error = failure(&[("items.sql", QUERY), ("column_types.toml", toml)]);
        assert!(error.contains("invalid column type"), "{toml}: {error}");
        assert!(error.contains(expected), "{toml}: {error}");
        assert!(error.contains("column_types.toml"), "{toml}: {error}");
    }
}

#[test]
fn unsupported_directives_name_the_directive_and_the_query() {
    let cases = [
        (
            "-- func: add_item\n-- batch\nINSERT INTO items (club_id, status, name) VALUES (@club_id, 'a', @name);\n",
            "`-- batch`",
            "add_item",
        ),
        (
            "-- func: set_item\n-- columns: name, status\nUPDATE items SET {{column}} = @value WHERE id = @id;\n",
            "`-- columns:`",
            "set_item",
        ),
        (
            "-- func: get_item\n-- produces: id = scope_home::scoped_ids::ScopedOrderId\nSELECT id FROM items WHERE id = @id;\n",
            "`-- produces:`",
            "get_item",
        ),
        (
            "-- func: list_items\n-- consumes: club_id = scope_home::scoped_ids::ScopedOrderId\nSELECT id FROM items WHERE club_id = @club_id;\n",
            "`-- consumes:`",
            "list_items",
        ),
    ];
    for (sql, directive, query) in cases {
        let error = failure(&[("items.sql", sql)]);
        assert!(
            error.contains("TypeScript target does not support")
                && error.contains(directive)
                && error.contains(&format!("query {query}"))
                && error.contains("items.sql"),
            "{error}"
        );
    }
}

#[test]
fn imported_value_sets_are_refused_on_typescript() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(&home).unwrap();
    fs::write(
        home.join("value_sets.toml"),
        "[sets.Status]\nvalues = [\"a\", \"b\"]\ncolumns = [\"items.status\"]\n",
    )
    .unwrap();
    let config = project(
        dir.path(),
        &[
            (
                "items.sql",
                "-- func: by_status\nSELECT id FROM items WHERE status = @status;\n",
            ),
            (
                "value_sets.toml",
                "imports = [\"../home/value_sets.toml\"]\n",
            ),
        ],
    );
    let project = analyze_project(&config).unwrap();
    let error = emit_project(&config, &project).unwrap_err().to_string();
    assert!(
        error.contains("value set Status") && error.contains("imported"),
        "{error}"
    );
}

#[test]
fn generated_name_collisions_are_refused() {
    let sql =
        "-- func: find_item\nSELECT id FROM items;\n\n-- func: find__item\nSELECT id FROM items;\n";
    let error = failure(&[("items.sql", sql)]);
    assert!(error.contains("collide"), "{error}");
}

#[test]
fn rust_only_settings_are_refused() {
    use std::collections::{BTreeMap, BTreeSet};

    let names: BTreeSet<String> = ["items".to_string()].into();
    let lists: BTreeMap<String, BTreeSet<String>> = [("items".to_string(), names.clone())].into();
    let cases: [(
        &str,
        &BTreeSet<String>,
        Option<&BTreeMap<_, _>>,
        &BTreeMap<_, _>,
    ); 3] = [
        ("serialize_modules", &names, None, &BTreeMap::new()),
        (
            "public_bindings",
            &BTreeSet::new(),
            Some(&lists),
            &BTreeMap::new(),
        ),
        ("no_debug_bindings", &BTreeSet::new(), None, &lists),
    ];
    for (setting, serialize, public, no_debug) in cases {
        let dir = tempfile::tempdir().unwrap();
        let config = project(dir.path(), &[("items.sql", QUERY)]);
        let project = analyze_project(&config).unwrap();
        let error = marmot::emit::emit_project_with_binding_visibility(
            &config,
            &project,
            serialize,
            &[],
            public,
            no_debug,
            false,
        )
        .unwrap_err()
        .to_string();
        assert!(
            error.contains(setting) && error.contains("Rust"),
            "{setting}: {error}"
        );
    }
}
