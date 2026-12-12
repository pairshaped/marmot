use std::fs;
use std::path::{Path, PathBuf};

use marmot::config::TemporalConfig;
use marmot::emit::output_paths;
use marmot::{Config, Target, analyze_project, emit_project};
use rusqlite::Connection;

const SCHEMA: &str = "
CREATE TABLE events (
    id INTEGER PRIMARY KEY,
    starts_at TEXT NOT NULL,
    closes_on TEXT NOT NULL,
    status TEXT NOT NULL,
    note TEXT,
    type TEXT,
    [match] TEXT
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
    fs::write(source_root.join("events.ts"), "").unwrap();
    for (name, text) in files {
        fs::write(source_root.join(name), text).unwrap();
    }
    Config {
        database,
        output: source_root.join("generated/sql"),
        source_root,
        target: Target::TypeScript,
        check: false,
        temporal: TemporalConfig {
            strict_suffixes: true,
            ..Default::default()
        },
    }
}

fn generate(files: &[(&str, &str)]) -> (tempfile::TempDir, Config, Result<(), String>) {
    let dir = tempfile::tempdir().unwrap();
    let config = project(dir.path(), files);
    let result = analyze_project(&config)
        .map_err(|error| error.to_string())
        .and_then(|project| emit_project(&config, &project).map_err(|error| error.to_string()));
    (dir, config, result)
}

fn read(path: PathBuf) -> String {
    fs::read_to_string(path).unwrap()
}

const DAY_TYPE: &str =
    "[types.Day]\nmodule = \"./day.ts\"\nparse = \"day\"\ncolumns = [\"events.closes_on\"]\n";

#[test]
fn a_column_typed_date_alone_still_emits_the_temporal_module() {
    let (_dir, config, result) = generate(&[
        (
            "events.sql",
            "-- func: closing_days\nSELECT closes_on FROM events;\n",
        ),
        ("column_types.toml", DAY_TYPE),
    ]);
    result.unwrap();
    assert!(config.output.join("temporal.ts").is_file());
    let binding = read(config.source_root.join("events.generated.ts"));
    assert!(binding.contains("decodeDbDate"), "{binding}");
    assert!(binding.contains("./generated/sql/temporal.ts"), "{binding}");
}

#[test]
fn conflicting_temporal_evidence_is_still_rejected_for_column_typed_columns() {
    let toml = "[types.Day]\nmodule = \"./t.ts\"\nparse = \"t\"\n\
                columns = [\"events.closes_on\", \"events.starts_at\"]\n";
    let (_dir, _config, result) = generate(&[
        (
            "events.sql",
            "-- func: between\nSELECT id FROM events WHERE starts_at >= @boundary AND closes_on <= @boundary;\n",
        ),
        ("column_types.toml", toml),
    ]);
    let error = result.unwrap_err();
    assert!(error.contains("conflicting temporal types"), "{error}");
}

const RESERVED: &[&str] = &[
    "break",
    "case",
    "catch",
    "class",
    "const",
    "continue",
    "debugger",
    "default",
    "delete",
    "do",
    "else",
    "enum",
    "export",
    "extends",
    "false",
    "finally",
    "for",
    "function",
    "if",
    "import",
    "in",
    "instanceof",
    "new",
    "null",
    "return",
    "super",
    "switch",
    "this",
    "throw",
    "true",
    "try",
    "typeof",
    "var",
    "void",
    "while",
    "with",
    "implements",
    "interface",
    "let",
    "package",
    "private",
    "protected",
    "public",
    "static",
    "yield",
    "await",
    "arguments",
    "eval",
    "undefined",
    "NaN",
    "Infinity",
];

#[test]
fn reserved_words_as_query_names_are_refused_with_a_named_error() {
    // Words Rust also reserves never reach the emitter: the SQL parser refuses them.
    let reachable = RESERVED
        .iter()
        .filter(|word| marmot::model::sanitize_identifier(word) == **word)
        .collect::<Vec<_>>();
    assert!(reachable.len() > 20, "{reachable:?}");
    for word in reachable {
        let sql = format!("-- func: {word}\nSELECT id FROM events;\n");
        let (_dir, _config, result) = generate(&[("events.sql", &sql)]);
        let error = result.unwrap_err();
        assert!(
            error.contains(&format!("query {word}"))
                && error.contains("events.sql")
                && error.contains(&format!("`{word}`"))
                && error.contains("rename the query"),
            "{word}: {error}"
        );
    }
}

#[test]
fn a_cardinality_one_name_is_checked_in_its_camel_case_form() {
    // `new` is reserved, `new_item` is not; `delete_one` camelCases to `deleteOne`.
    let sql = "-- func: new_item\nSELECT id FROM events;\n\n\
               -- func: delete\n-- cardinality: one\nSELECT id FROM events;\n";
    let (_dir, config, result) = generate(&[("events.sql", sql)]);
    let error = result.unwrap_err();
    assert!(error.contains("query delete"), "{error}");
    let sql = "-- func: new_item\nSELECT id FROM events;\n\n\
               -- func: remove\n-- cardinality: one\nSELECT id FROM events;\n";
    let (_dir, config2, result) = generate(&[("events.sql", sql)]);
    result.unwrap();
    let binding = read(config2.source_root.join("events.generated.ts"));
    assert!(binding.contains("export function newItem("), "{binding}");
    assert!(binding.contains("export function removeOne("), "{binding}");
    drop(config);
}

#[test]
fn rust_keywords_as_field_names_stay_plain_in_typescript() {
    let sql = "-- func: by_type\nSELECT id, type, \"match\" FROM events WHERE type = @type;\n";
    let (_dir, config, result) = generate(&[("events.sql", sql)]);
    result.unwrap();
    let binding = read(config.source_root.join("events.generated.ts"));
    assert!(binding.contains("readonly type: string;"), "{binding}");
    assert!(
        binding.contains("readonly type: string | null;"),
        "{binding}"
    );
    assert!(
        binding.contains("readonly match: string | null;"),
        "{binding}"
    );
    assert!(binding.contains("params.type)"), "{binding}");
    assert!(binding.contains("    match: decodeNullable("), "{binding}");
    assert!(
        !binding.contains("type_") && !binding.contains("match_"),
        "{binding}"
    );
}

#[test]
fn the_rust_target_keeps_its_keyword_suffix_and_its_collision_check() {
    let sql = "-- func: by_type\nSELECT id, type, \"match\" FROM events WHERE type = @type;\n";
    let dir = tempfile::tempdir().unwrap();
    let mut config = project(dir.path(), &[("events.sql", sql)]);
    fs::write(config.source_root.join("events.rs"), "").unwrap();
    config.target = Target::Rust;
    config.temporal = TemporalConfig::default();
    emit_project(&config, &analyze_project(&config).unwrap()).unwrap();
    let binding = read(config.source_root.join("events.generated.rs"));
    assert!(binding.contains("pub type_: &'a str,"), "{binding}");
    assert!(binding.contains("pub match_: Option<String>,"), "{binding}");
    assert!(binding.contains("params![params.type_]"), "{binding}");

    let both = "-- func: both\nSELECT type, type AS type_ FROM events;\n";
    fs::write(config.source_root.join("events.sql"), both).unwrap();
    let error = analyze_project(&config).unwrap_err().to_string();
    assert!(
        error.contains("collide") && error.contains("type_"),
        "{error}"
    );
}

#[test]
fn a_column_type_named_like_a_connection_gets_a_named_error() {
    for name in ["ReadConnection", "MutationConnection"] {
        let toml = format!(
            "[types.{name}]\nmodule = \"m\"\nparse = \"p\"\ncolumns = [\"events.closes_on\"]\n"
        );
        let (_dir, _config, result) = generate(&[
            (
                "events.sql",
                "-- func: days\nSELECT closes_on FROM events;\n\n-- func: touch\nUPDATE events SET note = 'x';\n",
            ),
            ("column_types.toml", &toml),
        ]);
        let error = result.unwrap_err();
        assert!(error.contains("collide") && error.contains(name), "{error}");
    }
}

#[test]
fn carriage_returns_in_sql_are_escaped_in_the_template_literal() {
    // A CRLF file; a lone CR inside a string literal survives parsing.
    let sql = "-- func: pick\r\nSELECT id\r\nFROM events\r\nWHERE note = 'a\rb' AND id = @id;\r\n";
    let (_dir, config, result) = generate(&[("events.sql", sql)]);
    result.unwrap();
    let binding = read(config.source_root.join("events.generated.ts"));
    assert!(!binding.contains('\r'), "a raw CR is in the output");
    assert!(binding.contains("'a\\rb'"), "{binding}");
}

#[test]
fn output_paths_agree_with_what_is_rendered() {
    let sets = "[sets.Status]\nvalues = [\"a\"]\ncolumns = [\"events.status\"]\n";
    let (_dir, config, result) = generate(&[("value_sets.toml", sets)]);
    result.unwrap();
    let project = analyze_project(&config).unwrap();
    let paths = output_paths(&config, &project);
    assert!(paths.contains(&config.output.join("marmot.ts")));
    assert!(paths.contains(&config.output.join("value_sets.ts")));
    assert!(config.output.join("marmot.ts").is_file());

    let (_dir, config, result) = generate(&[("value_sets.toml", "")]);
    result.unwrap();
    let project = analyze_project(&config).unwrap();
    let paths = output_paths(&config, &project);
    assert!(!paths.contains(&config.output.join("value_sets.ts")));
    assert!(!paths.contains(&config.output.join("marmot.ts")));
    assert!(!config.output.join("value_sets.ts").exists());
}

#[test]
fn a_column_type_named_like_its_parse_function_gets_a_named_error() {
    for toml in [
        "[types.Day]\nmodule = \"m\"\nparse = \"Day\"\ncolumns = [\"events.closes_on\"]\n",
        "[types.Day]\nmodule = \"m\"\nparse = \"p\"\ncolumns = [\"events.closes_on\"]\n\
         [types.Other]\nmodule = \"m\"\nparse = \"Day\"\ncolumns = [\"events.starts_at\"]\n",
    ] {
        let (_dir, _config, result) = generate(&[
            (
                "events.sql",
                "-- func: days\nSELECT closes_on FROM events;\n",
            ),
            ("column_types.toml", toml),
        ]);
        let error = result.unwrap_err();
        assert!(
            error.contains("invalid column type")
                && error.contains("Day")
                && error.contains("parse"),
            "{error}"
        );
    }
}

#[test]
fn value_set_names_that_derive_the_same_export_get_a_named_error() {
    let sets = "[sets.ItemStatus]\nvalues = [\"a\"]\ncolumns = [\"events.status\"]\n\
                [sets.itemStatus]\nvalues = [\"b\"]\ncolumns = [\"events.note\"]\n";
    let (_dir, _config, result) = generate(&[
        (
            "events.sql",
            "-- func: pick\nSELECT status, note FROM events;\n",
        ),
        ("value_sets.toml", sets),
    ]);
    let error = result.unwrap_err();
    assert!(
        error.contains("itemStatusValues") && error.contains("ItemStatus"),
        "{error}"
    );
}

#[test]
fn sum_over_a_column_typed_integer_is_a_plain_integer() {
    let toml =
        "[types.EventId]\nmodule = \"./ids.ts\"\nparse = \"eventId\"\ncolumns = [\"events.id\"]\n";
    let (_dir, config, result) = generate(&[
        (
            "events.sql",
            "-- func: id_total\n-- cardinality: one\nSELECT coalesce(sum(id), 0) AS total FROM events;\n",
        ),
        ("column_types.toml", toml),
    ]);
    result.unwrap();
    let binding = read(config.source_root.join("events.generated.ts"));
    assert!(binding.contains("decodeInteger"), "{binding}");
    assert!(!binding.contains("decodeReal"), "{binding}");
}
