use std::fs;
use std::path::Path;

use marmot::config::TemporalConfig;
use marmot::{Config, Target, analyze_project, emit_project};
use rusqlite::Connection;

const MARMOT_TS: &str = include_str!("../src/emit/typescript/marmot.ts");
const TEMPORAL_TS: &str = include_str!("../src/emit/typescript/temporal.ts");

/// The fixture project: a `.ts` companion per SQL file, no Rust files at all.
fn fixture(root: &Path) -> Config {
    let database = root.join("app.sqlite3");
    Connection::open(&database)
        .unwrap()
        .execute_batch(include_str!("fixtures/typescript/schema.sql"))
        .unwrap();
    let source_root = root.join("src");
    fs::create_dir_all(&source_root).unwrap();
    fs::write(source_root.join("items.ts"), "").unwrap();
    for (name, text) in [
        ("items.sql", include_str!("fixtures/typescript/items.sql")),
        (
            "column_types.toml",
            include_str!("fixtures/typescript/column_types.toml"),
        ),
        (
            "value_sets.toml",
            include_str!("fixtures/typescript/value_sets.toml"),
        ),
    ] {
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

#[test]
fn typescript_output_matches_the_golden_files() {
    let dir = tempfile::tempdir().unwrap();
    let config = fixture(dir.path());
    let project = analyze_project(&config).unwrap();
    emit_project(&config, &project).unwrap();

    let read = |path: std::path::PathBuf| fs::read_to_string(path).unwrap();
    assert_eq!(
        read(config.source_root.join("items.generated.ts")),
        include_str!("fixtures/typescript/items.expected.ts")
    );
    assert_eq!(
        read(config.output.join("value_sets.ts")),
        include_str!("fixtures/typescript/value_sets.expected.ts")
    );
    assert_eq!(read(config.output.join("marmot.ts")), MARMOT_TS);
    assert_eq!(read(config.output.join("temporal.ts")), TEMPORAL_TS);
}

#[test]
fn regeneration_changes_nothing_and_check_needs_no_owner_declaration() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = fixture(dir.path());
    let project = analyze_project(&config).unwrap();
    emit_project(&config, &project).unwrap();
    let path = config.source_root.join("items.generated.ts");
    let modified = fs::metadata(&path).unwrap().modified().unwrap();
    emit_project(&config, &project).unwrap();
    assert_eq!(fs::metadata(&path).unwrap().modified().unwrap(), modified);

    config.check = true;
    emit_project(&config, &project).unwrap();

    fs::write(&path, "stale").unwrap();
    let error = emit_project(&config, &project).unwrap_err().to_string();
    assert!(error.contains("generated file is stale"), "{error}");
    assert!(!error.contains("owner declaration"), "{error}");
}

#[test]
fn generation_removes_orphaned_typescript_and_leaves_rust_alone() {
    let dir = tempfile::tempdir().unwrap();
    let config = fixture(dir.path());
    let project = analyze_project(&config).unwrap();
    fs::write(config.source_root.join("gone.generated.ts"), "orphan").unwrap();
    fs::write(config.source_root.join("keep.generated.rs"), "rust").unwrap();
    fs::create_dir_all(&config.output).unwrap();
    fs::write(config.output.join("retired.ts"), "old").unwrap();
    emit_project(&config, &project).unwrap();
    assert!(!config.source_root.join("gone.generated.ts").exists());
    assert!(!config.output.join("retired.ts").exists());
    assert!(config.source_root.join("keep.generated.rs").exists());
}

#[test]
fn column_types_are_ignored_on_the_rust_target() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = fixture(dir.path());
    fs::write(config.source_root.join("items.rs"), "").unwrap();
    fs::write(config.source_root.join("column_types.toml"), "not toml [").unwrap();
    fs::remove_file(config.source_root.join("value_sets.toml")).unwrap();
    fs::write(
        config.source_root.join("items.sql"),
        "-- func: find_item\nSELECT id FROM items WHERE id = @id;\n",
    )
    .unwrap();
    config.target = Target::Rust;
    config.temporal = TemporalConfig::default();
    let project = analyze_project(&config).unwrap();
    emit_project(&config, &project).unwrap();
    assert!(config.source_root.join("items.generated.rs").is_file());
}
