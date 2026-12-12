use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use rusqlite::Connection;

fn project(dir: &Path, config: &str) {
    Connection::open(dir.join("app.db"))
        .unwrap()
        .execute_batch(include_str!("fixtures/typescript/schema.sql"))
        .unwrap();
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::write(dir.join("src/items.ts"), "").unwrap();
    fs::write(dir.join("src/items.rs"), "").unwrap();
    fs::write(
        dir.join("src/items.sql"),
        "-- func: item_names\nSELECT name FROM items;\n",
    )
    .unwrap();
    fs::write(dir.join("marmot.toml"), config).unwrap();
}

fn generate(dir: &Path, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_marmot"))
        .args(["generate", "--database", "app.db", "--source-root", "src"])
        .args(extra)
        .current_dir(dir)
        .env_remove("DATABASE_URL")
        .output()
        .unwrap()
}

#[test]
fn the_target_flag_selects_typescript() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), "");
    let output = generate(dir.path(), &["--target", "typescript"]);
    assert!(output.status.success(), "{output:?}");
    assert!(dir.path().join("src/items.generated.ts").is_file());
    assert!(dir.path().join("src/generated/sql/marmot.ts").is_file());
    assert!(!dir.path().join("src/items.generated.rs").exists());
}

#[test]
fn the_config_key_selects_typescript_and_the_flag_overrides_it() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), "[tools.marmot]\ntarget = \"typescript\"\n");
    let output = generate(dir.path(), &[]);
    assert!(output.status.success(), "{output:?}");
    assert!(dir.path().join("src/items.generated.ts").is_file());

    let other = tempfile::tempdir().unwrap();
    project(other.path(), "[tools.marmot]\ntarget = \"typescript\"\n");
    let output = generate(other.path(), &["--target", "rust"]);
    assert!(output.status.success(), "{output:?}");
    assert!(other.path().join("src/items.generated.rs").is_file());
    assert!(!other.path().join("src/items.generated.ts").exists());
}

#[test]
fn rust_stays_the_default_and_an_unknown_target_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), "");
    assert!(generate(dir.path(), &[]).status.success());
    assert!(dir.path().join("src/items.generated.rs").is_file());

    let bad = tempfile::tempdir().unwrap();
    project(bad.path(), "[tools.marmot]\ntarget = \"gleam\"\n");
    let output = generate(bad.path(), &[]);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("unknown target gleam"),
        "{output:?}"
    );
}

#[test]
fn check_mode_reports_typescript_staleness() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), "[tools.marmot]\ntarget = \"typescript\"\n");
    let check = |dir: &Path| generate(dir, &["--check"]);
    assert!(!check(dir.path()).status.success());
    assert!(generate(dir.path(), &[]).status.success());
    assert!(check(dir.path()).status.success());
    fs::write(dir.path().join("src/items.generated.ts"), "edited").unwrap();
    let output = check(dir.path());
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("generated file is stale"),
        "{output:?}"
    );
}
