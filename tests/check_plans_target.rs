//! `check-plans` finds companion SQL by the configured target's module extension.

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

const POLICY: &str = r#"{"version":1,"fixed_tables":{},"exceptions":[]}"#;

/// A project whose only module for `items.sql` is `module`.
fn project(dir: &Path, config: &str, module: &str) {
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::write(dir.join("marmot.toml"), config).unwrap();
    fs::write(dir.join("src").join(module), "").unwrap();
    fs::write(
        dir.join("src/items.sql"),
        "-- func: names\nselect name from items where id = @id;\n",
    )
    .unwrap();
    fs::write(
        dir.join("schema.sql"),
        "create table items(id integer primary key, name text);",
    )
    .unwrap();
    fs::write(dir.join("policy.json"), POLICY).unwrap();
}

fn check_plans(dir: &Path, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_marmot"))
        .args([
            "check-plans",
            "--policy",
            "policy.json",
            "--schema",
            "schema.sql",
            "--report",
            "report.json",
        ])
        .args(extra)
        .current_dir(dir)
        .env_remove("DATABASE_URL")
        .output()
        .unwrap()
}

fn statements(dir: &Path) -> Vec<String> {
    let report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(dir.join("report.json")).unwrap()).unwrap();
    report["statements"]
        .as_array()
        .unwrap()
        .iter()
        .map(|statement| statement["statement"].as_str().unwrap().to_owned())
        .collect()
}

const TYPESCRIPT: &str =
    "[tools.marmot]\ntarget = \"typescript\"\ndatabase = \"app.db\"\nsource_root = \"src\"\n";
const RUST: &str = "[tools.marmot]\ndatabase = \"app.db\"\nsource_root = \"src\"\n";

#[test]
fn a_typescript_project_with_a_ts_companion_is_seen() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), TYPESCRIPT, "items.ts");
    let output = check_plans(dir.path(), &[]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(statements(dir.path()), ["src/items.sql#names"]);
}

#[test]
fn a_typescript_project_with_only_an_rs_companion_is_not_seen() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), TYPESCRIPT, "items.rs");
    let output = check_plans(dir.path(), &[]);
    assert!(output.status.success(), "{output:?}");
    assert!(statements(dir.path()).is_empty());
}

#[test]
fn a_rust_project_with_only_a_ts_companion_is_not_seen() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), RUST, "items.ts");
    let output = check_plans(dir.path(), &[]);
    assert!(output.status.success(), "{output:?}");
    assert!(statements(dir.path()).is_empty());
}

#[test]
fn a_rust_project_with_an_rs_companion_is_seen() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), RUST, "items.rs");
    let output = check_plans(dir.path(), &[]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(statements(dir.path()), ["src/items.sql#names"]);
}

#[test]
fn each_owner_config_uses_its_own_target() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), RUST, "items.rs");
    let web = dir.path().join("web");
    project(&web, TYPESCRIPT, "items.ts");
    let owner = "[tools.marmot]\ntarget = \"typescript\"\ndatabase = \"app.db\"\nsource_root = \"web/src\"\n";
    fs::write(web.join("marmot.toml"), owner).unwrap();
    let output = check_plans(
        dir.path(),
        &[
            "--owner-config",
            "marmot.toml",
            "--owner-config",
            "web/marmot.toml",
        ],
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        statements(dir.path()),
        ["src/items.sql#names", "web/src/items.sql#names"]
    );
}
