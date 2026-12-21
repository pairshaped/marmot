use std::fs;
use std::process::{Command, Output, Stdio};
use std::sync::Mutex;

// Linux refuses to exec a file that any process still has open for writing,
// and a child forked by another test thread holds a copy of every descriptor
// open in this process until it execs. A test that writes a binary and then
// runs it therefore fails with ETXTBSY whenever another thread forks inside
// that window. Every spawn, and every write to a binary this file executes,
// takes this lock, so no fork can start while such a file is open for writing.
// A spawn returns only after its child has exec'd, so none outlives the lock.
static SPAWN: Mutex<()> = Mutex::new(());

fn output(command: &mut Command) -> Output {
    let child = {
        let _spawning = SPAWN.lock().unwrap();
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    child.wait_with_output().unwrap()
}

struct Fixture {
    root: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        for path in ["src", "views", "db/migrations", "db/bootstrap"] {
            fs::create_dir_all(root.path().join(path)).unwrap();
        }
        fs::write(
            root.path().join("src/items.rs"),
            "#[path = \"items.generated.rs\"]\nmod sql;\n",
        )
        .unwrap();
        fs::write(
            root.path().join("src/items.sql"),
            "-- func: list_items\nselect id, name from items",
        )
        .unwrap();
        fs::write(root.path().join("marmot.toml"), "[tools.marmot]\ndatabase = \"db/app.sqlite\"\nsource_root = \"src\"\nview_source_root = \"views\"\noutput = \"src/generated/sql\"\nmigrations_dir = \"db/migrations\"\nbootstrap_dir = \"db/bootstrap\"\n").unwrap();
        // The CLI's database-file identity is the boundary under test. Start
        // from a fresh in-memory template, never an application database.
        let connection = rusqlite::Connection::open_in_memory().unwrap();
        connection
            .execute_batch(
                "create table items (id integer primary key, name text not null) strict;",
            )
            .unwrap();
        connection
            .execute(
                "vacuum into ?1",
                [root.path().join("db/app.sqlite").to_str().unwrap()],
            )
            .unwrap();
        Self { root }
    }

    fn generate(&self, extra: &[&str]) -> Output {
        output(
            Command::new(env!("CARGO_BIN_EXE_marmot"))
                .arg("generate")
                .args(extra)
                .current_dir(self.root.path())
                .env_remove("DATABASE_URL"),
        )
    }

    fn run(&self, extra: &[&str]) -> String {
        let result = self.generate(extra);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        String::from_utf8(result.stdout).unwrap()
    }

    fn file(&self, path: &str) -> std::path::PathBuf {
        self.root.path().join(path)
    }
}

#[test]
fn unchanged_generation_skips_and_preserves_published_file_times() {
    let fixture = Fixture::new();
    assert!(!fixture.run(&[]).contains("Skipped"));
    let output = fixture.file("src/items.generated.rs");
    let time = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_600_000_000);
    fs::File::open(&output)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(time))
        .unwrap();
    assert!(fixture.run(&[]).contains("Skipped"));
    assert_eq!(fs::metadata(output).unwrap().modified().unwrap(), time);
}

#[test]
fn typescript_generation_tracks_declarations_and_owner_inputs() {
    let fixture = Fixture::new();
    let config = fixture.file("marmot.toml");
    let mut settings = fs::read_to_string(&config).unwrap();
    settings.push_str("target = \"typescript\"\n");
    fs::write(config, settings).unwrap();
    let companion = fixture.file("src/items.ts");
    fs::write(&companion, "").unwrap();
    let binding = fixture.file("src/items.generated.ts");
    let shared = fixture.file("src/generated/sql");
    let rust = fixture.file("src/items.generated.rs");

    fixture.run(&["--target", "rust"]);
    let rust_output = fs::read(&rust).unwrap();
    assert!(!binding.exists());
    fixture.run(&[]);
    assert!(fixture.run(&[]).contains("Skipped"));

    let types = fixture.file("src/column_types.toml");
    fs::write(
        &types,
        "[types.ItemId]\nmodule = \"@test/types\"\nparse = \"itemId\"\ncolumns = [\"items.id\"]\n",
    )
    .unwrap();
    assert!(!fixture.generate(&["--check"]).status.success());
    assert!(!fixture.run(&[]).contains("Skipped"));
    assert!(fs::read_to_string(&binding).unwrap().contains("id: ItemId"));

    let sets = fixture.file("src/value_sets.toml");
    fs::write(
        &sets,
        "[sets.ItemName]\nvalues = [\"toy\"]\ncolumns = [\"items.name\"]\n",
    )
    .unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    assert!(shared.join("value_sets.ts").is_file());
    assert!(fixture.run(&[]).contains("Skipped"));
    fs::remove_file(sets).unwrap();
    fs::remove_file(types).unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    assert!(!shared.join("value_sets.ts").exists());
    assert!(fixture.run(&[]).contains("Skipped"));

    let nested = fixture.file("src/nested");
    fs::create_dir(&nested).unwrap();
    fs::write(nested.join("marmot.toml"), "[tools.marmot]\n").unwrap();
    fs::write(nested.join("items.sql"), "invalid SQL").unwrap();
    fs::write(nested.join("items.ts"), "").unwrap();
    let nested_binding = nested.join("items.generated.ts");
    fs::write(&nested_binding, "child binding").unwrap();
    let nested_output = shared.join("another_owner");
    fs::create_dir(&nested_output).unwrap();
    fs::write(nested_output.join("marmot.toml"), "[tools.marmot]\n").unwrap();
    let other_output = nested_output.join("child.generated.ts");
    fs::write(&other_output, "child output").unwrap();
    let manual = fixture.file("src/notes.ts");
    fs::write(&manual, "handwritten module").unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&manual, shared.join("linked-file.ts")).unwrap();
        std::os::unix::fs::symlink(&nested, shared.join("linked-directory")).unwrap();
    }
    assert!(fixture.run(&[]).contains("Skipped"));
    fixture.run(&["--check"]);

    let obsolete = shared.join("notes.ts");
    let obsolete_subfolder = shared.join("obsolete");
    fs::create_dir(&obsolete_subfolder).unwrap();
    fs::write(&obsolete, "stale output").unwrap();
    let obsolete_binding = obsolete_subfolder.join("legacy.ts");
    fs::write(&obsolete_binding, "stale nested output").unwrap();
    let stale = fixture.generate(&["--check"]);
    assert!(!stale.status.success());
    let diagnostics = String::from_utf8_lossy(&stale.stderr);
    assert!(diagnostics.contains("notes.ts"), "{diagnostics}");
    assert!(diagnostics.contains("legacy.ts"), "{diagnostics}");
    assert!(obsolete.is_file() && obsolete_binding.is_file());
    assert!(!fixture.run(&[]).contains("Skipped"));
    assert!(!obsolete.exists() && !obsolete_subfolder.exists());
    fixture.run(&["--check"]);

    fs::remove_file(companion).unwrap();
    let stale = fixture.generate(&["--check"]);
    assert!(!stale.status.success());
    assert!(String::from_utf8_lossy(&stale.stderr).contains("items.generated.ts"));
    assert!(binding.exists());
    fixture.run(&[]);
    assert!(!binding.exists());
    assert!(!shared.join("marmot.ts").exists());
    assert_eq!(fs::read_to_string(nested_binding).unwrap(), "child binding");
    assert_eq!(fs::read_to_string(other_output).unwrap(), "child output");
    assert_eq!(fs::read_to_string(manual).unwrap(), "handwritten module");
    assert_eq!(fs::read(rust).unwrap(), rust_output);
    #[cfg(unix)]
    {
        assert!(shared.join("linked-file.ts").is_symlink());
        assert!(shared.join("linked-directory").is_symlink());
    }
}

#[test]
fn losing_a_cardinality_proof_regenerates_a_collection() {
    for lose_unique_index in [true, false] {
        let fixture = Fixture::new();
        let conn = rusqlite::Connection::open(fixture.file("db/app.sqlite")).unwrap();
        let companion = fixture.file("src/items.sql");
        let original = if lose_unique_index {
            conn.execute_batch("CREATE UNIQUE INDEX unique_item_name ON items(name);")
                .unwrap();
            "-- func: find_item\nSELECT id FROM items WHERE name = @name"
        } else {
            "-- func: find_item\nSELECT id FROM items ORDER BY id LIMIT 1"
        };
        fs::write(&companion, original).unwrap();
        fixture.run(&[]);
        assert!(fixture.run(&[]).contains("Skipped"));
        let binding = fixture.file("src/items.generated.rs");
        let prior = fs::read_to_string(&binding).unwrap();
        assert!(prior.contains("Result<Option<i64>>"), "{prior}");

        if lose_unique_index {
            conn.execute_batch("DROP INDEX unique_item_name;").unwrap();
        } else {
            fs::write(&companion, original.trim_end_matches(" LIMIT 1")).unwrap();
        }
        let stale = fixture.generate(&["--check"]);
        assert!(!stale.status.success());
        assert!(String::from_utf8_lossy(&stale.stderr).contains("items.generated.rs"));
        assert_eq!(fs::read_to_string(&binding).unwrap(), prior);

        assert!(!fixture.run(&[]).contains("Skipped"));
        let updated = fs::read_to_string(&binding).unwrap();
        assert!(updated.contains("Result<Vec<i64>>"), "{updated}");
        fixture.run(&["--check"]);
        assert!(fixture.run(&[]).contains("Skipped"));
    }
}

#[test]
fn each_input_class_invalidates_a_warm_receipt() {
    for change in [
        "sql",
        "sql_added",
        "sql_removed",
        "module_added",
        "module_removed",
        "migration",
        "bootstrap",
        "init",
        "config",
        "temporal",
        "schema",
        "reset",
    ] {
        let fixture = Fixture::new();
        if matches!(change, "sql_removed" | "module_removed") {
            fs::write(fixture.file("src/extra.rs"), "").unwrap();
            fs::write(
                fixture.file("src/extra.sql"),
                "-- func: extra\nselect 1 as number",
            )
            .unwrap();
        }
        if change == "module_added" {
            fs::write(
                fixture.file("src/extra.sql"),
                "-- func: extra\nselect 1 as number",
            )
            .unwrap();
        }
        if change == "init" {
            let mut config = fs::read_to_string(fixture.file("marmot.toml")).unwrap();
            config.push_str("init_sql = \"db/init.sql\"\n");
            fs::write(fixture.file("marmot.toml"), config).unwrap();
            fs::write(fixture.file("db/init.sql"), "-- initial\n").unwrap();
        }
        fixture.run(&[]);
        assert!(
            fixture.run(&[]).contains("Skipped"),
            "{change}: establish warm skip"
        );
        match change {
            "sql" => fs::write(
                fixture.file("src/items.sql"),
                "-- func: list_items\nselect id from items",
            )
            .unwrap(),
            "sql_added" => {
                fs::write(fixture.file("src/extra.rs"), "").unwrap();
                fs::write(
                    fixture.file("src/extra.sql"),
                    "-- func: extra\nselect 1 as number",
                )
                .unwrap();
            }
            "sql_removed" => fs::remove_file(fixture.file("src/extra.sql")).unwrap(),
            "module_added" => fs::write(fixture.file("src/extra.rs"), "").unwrap(),
            "module_removed" => fs::remove_file(fixture.file("src/extra.rs")).unwrap(),
            "migration" => fs::write(
                fixture.file("db/migrations/001.sql"),
                "-- migration input\n",
            )
            .unwrap(),
            "bootstrap" => {
                fs::write(fixture.file("db/bootstrap/001.sql"), "-- bootstrap input\n").unwrap()
            }
            "init" => fs::write(fixture.file("db/init.sql"), "-- changed init\n").unwrap(),
            "config" => {
                let mut config = fs::read_to_string(fixture.file("marmot.toml")).unwrap();
                config.push_str("serialize_modules = [\"items\"]\n");
                fs::write(fixture.file("marmot.toml"), config).unwrap();
            }
            "temporal" => {
                let mut config = fs::read_to_string(fixture.file("marmot.toml")).unwrap();
                config.push_str("[tools.marmot.temporal]\nstrict_suffixes = true\nmodule = \"crate::generated::sql::temporal\"\n");
                fs::write(fixture.file("marmot.toml"), config).unwrap();
            }
            "schema" => rusqlite::Connection::open(fixture.file("db/app.sqlite"))
                .unwrap()
                .execute_batch("alter table items add column extra text;")
                .unwrap(),
            "reset" => {
                fs::remove_file(fixture.file("db/app.sqlite")).unwrap();
                let template = rusqlite::Connection::open_in_memory().unwrap();
                template
                    .execute_batch(
                        "create table items (id integer primary key, name text not null) strict;",
                    )
                    .unwrap();
                template
                    .execute(
                        "vacuum into ?1",
                        [fixture.file("db/app.sqlite").to_str().unwrap()],
                    )
                    .unwrap();
            }
            _ => unreachable!(),
        }
        assert!(
            !fixture.run(&[]).contains("Skipped"),
            "{change}: full generation"
        );
        assert!(
            fixture.run(&[]).contains("Skipped"),
            "{change}: new receipt becomes warm"
        );
    }
}

#[test]
fn views_in_distinct_roots_and_effective_cli_overrides_invalidate() {
    let fixture = Fixture::new();
    fs::create_dir_all(fixture.file("views/db_views")).unwrap();
    fixture.run(&[]);
    assert!(fixture.run(&[]).contains("Skipped"));
    let view = fixture.file("views/db_views/view_items.sql");
    fs::write(
        &view,
        "create view view_items (id, name) as select id, name from items;",
    )
    .unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    let database = rusqlite::Connection::open(fixture.file("db/app.sqlite")).unwrap();
    let before: i64 = database
        .pragma_query_value(None, "schema_version", |row| row.get(0))
        .unwrap();
    assert!(fixture.run(&[]).contains("Skipped"));
    let after: i64 = database
        .pragma_query_value(None, "schema_version", |row| row.get(0))
        .unwrap();
    assert_eq!(before, after, "skip does not reconcile installed views");
    fs::write(
        &view,
        "create view view_items (id, name) as select id, name from items where id > 0;",
    )
    .unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    assert!(fixture.run(&[]).contains("Skipped"));
    fs::remove_file(view).unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    // The owner is unchanged; only the effective CLI output directory differs.
    assert!(
        !fixture
            .run(&["--output", "src/generated/alternate"])
            .contains("Skipped")
    );
    assert!(
        fixture
            .run(&["--output", "src/generated/alternate"])
            .contains("Skipped")
    );
}

#[test]
fn warm_receipts_repair_output_damage_and_force_and_check_bypass_them() {
    for damage in ["deleted", "modified", "obsolete"] {
        let fixture = Fixture::new();
        fixture.run(&[]);
        let output = fixture.file("src/items.generated.rs");
        let expected = fs::read(&output).unwrap();
        assert!(fixture.run(&[]).contains("Skipped"));
        match damage {
            "deleted" => fs::remove_file(&output).unwrap(),
            "modified" => fs::write(&output, "stale").unwrap(),
            "obsolete" => fs::write(fixture.file("src/obsolete.generated.rs"), "obsolete").unwrap(),
            _ => unreachable!(),
        }
        assert!(!fixture.run(&[]).contains("Skipped"), "{damage}");
        assert_eq!(fs::read(&output).unwrap(), expected);
        assert!(!fixture.file("src/obsolete.generated.rs").exists());
        assert!(fixture.run(&[]).contains("Skipped"));
        assert!(!fixture.run(&["--force"]).contains("Skipped"));
        fs::write(&output, "stale").unwrap();
        let check = fixture.generate(&["--check"]);
        assert!(!check.status.success());
        assert!(String::from_utf8_lossy(&check.stderr).contains("generated file is stale"));
        assert_eq!(fs::read_to_string(output).unwrap(), "stale");
    }
}

#[test]
fn cache_loss_corruption_and_failed_runs_never_authorize_a_skip() {
    let fixture = Fixture::new();
    fs::write(
        fixture.file("src/items.sql"),
        "-- func: invalid\nselect * from missing",
    )
    .unwrap();
    assert!(!fixture.generate(&[]).status.success());
    assert!(!fixture.file(".local/marmot").exists());
    fs::write(
        fixture.file("src/items.sql"),
        "-- func: list_items\nselect id, name from items",
    )
    .unwrap();
    fixture.run(&[]);
    let cache = fs::read_dir(fixture.file(".local/marmot"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let before = fs::read(&cache).unwrap();
    fs::write(
        fixture.file("src/items.sql"),
        "-- func: invalid\nselect * from missing",
    )
    .unwrap();
    assert!(!fixture.generate(&[]).status.success());
    assert_eq!(fs::read(&cache).unwrap(), before);
    fs::write(
        fixture.file("src/items.sql"),
        "-- func: list_items\nselect id, name from items",
    )
    .unwrap();
    fs::write(&cache, "broken").unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    assert!(fixture.run(&[]).contains("Skipped"));
    fs::remove_file(cache).unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
}

#[cfg(target_os = "linux")]
#[test]
fn executable_content_change_invalidates_without_a_version_bump() {
    use std::io::Write;
    let fixture = Fixture::new();
    fixture.run(&[]);
    assert!(fixture.run(&[]).contains("Skipped"));
    let binary = fixture.file("marmot-copy");
    {
        let _writing = SPAWN.lock().unwrap();
        fs::copy(env!("CARGO_BIN_EXE_marmot"), &binary).unwrap();
    }
    let run = || {
        let result = output(
            Command::new(&binary)
                .arg("generate")
                .current_dir(fixture.root.path())
                .env_remove("DATABASE_URL"),
        );
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        String::from_utf8(result.stdout).unwrap()
    };
    assert!(
        run().contains("Skipped"),
        "identical executable bytes reuse the receipt"
    );
    {
        let _writing = SPAWN.lock().unwrap();
        fs::OpenOptions::new()
            .append(true)
            .open(&binary)
            .unwrap()
            .write_all(b"cache identity change")
            .unwrap();
    }
    assert!(!run().contains("Skipped"));
    assert!(run().contains("Skipped"));
}

#[test]
fn check_is_authoritative_even_when_normal_generation_would_skip() {
    let fixture = Fixture::new();
    fixture.run(&[]);
    // Module content is not an input to generation, but check must parse its
    // binding declaration. Both the inputs and published output still match.
    fs::write(fixture.file("src/items.rs"), "pub fn handler() {}\n").unwrap();
    assert!(fixture.run(&[]).contains("Skipped"));
    let result = fixture.generate(&["--check"]);
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("no owner declaration"));
}

#[test]
fn source_root_view_output_is_an_input_even_with_a_separate_analysis_root() {
    let fixture = Fixture::new();
    fixture.run(&[]);
    assert!(fixture.run(&[]).contains("Skipped"));
    fs::create_dir_all(fixture.file("src/db_views")).unwrap();
    let view = fixture.file("src/db_views/view_local.sql");
    fs::write(
        &view,
        "create view view_local (id) as select id from items;",
    )
    .unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    assert!(
        fs::read_to_string(fixture.file("src/generated/sql/views.sql"))
            .unwrap()
            .contains("view_local")
    );
    assert!(fixture.run(&[]).contains("Skipped"));
    fs::remove_file(view).unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    assert!(!fixture.file("src/generated/sql/views.sql").exists());
}

#[test]
fn value_set_changes_invalidate_warm_generation() {
    let fixture = Fixture::new();
    fixture.run(&[]);
    assert!(fixture.run(&[]).contains("Skipped"));
    let declaration = fixture.file("src/value_sets.toml");
    fs::write(&declaration, "module = \"crate::value_sets\"\n[sets.ItemName]\nvalues = [\"first\", \"second\"]\ncolumns = [\"items.name\"]\n").unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    let output = fixture.file("src/generated/sql/value_sets.rs");
    assert!(fs::read_to_string(&output).unwrap().contains("Second"));
    assert!(fixture.run(&[]).contains("Skipped"));
    let source = fs::read_to_string(&declaration).unwrap();
    fs::write(&declaration, source.replace("second", "changed")).unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    assert!(fs::read_to_string(&output).unwrap().contains("Changed"));
    fs::remove_file(declaration).unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    assert!(!output.exists());
}

#[test]
fn scoped_registry_and_external_gate_sources_invalidate_generation() {
    let fixture = Fixture::new();
    fixture.run(&[]);
    fs::create_dir_all(fixture.file("outside")).unwrap();
    fs::write(fixture.file("outside/gate.rs"), "").unwrap();
    let gate = fixture.file("outside/gate.sql");
    fs::write(&gate,"-- func: gate\n-- produces: id = scope_fixture::scoped_ids::ScopedItemId\nselect id,name from items where id=@id").unwrap();
    let registry = fixture.file("src/scoped_ids.toml");
    fs::write(&registry,"module = \"scope_fixture::scoped_ids\"\n[ids.ScopedItemId]\ngates = [\"../outside/gate.sql#gate\"]\n").unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    let generated = fixture.file("src/generated/sql/scoped_ids.rs");
    assert!(generated.exists());
    assert!(fixture.run(&[]).contains("Skipped"));
    let sql = fs::read_to_string(&gate).unwrap();
    fs::write(&gate, format!("{sql} and name != 'excluded'")).unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    assert!(fs::read_to_string(&generated).unwrap().contains("excluded"));
    fs::remove_file(registry).unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    assert!(!generated.exists());
}

#[test]
fn imported_scope_home_is_a_generation_input() {
    let fixture = Fixture::new();
    fs::create_dir_all(fixture.file("contracts")).unwrap();
    fs::write(fixture.file("contracts/gate.rs"), "").unwrap();
    let home = fixture.file("contracts/scoped_ids.toml");
    fs::write(
        &home,
        "module = \"scope_fixture::scoped_ids\"\n[ids.ScopedItemId]\ngates = [\"gate.sql#gate\"]\n",
    )
    .unwrap();
    fs::write(fixture.file("contracts/gate.sql"),"-- func: gate\n-- produces: id = scope_fixture::scoped_ids::ScopedItemId\nselect id,name from items where id=@id").unwrap();
    fs::write(
        fixture.file("src/scoped_ids.toml"),
        "imports = [\"../contracts/scoped_ids.toml\"]\n",
    )
    .unwrap();
    fixture.run(&[]);
    assert!(fixture.run(&[]).contains("Skipped"));
    let source = fs::read_to_string(&home).unwrap();
    fs::write(home, format!("{source}\n")).unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
}

#[test]
fn imported_value_set_changes_invalidate_warm_generation() {
    let fixture = Fixture::new();
    fs::create_dir_all(fixture.file("home")).unwrap();
    let home = fixture.file("home/value_sets.toml");
    fs::write(&home, "module = \"home_owner::value_sets\"\n[sets.ItemName]\nvalues = [\"first\", \"second\"]\ncolumns = [\"items.name\"]\n").unwrap();
    fs::write(
        fixture.file("src/value_sets.toml"),
        "imports = [\"../home/value_sets.toml\"]\n",
    )
    .unwrap();
    fixture.run(&[]);
    assert!(fixture.run(&[]).contains("Skipped"));
    let source = fs::read_to_string(&home).unwrap();
    fs::write(&home, source.replace("second", "changed")).unwrap();
    assert!(!fixture.run(&[]).contains("Skipped"));
    assert!(fixture.run(&[]).contains("Skipped"));
    fs::remove_file(home).unwrap();
    let result = fixture.generate(&[]);
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("value_sets.toml"));
}
