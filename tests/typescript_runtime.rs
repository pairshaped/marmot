//! Runs generated TypeScript under Bun against a real SQLite file. Needs `bun`
//! on the path; set `MARMOT_SKIP_BUN=1` to skip these tests deliberately.

use std::fs;
use std::process::Command;

use marmot::config::TemporalConfig;
use marmot::{Config, Target, analyze_project, emit_project};
use rusqlite::Connection;

const IDS_TS: &str = r#"export type ClubId = number & { readonly clubIdBrand: true };

export function clubId(
  value: number,
): { readonly ok: true; readonly value: ClubId } | { readonly ok: false; readonly error: string } {
  if (value > 0) {
    return { ok: true, value: value as ClubId };
  }
  return { ok: false, error: "not-an-id" };
}
"#;

const ADAPTER_TS: &str = r#"import { Database } from "bun:sqlite";
import type { MutationConnection, ReadConnection, SqlValue } from "../src/generated/sql/marmot.ts";

// The cache holds 20 statements by default; applications cycling through more raise it.
Database.MAX_QUERY_CACHE_SIZE = 256;

export function readConnection(db: Database): ReadConnection {
  return {
    values: (sql: string, ...params: SqlValue[]) => db.query(sql).values(...params),
  };
}

export function mutationConnection(db: Database): MutationConnection {
  return {
    ...readConnection(db),
    run: (sql: string, ...params: SqlValue[]) => db.query(sql).run(...params).changes,
  };
}
"#;

const SQL: &str = "\
-- func: find_item
SELECT id, club_id, name, note, status, enabled, price, opened_on, created_at
FROM items WHERE id = @id;

-- func: list_item_names
SELECT name FROM items WHERE club_id = @club_id ORDER BY name;

-- func: item_count
-- cardinality: one
SELECT count(*) FROM items;

-- func: latest_name
-- cardinality: both
SELECT name FROM items ORDER BY id DESC LIMIT 1;

-- func: create_item
INSERT INTO items (club_id, name, note, status, enabled, price, opened_on, created_at)
VALUES (@club_id, @name, @note, @status, @enabled, @price, @opened_on, @created_at)
RETURNING id;

-- func: rename_item
UPDATE items SET name = @name WHERE id = @id;

-- func: items_with_status
SELECT id FROM items WHERE status = @status AND club_id = @club_id;

-- func: reused_parameter
SELECT id FROM items WHERE name = ?2 OR note = ?2 OR club_id = ?1 ORDER BY id;
";

const TEST_TS: &str = r#"import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { clubId } from "../src/ids.ts";
import { MarmotDecodeError, MarmotNoRowError } from "../src/generated/sql/marmot.ts";
import { parseDbDate, parseDbDateTime } from "../src/generated/sql/temporal.ts";
import { itemStatusValues } from "../src/generated/sql/value_sets.ts";
import {
  createItem,
  findItem,
  itemCountOne,
  itemsWithStatus,
  latestName,
  latestNameOne,
  listItemNames,
  renameItem,
  reusedParameter,
} from "../src/items.generated.ts";
import { mutationConnection, readConnection } from "./adapter.ts";

const path = process.env["MARMOT_TEST_DB"] ?? "";

function open(): Database {
  return new Database(path);
}

function club(value: number) {
  const parsed = clubId(value);
  if (!parsed.ok) {
    throw new Error("bad club id");
  }
  return parsed.value;
}

function date(value: string) {
  const parsed = parseDbDate(value);
  if (!parsed.ok) {
    throw new Error("bad date");
  }
  return parsed.value;
}

function datetime(value: string) {
  const parsed = parseDbDateTime(value);
  if (!parsed.ok) {
    throw new Error("bad datetime");
  }
  return parsed.value;
}

test("writes, reads and nullability round trip", () => {
  const db = open();
  const write = mutationConnection(db);
  const read = readConnection(db);
  const created = createItem(write, {
    club_id: club(7),
    name: "Stone",
    note: null,
    status: "draft",
    enabled: true,
    price: 2.5,
    opened_on: null,
    created_at: datetime("2024-02-29 10:30:00"),
  });
  expect(created).toEqual([1]);
  createItem(write, {
    club_id: club(7),
    name: "Broom",
    note: "stiff",
    status: "published",
    enabled: false,
    price: null,
    opened_on: date("2024-03-01"),
    created_at: datetime("2024-03-01 00:00:00.123"),
  });

  const [first] = findItem(read, { id: 1 });
  expect(first).toEqual({
    id: 1,
    club_id: 7,
    name: "Stone",
    note: null,
    status: "draft",
    enabled: true,
    price: 2.5,
    opened_on: null,
    created_at: "2024-02-29 10:30:00",
  });
  const [second] = findItem(read, { id: 2 });
  expect(second?.note).toBe("stiff");
  expect(second?.enabled).toBe(false);
  expect(second?.price).toBeNull();
  expect(second?.opened_on).toBe("2024-03-01");
  expect(findItem(read, { id: 99 })).toEqual([]);
  expect(listItemNames(read, { club_id: club(7) })).toEqual(["Broom", "Stone"]);
  expect(itemsWithStatus(read, { status: "published", club_id: club(7) })).toEqual([2]);
  expect(itemsWithStatus(read, { status: "draft", club_id: club(8) })).toEqual([]);
  expect(reusedParameter(read, { param: club(7), param_2: "Stone" })).toEqual([1, 2]);
  db.close();
});

test("execute returns the changed-row count", () => {
  const db = open();
  const write = mutationConnection(db);
  expect(renameItem(write, { name: "Rock", id: 1 })).toBe(1);
  expect(renameItem(write, { name: "Rock", id: 99 })).toBe(0);
  expect(findItem(readConnection(db), { id: 1 })[0]?.name).toBe("Rock");
  db.close();
});

test("scalar cardinality: one throws without a row, both emits both forms", () => {
  const db = open();
  const read = readConnection(db);
  expect(itemCountOne(read)).toBe(2);
  expect(latestName(read)).toEqual(["Broom"]);
  expect(latestNameOne(read)).toBe("Broom");
  const empty = new Database(":memory:");
  empty.run("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)");
  const emptyRead = readConnection(empty);
  expect(latestName(emptyRead)).toEqual([]);
  expect(() => latestNameOne(emptyRead)).toThrow(MarmotNoRowError);
  db.close();
  empty.close();
});

test("stored values that break the schema throw MarmotDecodeError", () => {
  const db = open();
  const read = readConnection(db);
  const poke = (column: string, value: string | number) => {
    db.query(`UPDATE items SET ${column} = ?1 WHERE id = 1`).run(value);
  };
  const decodeFailure = (): MarmotDecodeError => {
    try {
      findItem(read, { id: 1 });
    } catch (error) {
      if (error instanceof MarmotDecodeError) {
        return error;
      }
      throw error;
    }
    throw new Error("expected a decode failure");
  };

  poke("status", "bogus");
  let failure = decodeFailure();
  expect(failure.query).toBe("find_item");
  expect(failure.column).toBe("status");
  expect(failure.value).toBe("bogus");
  expect(failure.message).toContain("find_item.status");
  poke("status", "draft");

  poke("club_id", -4);
  failure = decodeFailure();
  expect(failure.column).toBe("club_id");
  expect(failure.message).toContain("not-an-id");
  poke("club_id", 7);

  poke("created_at", "2024-02-30 00:00:00");
  failure = decodeFailure();
  expect(failure.column).toBe("created_at");
  poke("created_at", "2024-02-29 10:30:00");

  poke("opened_on", "yesterday");
  expect(decodeFailure().column).toBe("opened_on");
  poke("opened_on", "2024-03-01");

  // SQLite keeps 2^60 exactly; a double cannot, so it is not a safe integer.
  db.run("UPDATE items SET id = 1152921504606846976 WHERE id = 1");
  const unsafe = (): void => {
    findItem(read, { id: 2 ** 60 });
  };
  expect(unsafe).toThrow(MarmotDecodeError);
  db.run("UPDATE items SET id = 1 WHERE id = 1152921504606846976");
  db.close();
});

test("the read connection cannot write", () => {
  const db = new Database(path, { readonly: true });
  const read = readConnection(db);
  const asMutation = (): never => {
    // Types forbid this call; at runtime a read-only handle still refuses the write.
    const connection: unknown = read;
    return Reflect.apply(createItem, undefined, [
      connection,
      {
        club_id: 1,
        name: "x",
        note: null,
        status: "draft",
        enabled: true,
        price: null,
        opened_on: null,
        created_at: "2024-01-01 00:00:00",
      },
    ]);
  };
  expect(asMutation).toThrow(/readonly/i);
  expect(() => Reflect.apply(renameItem, undefined, [read, { name: "x", id: 1 }])).toThrow(TypeError);
  expect(listItemNames(read, { club_id: club(7) })).toEqual(["Broom", "Rock"]);
  db.close();
});

test("value set values match the declaration", () => {
  expect(itemStatusValues).toEqual(["draft", "published"]);
});

test("temporal parsers check calendar rules", () => {
  expect(parseDbDate("2024-02-29").ok).toBe(true);
  expect(parseDbDate("2023-02-29").ok).toBe(false);
  expect(parseDbDate("2024-13-01").ok).toBe(false);
  expect(parseDbDateTime("2024-01-01 24:00:00").ok).toBe(false);
  expect(parseDbDateTime("2024-01-01 23:59:59.123456789").ok).toBe(true);
  expect(parseDbDateTime("2024-01-01T00:00:00").ok).toBe(false);
});
"#;

fn bun_available() -> bool {
    Command::new("bun")
        .arg("--version")
        .output()
        .is_ok_and(|output| output.status.success())
}

#[test]
fn generated_bindings_run_under_bun_against_sqlite() {
    if std::env::var("MARMOT_SKIP_BUN").as_deref() == Ok("1") {
        eprintln!("skipping the Bun runtime test: MARMOT_SKIP_BUN=1");
        return;
    }
    assert!(
        bun_available(),
        "the TypeScript runtime test needs `bun` on PATH; install it or set MARMOT_SKIP_BUN=1"
    );

    let dir = tempfile::tempdir().unwrap();
    let analysis = dir.path().join("analysis.sqlite3");
    Connection::open(&analysis)
        .unwrap()
        .execute_batch(include_str!("fixtures/typescript/schema.sql"))
        .unwrap();
    let source_root = dir.path().join("src");
    fs::create_dir_all(&source_root).unwrap();
    fs::write(source_root.join("items.ts"), "").unwrap();
    fs::write(source_root.join("items.sql"), SQL).unwrap();
    fs::write(source_root.join("ids.ts"), IDS_TS).unwrap();
    fs::write(
        source_root.join("column_types.toml"),
        "[types.ClubId]\nmodule = \"./ids.ts\"\nparse = \"clubId\"\ncolumns = [\"items.club_id\"]\n",
    )
    .unwrap();
    fs::write(
        source_root.join("value_sets.toml"),
        include_str!("fixtures/typescript/value_sets.toml"),
    )
    .unwrap();
    let config = Config {
        database: analysis,
        output: source_root.join("generated/sql"),
        source_root: source_root.clone(),
        target: Target::TypeScript,
        check: false,
        temporal: TemporalConfig {
            strict_suffixes: true,
            ..Default::default()
        },
    };
    emit_project(&config, &analyze_project(&config).unwrap()).unwrap();

    let tests = dir.path().join("test");
    fs::create_dir_all(&tests).unwrap();
    fs::write(tests.join("adapter.ts"), ADAPTER_TS).unwrap();
    fs::write(tests.join("items.test.ts"), TEST_TS).unwrap();

    // The database the tests run against starts empty, with the same schema.
    let database = dir.path().join("runtime.sqlite3");
    Connection::open(&database)
        .unwrap()
        .execute_batch(include_str!("fixtures/typescript/schema.sql"))
        .unwrap();

    let output = Command::new("bun")
        .arg("test")
        .arg("--timeout=20000")
        .arg(tests.join("items.test.ts"))
        .current_dir(dir.path())
        .env("MARMOT_TEST_DB", &database)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "bun test failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
