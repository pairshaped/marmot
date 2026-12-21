import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { Database } from "bun:sqlite";
import { noticeId } from "./brands.ts";
import { MarmotDecodeError } from "./generated/marmot.ts";
import { findNotice, findPrevious, firstNotice, listNotices } from "./notices.generated.ts";

function readConnection(db) {
  return { values: (sql, ...params) => db.query(sql).values(...params) };
}

const db = new Database(":memory:");
db.exec(readFileSync(new URL("./schema.sql", import.meta.url), "utf8"));
const conn = readConnection(db);
const missing = { id: noticeId(99).value };
const draft = { id: noticeId(1).value };
const published = { id: noticeId(2).value };
assert.equal(firstNotice(conn), undefined);
assert.equal(findNotice(conn, missing), undefined);
assert.equal(findPrevious(conn, missing), undefined);
db.exec("INSERT INTO notices VALUES (1, 'draft', NULL), (2, 'published', 'draft');");
assert.deepEqual(firstNotice(conn), { id: 1, status: "draft" });
assert.deepEqual(findNotice(conn, published), { id: 2, status: "published" });
assert.equal(findPrevious(conn, draft), null);
assert.equal(findPrevious(conn, published), "draft");
assert.equal(listNotices(conn).length, 2);
db.exec("INSERT INTO notices VALUES (0, 'draft', NULL), (3, 'unknown', 'unknown');");
assert.throws(
  () => firstNotice(conn),
  (error) => error instanceof MarmotDecodeError && error.column === "id",
);
assert.throws(
  () => findNotice(conn, { id: noticeId(3).value }),
  (error) => error instanceof MarmotDecodeError && error.column === "status",
);
assert.throws(() => findPrevious(conn, { id: noticeId(3).value }), MarmotDecodeError);
db.close();

const stale = new Database(":memory:");
stale.exec("CREATE TABLE notices (id INTEGER, status TEXT NOT NULL, previous TEXT);");
stale.exec("INSERT INTO notices VALUES (1, 'draft', NULL), (1, 'published', 'draft');");
assert.throws(
  () => findNotice(readConnection(stale), draft),
  /find_notice: expected at most one row/,
);
assert.throws(
  () => findPrevious(readConnection(stale), draft),
  /find_previous: expected at most one row/,
);
stale.close();
console.log(
  "inferred TypeScript bindings passed against SQLite, including an extra row under a stale schema",
);
