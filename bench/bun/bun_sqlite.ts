// Hand-written bun:sqlite calls, ported from the reference runner. This is the
// baseline `marmot_ts` is compared against.

import { Database, type SQLQueryBindings } from "bun:sqlite";
import {
  measure,
  openConnection,
  printHeader,
  removeSqliteFiles,
  rowCountFromArgs,
  seedAppRequestData,
} from "./common.ts";

const DB_PATH = "bun_sqlite_benchmark.sqlite3";

// `db.query` caches compiled statements by SQL text, but evicts the oldest
// once it holds 20. The edit request cycles through 22, which evicts every
// statement before its next use.
Database.MAX_QUERY_CACHE_SIZE = 256;

function main() {
  const rows = rowCountFromArgs();
  removeSqliteFiles(DB_PATH);

  printHeader();

  measure("bun_sqlite/app_request/seed_dummy_data", 1, () => seedAppRequestData(DB_PATH));
  measure("bun_sqlite/app_request/admin_item_edit", rows, () => adminItemEditRequests(rows));
  measure("bun_sqlite/app_request/admin_item_update", rows, () => adminItemUpdateRequests(rows));
}

function oneFn(db: Database) {
  return (sql: string, ...params: SQLQueryBindings[]): number =>
    db.query(sql).values(...params)[0]![0] as number;
}

function adminItemEditRequests(rows: number): number {
  const db = openConnection(DB_PATH);
  try {
    const one = oneFn(db);
    let check = 0;
    for (let i = 1; i <= rows; i++) {
      const eventId = ((i - 1) % 100) + 1;
      check += adminItemEditRequest(one, eventId);
    }
    return check;
  } finally {
    db.close();
  }
}

function adminItemEditRequest(one: ReturnType<typeof oneFn>, eventId: number): number {
  let check = 0;
  check += one("select id from app_users where id = ?", 1);
  check += one("select id from app_clubs where subdomain = ?", "demo");
  check += one("select id from app_events where club_id = ? and id = ?", 418, eventId);
  check += one("select count(*) from app_sponsors where club_id = ?", 418);
  check += one("select count(*) from app_tags where club_id = ?", 418);
  check += one("select count(*) from app_taxes where province = ?", "ON");
  check += one(
    `with recursive parents(id, parent_id) as (
        select id, parent_id from app_clubs where id = ?
        union all
        select c.id, c.parent_id from app_clubs c inner join parents p on p.parent_id = c.id
    ) select coalesce(sum(id), 0) from parents`,
    418,
  );
  check += one(
    "select count(*) from app_fees where club_id in (?, ?, ?) and active = ?",
    418,
    411,
    403,
    1,
  );
  check += one(
    "select count(*) from app_products where club_id = ? and active = ? and product_type in (?, ?)",
    418,
    1,
    "addon",
    "both",
  );
  check += one(
    "select count(*) from app_addons where addonable_id = ? and addonable_type = ?",
    eventId,
    "Event",
  );

  for (const [sql, id] of [
    ["select id from app_fees where id = ?", 1],
    ["select id from app_clubs where id = ?", 403],
    ["select id from app_clubs where id = ?", 418],
    ["select id from app_products where id = ?", 1],
    ["select id from app_fees where id = ?", 2],
  ] as const) {
    check += one(sql, id);
  }

  check += one("select count(*) from app_custom_fields where club_id = ?", 418);
  check += one("select count(*) from app_event_custom_fields where event_id = ?", eventId);
  check += one("select count(*) from app_custom_fields where club_id = ?", 418);
  check += one("select count(*) from app_discounts where club_id = ? and active = ?", 418, 1);
  check += one(
    "select count(*) from app_discount_items where item_id = ? and item_type = ?",
    eventId,
    "Event",
  );
  check += one("select count(*) from app_discounts where club_id = ? and active = ?", 418, 1);
  check += one("select id from app_branding_palettes where id = ?", 1);
  check += one(
    "select count(*) from app_admin_alerts where (country = ? or country is null) and (club_type = ? or club_type is null)",
    "Canada",
    "club",
  );
  check += one(
    "select count(*) from app_config_problems where club_id = ? and ignored = ?",
    418,
    0,
  );
  check += one("select count(*) from app_events where club_id = ?", 418);
  check += one("select counter from app_events where id = ?", eventId);
  return check;
}

function updateTransaction(db: Database) {
  const one = oneFn(db);
  return db.transaction((sequence: number, eventId: number) => {
    let check = 0;
    check += one("select id from app_users where id = ?", 1);
    check += one("select id from app_clubs where subdomain = ?", "demo");
    check += one("select id from app_events where club_id = ? and id = ?", 418, eventId);
    check += one(
      "select count(*) from app_addons where addonable_id = ? and addonable_type = ?",
      eventId,
      "Event",
    );
    check += one(
      "select count(*) from app_discount_items where item_id = ? and item_type = ?",
      eventId,
      "Event",
    );
    check += one("select count(*) from app_tags where club_id = ?", 418);
    db.query("update app_events set counter = counter + 1, name = ? where id = ?").run(
      `Updated Event ${sequence}`,
      eventId,
    );
    return check + eventId;
  });
}

function adminItemUpdateRequests(rows: number): number {
  const db = openConnection(DB_PATH);
  try {
    const request = updateTransaction(db);
    let check = 0;
    for (let i = 1; i <= rows; i++) {
      const eventId = ((i - 1) % 100) + 1;
      check += request(i, eventId);
    }
    return check;
  } finally {
    db.close();
  }
}

main();
