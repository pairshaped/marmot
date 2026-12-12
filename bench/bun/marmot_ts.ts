// The same workload through the TypeScript code Marmot generates from
// `bench/queries/queries.sql`.

import { Database } from "bun:sqlite";
import {
  measure,
  openConnection,
  printHeader,
  removeSqliteFiles,
  rowCountFromArgs,
  seedAppRequestData,
} from "./common.ts";
import type {
  MutationConnection,
  ReadConnection,
  SqlValue,
} from "../queries/generated/sql/marmot.ts";
import {
  addonCountOne,
  adminAlertCountOne,
  brandingPaletteIdOne,
  bumpEvent,
  clubAncestorSumOne,
  clubIdBySubdomainOne,
  clubIdOne,
  configProblemCountOne,
  customFieldCountOne,
  discountCountOne,
  discountItemCountOne,
  eventCountOne,
  eventCounterOne,
  eventCustomFieldCountOne,
  eventIdInClubOne,
  feeCountInClubsOne,
  feeIdOne,
  productCountOne,
  productIdOne,
  sponsorCountOne,
  tagCountOne,
  taxCountOne,
  userIdOne,
} from "../queries/queries.generated.ts";

const DB_PATH = "marmot_ts_benchmark.sqlite3";

// `db.query` caches compiled statements by SQL text, but evicts the oldest
// once it holds 20. The edit request cycles through 22, which evicts every
// statement before its next use.
Database.MAX_QUERY_CACHE_SIZE = 256;

function main() {
  const rows = rowCountFromArgs();
  removeSqliteFiles(DB_PATH);

  printHeader();

  measure("marmot_ts/app_request/seed_dummy_data", 1, () => seedAppRequestData(DB_PATH));
  measure("marmot_ts/app_request/admin_item_edit", rows, () => adminItemEditRequests(rows));
  measure("marmot_ts/app_request/admin_item_update", rows, () => adminItemUpdateRequests(rows));
}

// The generated functions take these shapes structurally; a bun:sqlite
// Database is adapted with `values` and `run`.
function mutationConnection(db: Database): MutationConnection & ReadConnection {
  return {
    values: (sql: string, ...params: SqlValue[]) => db.query(sql).values(...params),
    run: (sql: string, ...params: SqlValue[]) => db.query(sql).run(...params).changes,
  };
}

function adminItemEditRequests(rows: number): number {
  const db = openConnection(DB_PATH);
  try {
    const conn = mutationConnection(db);
    let check = 0;
    for (let i = 1; i <= rows; i++) {
      const eventId = ((i - 1) % 100) + 1;
      check += adminItemEditRequest(conn, eventId);
    }
    return check;
  } finally {
    db.close();
  }
}

function adminItemEditRequest(conn: ReadConnection, eventId: number): number {
  let check = 0;
  check += userIdOne(conn, { id: 1 });
  check += clubIdBySubdomainOne(conn, { subdomain: "demo" });
  check += eventIdInClubOne(conn, { club_id: 418, id: eventId });
  check += sponsorCountOne(conn, { club_id: 418 });
  check += tagCountOne(conn, { club_id: 418 });
  check += taxCountOne(conn, { province: "ON" });
  check += clubAncestorSumOne(conn, { id: 418 });
  check += feeCountInClubsOne(conn, { club_a: 418, club_b: 411, club_c: 403, active: 1 });
  check += productCountOne(conn, { club_id: 418, active: 1, type_a: "addon", type_b: "both" });
  check += addonCountOne(conn, { addonable_id: eventId, addonable_type: "Event" });

  check += feeIdOne(conn, { id: 1 });
  check += clubIdOne(conn, { id: 403 });
  check += clubIdOne(conn, { id: 418 });
  check += productIdOne(conn, { id: 1 });
  check += feeIdOne(conn, { id: 2 });

  check += customFieldCountOne(conn, { club_id: 418 });
  check += eventCustomFieldCountOne(conn, { event_id: eventId });
  check += customFieldCountOne(conn, { club_id: 418 });
  check += discountCountOne(conn, { club_id: 418, active: 1 });
  check += discountItemCountOne(conn, { item_id: eventId, item_type: "Event" });
  check += discountCountOne(conn, { club_id: 418, active: 1 });
  check += brandingPaletteIdOne(conn, { id: 1 });
  check += adminAlertCountOne(conn, { country: "Canada", club_type: "club" });
  check += configProblemCountOne(conn, { club_id: 418, ignored: 0 });
  check += eventCountOne(conn, { club_id: 418 });
  check += eventCounterOne(conn, { id: eventId });
  return check;
}

function updateTransaction(db: Database) {
  const conn = mutationConnection(db);
  return db.transaction((sequence: number, eventId: number) => {
    let check = 0;
    check += userIdOne(conn, { id: 1 });
    check += clubIdBySubdomainOne(conn, { subdomain: "demo" });
    check += eventIdInClubOne(conn, { club_id: 418, id: eventId });
    check += addonCountOne(conn, { addonable_id: eventId, addonable_type: "Event" });
    check += discountItemCountOne(conn, { item_id: eventId, item_type: "Event" });
    check += tagCountOne(conn, { club_id: 418 });
    bumpEvent(conn, { name: `Updated Event ${sequence}`, id: eventId });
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
