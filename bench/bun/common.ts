// What both Bun runners share: the connection setup, the seed, the timing and
// the request count. The statements live in each runner.

import { Database } from "bun:sqlite";
import { rmSync } from "node:fs";
import seedSql from "../seed.sql" with { type: "text" };

const DEFAULT_ROW_COUNT = 1_000;

export function printHeader() {
  console.log("case,items,micros,us_per_item,check");
}

export function rowCountFromArgs(): number {
  const rows = Number.parseInt(process.argv[2] ?? "", 10);
  return Number.isInteger(rows) && rows > 0 ? rows : DEFAULT_ROW_COUNT;
}

export function measure(name: string, items: number, work: () => number) {
  const start = process.hrtime.bigint();
  const check = work();
  const elapsed = Number((process.hrtime.bigint() - start) / 1000n);
  const usPerItem = Math.trunc(elapsed / items);
  console.log(`${name},${items},${elapsed},${usPerItem},${check}`);
}

export function removeSqliteFiles(path: string) {
  for (const suffix of ["", "-wal", "-shm"]) {
    rmSync(`${path}${suffix}`, { force: true });
  }
}

export function openConnection(path: string): Database {
  const db = new Database(path, { create: true });
  // Set the busy timeout before anything that takes a lock, so connections
  // opened at the same moment wait for each other instead of failing.
  db.run("PRAGMA busy_timeout = 5000");
  db.run("PRAGMA journal_mode = WAL");
  db.run("PRAGMA synchronous = NORMAL");
  db.run("PRAGMA foreign_keys = ON");
  return db;
}

/**
 * Drops, creates and fills the dummy schema. The seed is a batch of many
 * statements, so every runner runs it as raw SQL.
 */
export function seedAppRequestData(path: string): number {
  const db = openConnection(path);
  try {
    db.run(seedSql);
  } finally {
    db.close();
  }
  return 100;
}
