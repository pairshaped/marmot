# Benchmarks

These benchmarks show what Marmot's generated code costs over hand-written
SQLite calls, one request at a time on one connection. They are a port of the
sequential mode of
[gleam_sqlite_benchmarks](https://github.com/pairshaped/gleam_sqlite_benchmarks)
(same schema, seed rows, statements and checksums).

## What runs

Four runners do the same work:

- `rusqlite`: hand-written rusqlite calls with `prepare_cached`.
- `marmot_rust`: the same statements as Marmot `-- func:` blocks in
  `queries/queries.sql`, called through the generated Rust.
- `bun_sqlite`: hand-written `bun:sqlite` calls.
- `marmot_ts`: the same statements through the generated TypeScript, with a
  `bun:sqlite` Database adapted by `values` and `run`.

Each runner prints CSV (`case,items,micros,us_per_item,check`) for three cases:

- `app_request/seed_dummy_data`: creates the schema and seed rows.
- `app_request/admin_item_edit`: 26 queries over 22 distinct statements,
  including a recursive parent lookup.
- `app_request/admin_item_update`: one transaction with six reads and one update.

`check` is a checksum of every value read. All four runners must print the same
checks, and they must equal what the reference runners print.

## Run it

```sh
bin/bench          # 1,000 requests per case
bin/bench 5000     # another row count
GENERATE=1 bin/bench   # regenerate queries/ first
```

`bin/bench` checks that the generated code in `queries/` is current and stops if
it isn't. Then it builds the Rust runners in release mode, runs all four, prints
the CSV and compares the `check` column per case. It exits non-zero on any
mismatch. For 1,000 requests the checks are 100, 2739500 and 555000. Other row
counts compare the runners with each other only.

It needs `cargo` and `bun`. The Rust runners are their own Cargo project in
`rust/` and don't join the main crate's build or tests.

## Reading the numbers

A laptop run only proves the runners agree. Background apps and power
management make the timings unreliable, so don't publish them. Published numbers
come from a dedicated box.

## Differences from the reference

- The seed moved into `seed.sql`, which both reference seeds match. Every runner
  runs it as one raw SQL batch, because Marmot rejects multi-statement blocks.
  The seed case measures the same work in all four.
- `marmot_rust` runs `begin` and `commit` as cached statements, like the
  `rusqlite` runner, and passes `&mut Connection` to the generated update.
  Going through `Connection::transaction` would add rusqlite's per-request
  re-parse of those two statements.
- The `rusqlite` runner uses the `rusqlite` version Marmot uses (0.39, bundled
  SQLite), not the reference's. The Rust-only `query_only` case is left out.
- Cargo unifies features across the bench crate, so the `rusqlite` runner is
  built with the extra features Marmot enables (`column_metadata`, `functions`,
  `fallible_uint`). None of them touch the query path.
- `marmot_ts` adds one closure call and a rest-argument spread per query in its
  `values` and `run` adapter. `bun_sqlite` calls `db.query` directly. That
  overhead is part of what the TypeScript target costs today.
- `queries/queries.ts` is a one-line file on purpose. Marmot only generates
  TypeScript for a `.sql` file that has a `.ts` companion.
- `bin/bench` type-checks the runners and the generated TypeScript with a
  pinned `tsgo` under strict settings before it runs anything, since `bun`
  strips types without checking them. `bun/sql.d.ts` types the `seed.sql`
  import.
