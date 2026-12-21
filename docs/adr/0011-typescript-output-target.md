# 0011. TypeScript output targets structural connections

## Decision

Set `[tools.marmot].target` to `"typescript"` or pass `--target typescript`
to `generate` or `inspect`. The CLI flag takes precedence. Rust remains the
default. Both targets consume the query model in
[ADR 0002](0002-query-model-and-emitters.md).

Each `NAME.sql` paired with `NAME.ts` gets `NAME.generated.ts` beside it.
Marmot skips nested owners with their own `marmot.toml`. The shared output
folder holds `marmot.ts`, `value_sets.ts` and `temporal.ts` when needed.
Keep handwritten TypeScript outside the shared output folder. Marmot owns
every `.ts` file in that folder and its subfolders. It also owns adjacent
`.generated.ts` files under the source root. Both scans skip nested owners
and symlinks. `generate --check` reports stale files without publishing
changes. `generate` removes stale output. Handwritten TypeScript imports
the bindings directly.

## Connections and results

```ts
export type SqlValue = string | number | bigint | boolean | null | Uint8Array;

export interface ReadConnection {
  values(sql: string, ...params: SqlValue[]): unknown[][];
}

export interface MutationConnection extends ReadConnection {
  run(sql: string, ...params: SqlValue[]): number;
}
```

SQLite determines whether a query takes a `ReadConnection` or a
`MutationConnection`. A write with `RETURNING` still requires a
`MutationConnection`. A write without result columns returns the changed-row
count. Parameters use a readonly object and bind in dense slot order as in
[ADR 0004](0004-rust-output-targets-rusqlite.md).

Generated decoders read by column position and throw `MarmotDecodeError` when
a value fails its check. Integers must be JavaScript safe integers. Boolean
columns decode SQLite 0 and 1. Nullable columns use `null`. SELECTs follow
the cardinality rules in [ADR 0002](0002-query-model-and-emitters.md).
Explicit `one` returns the first value and
throws when there is no row. `both` also emits the array function.

## Column declarations

Use `source_root/column_types.toml` to give a column an application type.

```toml
[types.ItemId]
module = "@app/types"
parse = "itemId"
columns = ["items.id"]
```

The type must be assignable to its SQLite binding type. Marmot imports the
type and parser from the module specifier as written. On reads it checks the
storage type before calling the parser, which returns `{ ok: true, value }`
or `{ ok: false, error }`. Parameters take the application type directly.
Declarations name existing columns, and each column can have one type or
value set. Changes to these declarations invalidate generation receipts.

TypeScript value sets use the same SQL validation as
[ADR 0009](0009-declared-column-value-sets.md). A set declared in this owner
generates a string-literal union and a decoder in `value_sets.ts`. A binding
that needs a set as a parameter or result type must declare it in its owner.

Prepared mutation batches, column substitution, scoped IDs and Rust binding
visibility and serialization settings require the Rust target.
