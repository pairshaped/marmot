# 0011. TypeScript Output Targets a Structural Connection

## Status

Accepted

## Context

Some applications that use Marmot are written in strict TypeScript on Bun, with `bun:sqlite`. They want the same typed SQL that the Rust target gives: one hand-written SQL file per owner, generated functions beside it, and types that come from the schema.

The query model from [ADR 0002](0002-query-model-and-emitters.md) already holds everything a second emitter needs. TypeScript differs from Rust in three ways that shape the output. Its types are erased at runtime, so a row read from SQLite is `unknown` until code checks it. Its typing is structural, so generated code can name the connection it needs without importing the application's database package. And strict applications reject type assertions, so generated code has to narrow values with checks rather than casts.

## Decision

`--target typescript` (or `target = "typescript"` in `marmot.toml`) selects the TypeScript emitter. It consumes the same query model as the Rust emitter and never inspects SQLite itself.

### Files

Each companion `NAME.sql` gets `NAME.generated.ts` beside it, with the same `@generated` header and the same staging, publication, stale-file removal and `--check` behaviour as the Rust target. TypeScript needs no owner declaration, so the Rust check for `mod` declarations does not apply.

The shared output folder holds `marmot.ts`, the runtime helpers every binding imports, plus `value_sets.ts` and the temporal module when the project uses them. Imports of Marmot's own generated files use relative paths with the `.ts` extension. Modules that the owner declares, such as a column type's `module`, are used exactly as written.

Generated code must pass a strict TypeScript configuration and a type-aware linter: no `any`, no type assertions, no non-null assertions and no suppression comments. It is emitted already formatted, so formatting it again changes nothing.

### Connections

`marmot.ts` declares the connection shapes the bindings accept:

```ts
export type SqlValue = string | number | bigint | boolean | null | Uint8Array;

export interface ReadConnection {
  values(sql: string, ...params: SqlValue[]): unknown[][];
}

export interface MutationConnection extends ReadConnection {
  run(sql: string, ...params: SqlValue[]): number;
}
```

A query SQLite reports as read-only takes a `ReadConnection`. Anything else takes a `MutationConnection`, so a read-only handle cannot run generated write SQL. `values` returns rows as arrays, read by position, so two result columns with the same name never collide. `run` returns the number of changed rows.

The application's own handles satisfy these interfaces structurally. Generated code imports nothing from the application's database layer, so a package that may not touch the database can still own its SQL and bindings.

### Parameters and SQL

SQL is lowered to dense positional placeholders exactly as [ADR 0004](0004-rust-output-targets-rusqlite.md) describes, and parameters bind in slot order. A query with parameters takes one `params` object whose fields are the parameters, with readonly properties. A query without parameters takes only the connection.

### Rows and decoding

A query with result columns returns rows. Each row type is an object type with readonly fields named by the model's field names. A generated decoder checks every column of every row before building it:

| Model type | TypeScript type | Check |
| --- | --- | --- |
| `I64` | `number` | a safe integer |
| `F64` | `number` | a finite number |
| `Bool` | `boolean` | stored as 0 or 1 |
| `String` | `string` | a string |
| `Bytes` | `Uint8Array` | a byte array |
| `Value` | `SqlValue` | any SQLite value |
| `DbDate`, `DbDateTime` | branded strings from the temporal module | the configured text format |
| `ValueSet` | a string-literal union from `value_sets.ts` | one of the declared values |

A nullable column adds `| null`; SQL `NULL` is `null`, which is what `bun:sqlite` returns. A value that fails its check throws `MarmotDecodeError`, naming the query, the column and the value. A row that does not match the schema means the database and the bindings disagree, which is a defect rather than an expected failure.

A single-column query returns the column's values instead of row objects. Scalar cardinality works as in Rust: the default returns a list, `one` returns one value and throws when there is no row, and `both` emits both functions. A statement without result columns returns the changed-row count.

### Column types

An owner may place `column_types.toml` in its source root to give columns application types that the schema cannot state, such as branded ids and money:

```toml
[types.ClubId]
module = "@clubskip/base"
parse = "clubId"
columns = ["clubs.id", "profiles.club_id"]
```

A `module` is a package specifier, or a path that resolves from every generated file; Marmot does not rewrite it. The decoder first checks the storage type, then calls the named parse function with the checked value. The function returns `{ ok: true, value }` or `{ ok: false, error }`; a failed parse throws `MarmotDecodeError`. Parameters of a column type take the application type. Because a branded type is a subtype of its storage type, the value binds without conversion.

Declarations follow value-set rules: they name exact table columns, unknown columns and duplicate bindings fail generation, and a missing file means no declarations. A column may not have both a value set and a column type. Column types apply only to the TypeScript target.

### Not yet supported

Prepared mutation batches, column substitution (`-- columns:`) and scoped IDs ([ADR 0010](0010-scoped-tenant-ids.md)) fail generation on the TypeScript target, naming the directive and the query. Each needs its own TypeScript design.

## Consequences

One schema and one set of SQL files can feed applications in either language, and the analyzer's inference improves both.

Every row costs a runtime check per column. That cost is the price of `unknown` rows without assertions, and it is small next to the query.

Tests for the target compare generated output with golden files and run generated bindings under Bun against a real SQLite database. Running them needs `bun` on the path.
