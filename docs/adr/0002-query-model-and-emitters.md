# 0002. Separate Query Analysis From Language Emitters

## Status

Accepted

## Context

Marmot's useful core is not the text it emits. The useful core is the query model built from SQLite schema metadata, query preparation, result columns, parameter discovery, nullability, and Marmot directives.

Marmot preserves that split:

```text
SQL files + SQLite schema
        |
        v
Query model
        |
        +-- Rust emitter (rusqlite, ADR 0004)
        +-- TypeScript emitter (structural connection, ADR 0011)
```

Further emitters, such as Gleam, consume the same model.

SQLx's SQLite implementation is useful reference material for the analyzer. Its SQLite driver already handles statement description, declared type mapping, nullable column metadata, and `EXPLAIN`-based fallback inference. SQLx is licensed `MIT OR Apache-2.0`, so code can be studied and adapted when that is the clearest path.

## Decision

The analyzer owns source discovery, SQL loading, SQLite introspection, source parameter discovery, SQLite bind slot mapping, result column discovery, nullability inference, and type inference.

Emitters consume a language-neutral query model. They should not inspect SQLite directly.

The analyzer should use direct SQLite introspection as its foundation. When SQLite does not expose enough metadata, the analyzer should use parsed SQL structure to recover query facts. The parser should model statement skeletons for `SELECT`, `INSERT`, `UPDATE`, and `DELETE`: table bindings, aliases, CTE definitions, source and target tables, clause boundaries, and returning clauses. Expression internals can stay in targeted inference code until a deeper expression model earns its shape.

Analyzer inference also owns CTE-derived schema, nullability overrides, and expression-derived parameter and result types.

SQLite has no native temporal storage class. The analyzer maps declared temporal types (`DATE`, `TIME`, `DATETIME`, and `TIMESTAMP`) to text values by default, matching SQLite's documented ISO-8601 text convention and SQLx's SQLite encoding behavior.

Projects that want stronger date/datetime boundaries can opt into temporal suffix enforcement. In strict temporal mode, configured datetime suffixes such as `_at` must be declared as `TEXT` and generate checked database datetime types. Configured date suffixes such as `_on` must be declared as `TEXT` and generate checked database date types. The currently supported storage modes are `text_second_utc` for datetimes and `text_ymd` for dates. Other storage names are rejected rather than silently treated as aliases.

SQLx may be used as a reference implementation, test oracle, or optional verification backend, but Marmot should not depend on SQLx for its core runtime output.

The query model should describe database-facing facts:

- query name
- source path
- module name
- SQL text
- parameters
- SQLite bind slots
- result columns
- column types
- nullability

Language-specific concepts belong in emitters.

## Consequences

Each target is an emitter over the same model, so adding one does not bake its language's assumptions into the analyzer. Names that one language reserves, such as Rust keywords, are handled by that language's emitter.

Gleam output can reuse the same query facts later.

The analyzer will be the hardest part of the project. Porting Marmot's inference behavior matters more than making the first emitter clever.

SQLx's SQLite code should be consulted for hard inference cases, especially:

- mapping SQLite declared types to Rust types
- deciding when a result column is nullable
- using `EXPLAIN` output when declared column metadata is missing
- representing query metadata for offline checks

Emitter tests should mostly cover known query models, plus generated-code runtime tests for the Rust target. Those runtime tests should generate a small crate, compile it, and run the generated functions against SQLite so parameter binding, row decoding, scalar helpers, returning rows, and execute counts are verified through the emitted public API.

Analyzer tests should use real SQLite schemas and real SQL files.
