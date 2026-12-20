# 0007. Rust CLI Configuration

## Status

Accepted

## Context

The Rust CLI needs repeatable project defaults without requiring every command to pass long path flags. The Gleam implementation reads `[tools.marmot]` from `gleam.toml` because it runs inside Gleam projects. The Rust package is not tied to Gleam, so its default config file should be Rust-tool neutral.

## Decision

The Rust CLI reads `marmot.toml` by default. A different config file can be selected with `--config`.

The supported table is:

```toml
[tools.marmot]
database = "app.sqlite3"
source_root = "src"
output = "src/generated/sql"
migrations_dir = "db/migrations"
bootstrap_dir = "db/bootstrap"
seeds_dir = "db/seeds"
migration_table = "schema_versions"
schema_output = "db/schema.sql"
```

CLI flags override config values. `DATABASE_URL` may provide the top-level database path when no `--database` flag is present and no named database reference is selected.

`generate` and `inspect` use `--target` when supplied, then `[tools.marmot].target`.
The default is `rust`. Use `typescript` for the bindings in
[ADR 0011](0011-typescript-output-target.md).

Named database references live under `[tools.marmot.databases.NAME]`:

```toml
[tools.marmot.databases.app]
path = "db/app.sqlite"
source_root = "src/app"
output = "src/app/generated/sql"
migrations_dir = "db/migrations/app"
bootstrap_dir = "db/bootstrap/app"
seeds_dir = "db/seeds/app"
migration_table = "app_schema_versions"
schema_output = "db/app_schema.sql"
```

They can also be written as array entries:

```toml
[[tools.marmot.databases]]
name = "app"
path = "db/app.sqlite"
```

When named databases are configured, `--database-name NAME` selects one reference. Without `--database-name`, `generate`, `migrate`, `seed`, and `reset` run every named reference in sorted name order. In this mode, ambient `DATABASE_URL` is ignored so one environment variable cannot accidentally collapse all named references onto a single database path.

`--database PATH` can still select an explicit unnamed target. That mode uses the selected top-level paths for SQL input, output, migrations, and seeds instead of expanding named database references.

Named references can omit paths. Marmot derives defaults from the database name:

```text
database       db/NAME.sqlite
source_root    src/NAME
output         src/NAME/generated/sql   (shared folder: views.sql and temporal)
migrations_dir db/migrations/NAME
seeds_dir      db/seeds/NAME
```

`output` names the shared output folder for `views.sql` and the temporal module; query bindings are written beside their SQL files. If a named reference sets `source_root`, its default shared folder is derived from that source root. For example, `source_root = "src/app"` gives `src/app/generated/sql` when the named reference omits `output`.

`[tools.marmot.temporal]` takes `module`, the absolute path generated bindings import temporal types from, and an optional `output`, the temporal file inside the shared folder. When `output` is omitted the project supplies the module and Marmot emits neither it nor its fixed declaration.

If a global `migrations_dir`, `bootstrap_dir`, or `seeds_dir` is configured,
named references without their own value append the database name to that path.
If a path already ends with the database name, it is used as-is. A named
reference inherits the global `migration_table`. Schema output is not inherited
by named references because multiple databases must not write the same dump
file.

Global `output` applies only to unnamed generation. Named references use their own `output` value or the default derived from their source root.

`[tools.marmot].database` cannot be combined with named database references. Use a single top-level database config or named references, not both.

The shared output folder must be under `source_root` after lexical path normalization. This keeps generated Rust in the source tree that owns the SQL files and prevents accidental writes to unrelated directories.

`generate` checks generated output paths across all selected database targets before writing files. If two targets would write the same binding file, temporal module or shared `mod.rs`, generation fails instead of allowing a later target to overwrite an earlier one.

Missing `marmot.toml` is allowed. In that case Marmot uses built-in defaults for source, output, migrations, and seeds, while still requiring a database from `--database` or `DATABASE_URL`.

## Consequences

Rust projects can run `generate`, `migrate`, `seed`, and `reset` with fewer flags.

The Rust CLI does not read `gleam.toml` by default. Projects that want to share config with Gleam Marmot can pass `--config gleam.toml` as long as the `[tools.marmot]` keys match the Rust CLI's supported subset.
