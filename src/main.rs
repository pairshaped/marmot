mod generation_cache;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};

use clap::{Parser, Subcommand};
use marmot::{
    Config, Error as MarmotError, FileConfig, Target, analyze_project_with_sources, builtin_themes,
    config::{ConfigError, DatabaseReference},
    emit::emit_project_with_binding_visibility,
    migrations,
    model::Project,
    reset, schema, seeds,
    validation::{self, IntegrityMode, ValidationConfig, ValidationOutput},
    views,
};

#[derive(Debug, Parser)]
#[command(
    version,
    about = "Generate typed database code from colocated SQL files"
)]
struct Cli {
    #[arg(long, global = true, default_value = "marmot.toml")]
    config: PathBuf,

    /// SQL declarations used to prepare application views and queries.
    #[arg(long, global = true)]
    init_sql: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    Inspect(Args),
    /// List changed raw companion statements from two committed Git trees.
    ChangedStatements {
        #[arg(long)]
        base: String,
        #[arg(long, default_value = ".")]
        repo_root: PathBuf,
        #[arg(long, default_value = ".")]
        platform_root: PathBuf,
        #[arg(long, required = true)]
        owner_config: Vec<PathBuf>,
        #[arg(long, num_args = 0..)]
        before_owner_config: Option<Vec<PathBuf>>,
    },
    /// Inspect raw companion SQL against the database without executing it.
    CheckPlans {
        #[arg(long)]
        schema: Option<PathBuf>,
        #[arg(long)]
        policy: PathBuf,
        #[arg(long)]
        baseline: Option<PathBuf>,
        #[arg(long)]
        baseline_base: Option<PathBuf>,
        #[arg(long, conflicts_with = "capture_initial_baseline")]
        ratchet: bool,
        #[arg(long)]
        capture_initial_baseline: bool,
        #[arg(long)]
        report: Option<PathBuf>,
        /// Additional SQL owner configs, resolved from this command's working directory.
        #[arg(long)]
        owner_config: Vec<PathBuf>,
    },
    /// Prepare every raw companion statement against a schema dump, running none.
    /// Reports every statement that no longer prepares and exits nonzero if any
    /// fails. Use it to prove an older source tree still runs on a newer schema.
    CheckStatements {
        /// Schema SQL dump (`marmot dump-schema` output) of the database to prepare against.
        #[arg(long)]
        schema: PathBuf,
        #[arg(long, required = true)]
        owner_config: Vec<PathBuf>,
        #[arg(long)]
        report: Option<PathBuf>,
    },
    Generate(GenerateArgs),
    Migrate(MigrateArgs),
    /// Replay numbered migrations in memory and check the resulting SQL policy.
    CheckMigrations {
        #[arg(required = true)]
        directories: Vec<PathBuf>,
    },
    Bootstrap(BootstrapArgs),
    Seed(SeedArgs),
    Reset(ResetArgs),
    DumpSchema(DumpSchemaArgs),
    AuditViews(AuditViewsArgs),
    Validate(ValidateArgs),
    SyncBuiltinThemes(SyncBuiltinThemesArgs),
}

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    database: Option<PathBuf>,

    #[arg(long)]
    database_name: Option<String>,

    #[arg(long)]
    source_root: Option<PathBuf>,

    #[arg(long)]
    output: Option<PathBuf>,

    /// Output language. Defaults to the configured target, then Rust.
    #[arg(long, value_enum)]
    target: Option<Target>,

    #[arg(long)]
    check: bool,

    /// Start each generated SQL constant with a `/* marmot:<path>#<function> */`
    /// comment naming its companion file and function.
    #[arg(long)]
    statement_labels: bool,
}

#[derive(Debug, Parser)]
struct GenerateArgs {
    #[command(flatten)]
    args: Args,
    /// Regenerate even when inputs and published outputs match the cache.
    #[arg(long)]
    force: bool,
}

#[derive(Debug, Parser)]
struct MigrateArgs {
    #[arg(long)]
    database: Option<PathBuf>,

    #[arg(long)]
    database_name: Option<String>,

    #[arg(long)]
    migrations_dir: Option<PathBuf>,

    #[arg(long)]
    source_root: Option<PathBuf>,

    #[arg(long)]
    deny_view_warnings: bool,

    #[arg(long)]
    migration_table: Option<String>,

    #[arg(long)]
    schema_output: Option<PathBuf>,
}

#[derive(Debug, Parser)]
struct SeedArgs {
    #[arg(long)]
    database: Option<PathBuf>,

    #[arg(long)]
    database_name: Option<String>,

    #[arg(long)]
    seeds_dir: Option<PathBuf>,
}

#[derive(Debug, Parser)]
struct BootstrapArgs {
    #[arg(long)]
    database: Option<PathBuf>,

    #[arg(long)]
    database_name: Option<String>,

    #[arg(long)]
    bootstrap_dir: Option<PathBuf>,
}

#[derive(Debug, Parser)]
struct SyncBuiltinThemesArgs {
    #[arg(long)]
    database: Option<PathBuf>,

    #[arg(long)]
    database_name: Option<String>,

    #[arg(long)]
    bootstrap_dir: Option<PathBuf>,
}

#[derive(Debug, Parser)]
struct ResetArgs {
    #[arg(long)]
    database: Option<PathBuf>,

    #[arg(long)]
    database_name: Option<String>,

    #[arg(long)]
    migrations_dir: Option<PathBuf>,

    #[arg(long)]
    bootstrap_dir: Option<PathBuf>,

    #[arg(long)]
    seeds_dir: Option<PathBuf>,

    #[arg(long)]
    source_root: Option<PathBuf>,

    #[arg(long)]
    deny_view_warnings: bool,

    #[arg(long)]
    migration_table: Option<String>,

    #[arg(long)]
    schema_output: Option<PathBuf>,
}

#[derive(Debug, Parser)]
struct DumpSchemaArgs {
    #[arg(long)]
    database: Option<PathBuf>,

    #[arg(long)]
    database_name: Option<String>,

    #[arg(long)]
    output: Option<PathBuf>,

    #[arg(long)]
    check: bool,
}

#[derive(Debug, Parser)]
struct AuditViewsArgs {
    #[arg(long)]
    database: Option<PathBuf>,

    #[arg(long)]
    database_name: Option<String>,

    #[arg(long)]
    source_root: Option<PathBuf>,

    #[arg(long)]
    deny_warnings: bool,
}

#[derive(Debug, Parser)]
struct ValidateArgs {
    #[arg(long)]
    database: Option<PathBuf>,

    #[arg(long)]
    database_name: Option<String>,

    #[arg(long)]
    migrations_dir: Option<PathBuf>,

    #[arg(long)]
    source_root: Option<PathBuf>,

    #[arg(long)]
    migration_table: Option<String>,

    #[arg(long, conflicts_with = "schema_only")]
    full: bool,

    /// Check only the views and applied migrations, skipping the whole-database
    /// integrity and foreign key scans.
    #[arg(long)]
    schema_only: bool,

    /// Validate for a release older than the database, such as after a code
    /// rollback: applied migrations the release does not ship are allowed.
    /// Migrations the release ships must still be applied.
    #[arg(long)]
    older_release: bool,

    #[arg(long)]
    json: bool,
}

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    if let Command::ChangedStatements {
        base,
        repo_root,
        platform_root,
        owner_config,
        before_owner_config,
    } = &cli.command
    {
        let inventory = marmot::statement_inventory::run(&marmot::statement_inventory::Request {
            repository: repo_root.clone(),
            platform_root: platform_root.clone(),
            base: base.clone(),
            owner_configs: owner_config.clone(),
            before_owner_configs: before_owner_config.clone(),
        })
        .map_err(|error| error.to_string())?;
        println!("{}", serde_json::to_string_pretty(&inventory)?);
        return Ok(());
    }
    if let Command::CheckMigrations { directories } = &cli.command {
        for directory in directories {
            marmot::migration_check::check_from(directory)?;
            println!("Checked migrations in {}", directory.display());
        }
        return Ok(());
    }
    let mut file_config = FileConfig::read_optional(&cli.config)?;
    if let Some(init_sql) = cli.init_sql {
        for target in file_config.databases.values_mut() {
            target.init_sql = Some(init_sql.clone());
        }
        file_config.init_sql = Some(init_sql);
    }
    match cli.command {
        Command::CheckMigrations { .. } | Command::ChangedStatements { .. } => unreachable!(),
        Command::CheckPlans {
            schema,
            baseline,
            baseline_base,
            ratchet,
            capture_initial_baseline,
            policy,
            report,
            owner_config,
        } => {
            let policy_text = std::fs::read_to_string(&policy)?;
            let mut policy: marmot::query_plan_policy::Policy = serde_json::from_str(&policy_text)?;
            if (ratchet || capture_initial_baseline) && baseline.is_none() {
                return Err("--baseline is required for updates".into());
            }
            if let Some(path) = &baseline {
                if path.exists() {
                    if capture_initial_baseline {
                        return Err("initial baseline already exists; it may only shrink".into());
                    }
                    policy.baseline = serde_json::from_str(&std::fs::read_to_string(path)?)?;
                } else if !capture_initial_baseline {
                    return Err("baseline missing; initial capture is explicit".into());
                }
            }
            let prior =
                baseline_base
                    .map(
                        |path| -> Result<
                            marmot::query_plan_policy::Baseline,
                            Box<dyn std::error::Error>,
                        > {
                            Ok(serde_json::from_str(&std::fs::read_to_string(path)?)?)
                        },
                    )
                    .transpose()?;
            if prior
                .as_ref()
                .is_some_and(|prior| !policy.baseline.is_reduction_of(prior))
            {
                return Err(
                    "baseline grew or an existing plan worsened relative to its Git target".into(),
                );
            }
            let database = file_config
                .database
                .as_ref()
                .ok_or("check-plans requires one configured database")?;
            let mut roots = Vec::new();
            if owner_config.is_empty() {
                roots.push(
                    file_config
                        .source_root
                        .clone()
                        .ok_or("check-plans requires source_root")?,
                );
            } else {
                for path in owner_config {
                    let owner = FileConfig::read_optional(&path)?;
                    if owner.database.as_ref() != Some(database)
                        || owner.init_sql != file_config.init_sql
                    {
                        return Err(format!(
                            "{} must use the check-plans database and scalar declarations",
                            path.display()
                        )
                        .into());
                    }
                    roots.push(
                        owner
                            .source_root
                            .ok_or_else(|| format!("{} has no source_root", path.display()))?,
                    );
                }
            }
            let schema = schema
                .or_else(|| file_config.schema_output.clone())
                .ok_or("check-plans requires --schema or schema_output from reset")?;
            let result = marmot::query_plan_policy::check_schema(
                &schema,
                &roots,
                file_config.init_sql.as_deref(),
                &std::env::current_dir()?,
                &policy,
            )?;
            if capture_initial_baseline {
                if result.statements.iter().any(|statement| {
                    statement
                        .findings
                        .iter()
                        .any(|finding| finding.starts_with("unresolved:"))
                }) {
                    return Err("fix unresolved plan inputs before baseline capture".into());
                }
                let initial = marmot::query_plan_policy::Baseline {
                    version: 1,
                    entries: result
                        .statements
                        .iter()
                        .filter(|statement| !statement.findings.is_empty() && !statement.excepted)
                        .map(|statement| statement.baseline_entry())
                        .collect(),
                };
                if prior
                    .as_ref()
                    .is_some_and(|prior| !initial.is_reduction_of(prior))
                {
                    return Err("baseline capture cannot grow the Git baseline".into());
                }
                marmot::query_plan_policy::write_baseline(baseline.as_ref().unwrap(), &initial)?;
                eprintln!(
                    "Captured {} existing query-plan findings",
                    initial.entries.len()
                );
                return Ok(());
            }
            let reduced = result.next_baseline != policy.baseline;
            if ratchet && result.passed() && reduced {
                if !result.next_baseline.is_reduction_of(&policy.baseline) {
                    return Err("internal error: ratchet attempted to grow".into());
                }
                marmot::query_plan_policy::write_baseline(
                    baseline.as_ref().unwrap(),
                    &result.next_baseline,
                )?;
            }
            let json = serde_json::to_string_pretty(&result)?;
            if let Some(path) = report {
                std::fs::write(path, &json)?;
            } else {
                println!("{json}");
            }
            let failed = result
                .statements
                .iter()
                .filter(|statement| statement.failure.is_some())
                .count();
            for statement in result
                .statements
                .iter()
                .filter(|statement| statement.failure.is_some())
            {
                eprintln!(
                    "{}: {} ({:?})",
                    statement.statement,
                    statement.failure.as_deref().unwrap(),
                    statement.findings
                );
            }
            eprintln!(
                "Query plans: {} statements, {failed} failing, {} unused exceptions",
                result.statements.len(),
                result.unused_exceptions.len()
            );
            if !result.passed() || (reduced && !ratchet) {
                return Err("query-plan policy failed or baseline can shrink; inspect report, run --ratchet for reductions".into());
            }
        }
        Command::CheckStatements {
            schema,
            owner_config,
            report,
        } => {
            let mut roots = Vec::new();
            for path in owner_config {
                let owner = FileConfig::read_optional(&path)?;
                roots.push(
                    owner
                        .source_root
                        .ok_or_else(|| format!("{} has no source_root", path.display()))?,
                );
            }
            let result = marmot::statement_prepare::check_schema(
                &schema,
                &roots,
                file_config.init_sql.as_deref(),
                &std::env::current_dir()?,
            )?;
            let json = serde_json::to_string_pretty(&result)?;
            if let Some(path) = report {
                std::fs::write(path, &json)?;
            } else {
                println!("{json}");
            }
            for failure in &result.failures {
                eprintln!("{}: {}", failure.statement, failure.error);
            }
            eprintln!(
                "Statements: {} checked, {} failing",
                result.statements,
                result.failures.len()
            );
            if !result.passed() {
                return Err("some statements no longer prepare against the schema".into());
            }
        }
        Command::Inspect(args) => {
            for target in configs(args, &file_config)? {
                let project = analyze_project_with_sources(
                    &target.config,
                    target.init_sql.as_deref(),
                    &target.view_source_root,
                )?;
                let audit = views::audit_database_with_init_sql(
                    &target.config.database,
                    &target.view_source_root,
                    target.init_sql.as_deref(),
                )?;
                print_view_warnings(&audit, &target.view_source_root);
                for query in project.queries {
                    println!(
                        "{}::{} params={} columns={} source={}",
                        query.module_name,
                        query.name,
                        query.parameters.len(),
                        query.columns.len(),
                        query.source_path.display()
                    );
                }
            }
        }
        Command::Generate(request) => {
            let args = request.args;
            let check = args.check;
            let identity = if check {
                None
            } else {
                generation_cache::executable_identity().ok()
            };
            let mut caches = Vec::new();
            let mut outputs = Vec::new();
            let mut analyzed = Vec::new();
            let configs = configs(args, &file_config)?;
            for target in &configs {
                validate_output_under_source_root(
                    &target.config.source_root,
                    &target.config.output,
                )?;
            }
            for target in configs {
                let cache = generation_cache::Cache::new(&target);
                let current = identity.as_ref().and_then(|identity| {
                    cache
                        .current(&target, &file_config, &cli.config, identity)
                        .ok()
                });
                let input_fingerprint = current.as_ref().map(|state| state.inputs.clone());
                if !request.force
                    && let Some(state) = current
                    && cache.matches(&state)
                {
                    outputs.push(state.outputs.keys().cloned().collect());
                    println!(
                        "Skipped {} (inputs and outputs unchanged)",
                        target.config.source_root.display()
                    );
                    continue;
                }
                let marmot::analyzer::AnalysisSnapshot {
                    project,
                    schema_fingerprint,
                } = marmot::analyzer::analyze_project_snapshot(
                    &target.config,
                    target.init_sql.as_deref(),
                    &target.view_source_root,
                )?;
                outputs.push(marmot::emit::output_paths(&target.config, &project));
                analyzed.push(AnalyzedTarget {
                    target,
                    project,
                    input_fingerprint,
                    schema_fingerprint,
                });
            }
            ensure_generated_outputs_do_not_collide(&outputs)?;
            for AnalyzedTarget {
                target,
                project,
                input_fingerprint,
                schema_fingerprint,
            } in analyzed
            {
                let config = &target.config;
                let definitions = views::discover(&config.source_root)?;
                emit_project_with_binding_visibility(
                    config,
                    &project,
                    &target.serialize_modules,
                    &definitions,
                    target.public_bindings.as_ref(),
                    &target.no_debug_bindings,
                    target.statement_labels,
                )?;
                let audit = views::audit_database_with_init_sql(
                    &config.database,
                    &target.view_source_root,
                    target.init_sql.as_deref(),
                )?;
                if config.check {
                    audit.deny_warnings(&target.view_source_root)?;
                } else {
                    print_view_warnings(&audit, &target.view_source_root);
                    caches.push((
                        generation_cache::Cache::new(&target),
                        target,
                        input_fingerprint,
                        schema_fingerprint,
                    ));
                }
            }
            // Publish cache records only after every target has succeeded.
            if let Some(identity) = &identity {
                for (cache, target, input_fingerprint, schema_fingerprint) in caches {
                    if let Err(error) = cache.publish_analyzed(
                        &target,
                        &file_config,
                        &cli.config,
                        identity,
                        input_fingerprint.as_deref(),
                        &schema_fingerprint,
                    ) {
                        eprintln!("generation cache unavailable: {error}");
                    }
                }
            }
        }
        Command::Migrate(args) => {
            for target in database_targets(args.database, args.database_name, &file_config)? {
                let source_root =
                    resolved_source_root(&target, args.source_root.as_ref(), &file_config);
                let migrations_dir = args
                    .migrations_dir
                    .clone()
                    .or(target.migrations_dir.clone())
                    .unwrap_or_else(|| PathBuf::from(migrations::MIGRATION_DIR));
                let migration_table = resolved_migration_table(&args.migration_table, &target);
                let applied = migrations::migrate_from_with_tracking_table_and_init_sql(
                    &target.database,
                    migrations_dir,
                    migration_table,
                    target.init_sql.as_deref(),
                )?;
                print_applied("Applied", &applied);
                let audit = views::reconcile_database_with_init_sql(
                    &target.database,
                    &source_root,
                    target.init_sql.as_deref(),
                )?;
                if args.deny_view_warnings {
                    audit.deny_warnings(&source_root)?;
                } else {
                    print_view_warnings(&audit, &source_root);
                }
                dump_schema_if_configured(
                    &target.database,
                    args.schema_output
                        .as_ref()
                        .or(target.schema_output.as_ref()),
                )?;
            }
        }
        Command::Seed(args) => {
            for target in database_targets(args.database, args.database_name, &file_config)? {
                let seeds_dir = args
                    .seeds_dir
                    .clone()
                    .or(target.seeds_dir)
                    .unwrap_or_else(|| PathBuf::from(seeds::SEED_DIR));
                let applied = seeds::seed_from(target.database, seeds_dir)?;
                print_applied("Ran", &applied);
            }
        }
        Command::Bootstrap(args) => {
            for target in database_targets(args.database, args.database_name, &file_config)? {
                let bootstrap_dir = args
                    .bootstrap_dir
                    .clone()
                    .or(target.bootstrap_dir)
                    .ok_or_else(|| {
                        std::io::Error::other(
                            "missing bootstrap directory; pass --bootstrap-dir or configure bootstrap_dir",
                        )
                    })?;
                let applied = seeds::seed_from(target.database, bootstrap_dir)?;
                print_applied("Ran", &applied);
            }
        }
        Command::SyncBuiltinThemes(args) => {
            for target in database_targets(args.database, args.database_name, &file_config)? {
                let bootstrap_dir = args
                    .bootstrap_dir
                    .clone()
                    .or(target.bootstrap_dir)
                    .ok_or_else(|| {
                        std::io::Error::other(
                            "missing bootstrap directory; pass --bootstrap-dir or configure bootstrap_dir",
                        )
                    })?;
                let report =
                    builtin_themes::sync_builtin_themes_from(target.database, bootstrap_dir)?;
                println!(
                    "Built-in themes synced: {} updated, {} inserted",
                    report.updated.len(),
                    report.inserted.len()
                );
                for slug in &report.updated {
                    println!("  updated {slug}");
                }
                for slug in &report.inserted {
                    println!("  inserted {slug}");
                }
            }
        }
        Command::Reset(args) => {
            for target in database_targets(args.database, args.database_name, &file_config)? {
                let source_root =
                    resolved_source_root(&target, args.source_root.as_ref(), &file_config);
                let migrations_dir = args
                    .migrations_dir
                    .clone()
                    .or(target.migrations_dir.clone())
                    .unwrap_or_else(|| PathBuf::from(migrations::MIGRATION_DIR));
                let migration_table = resolved_migration_table(&args.migration_table, &target);
                let bootstrap_dir = args.bootstrap_dir.clone().or(target.bootstrap_dir.clone());
                let seeds_dir = args
                    .seeds_dir
                    .clone()
                    .or(target.seeds_dir.clone())
                    .unwrap_or_else(|| PathBuf::from(seeds::SEED_DIR));
                let (applied_migrations, applied_seeds, audit) =
                    reset::reset_with_views_bootstrap_and_seeds_with_init_sql_from(
                        &target.database,
                        migrations_dir,
                        bootstrap_dir,
                        seeds_dir,
                        &source_root,
                        migration_table,
                        target.init_sql.as_deref(),
                    )?;
                print_applied("Applied", &applied_migrations);
                print_applied("Ran", &applied_seeds);
                if args.deny_view_warnings {
                    audit.deny_warnings(&source_root)?;
                } else {
                    print_view_warnings(&audit, &source_root);
                }
                dump_schema_if_configured(
                    &target.database,
                    args.schema_output
                        .as_ref()
                        .or(target.schema_output.as_ref()),
                )?;
            }
        }
        Command::AuditViews(args) => {
            for target in database_targets(args.database, args.database_name, &file_config)? {
                let source_root =
                    resolved_source_root(&target, args.source_root.as_ref(), &file_config);
                let audit = views::audit_database_with_init_sql(
                    &target.database,
                    &source_root,
                    target.init_sql.as_deref(),
                )?;
                if args.deny_warnings {
                    audit.deny_warnings(&source_root)?;
                } else {
                    print_view_warnings(&audit, &source_root);
                }
            }
        }
        Command::DumpSchema(args) => {
            let targets = database_targets(args.database, args.database_name, &file_config)?;
            if targets.len() != 1 {
                return Err(std::io::Error::other(
                    "dump-schema requires one database; pass --database-name",
                )
                .into());
            }
            let output = args
                .output
                .or_else(|| targets[0].schema_output.clone())
                .unwrap_or_else(|| PathBuf::from("db/schema.sql"));
            let result = schema::dump(&targets[0].database, &output, args.check)?;
            if result == schema::DumpResult::Written {
                println!("Wrote {}", output.display());
            }
        }
        Command::Validate(args) => {
            let targets = database_targets(args.database, args.database_name, &file_config)?;
            let mut reports = Vec::new();
            for target in targets {
                let source_root =
                    resolved_source_root(&target, args.source_root.as_ref(), &file_config);
                let migrations_dir = args
                    .migrations_dir
                    .clone()
                    .or(target.migrations_dir.clone())
                    .unwrap_or_else(|| PathBuf::from(migrations::MIGRATION_DIR));
                let migration_table =
                    resolved_migration_table(&args.migration_table, &target).to_string();
                let config = ValidationConfig {
                    database: target.database,
                    init_sql: target.init_sql,
                    source_root,
                    migrations_dir,
                    migration_table,
                    integrity_mode: if args.full {
                        IntegrityMode::Full
                    } else {
                        IntegrityMode::Quick
                    },
                    older_release: args.older_release,
                };
                reports.push(if args.schema_only {
                    validation::validate_schema(&config)?
                } else {
                    validation::validate(&config)?
                });
            }
            let output = ValidationOutput {
                format_version: 1,
                databases: reports,
            };
            if args.json {
                println!("{}", serde_json::to_string_pretty(&output)?);
            } else {
                print_validation_output(&output);
            }
            if !output.passed() {
                return Err(std::io::Error::other("database validation failed").into());
            }
        }
    }
    Ok(())
}

fn print_validation_output(output: &ValidationOutput) {
    for report in &output.databases {
        println!("Database: {}", report.database);
        for check in &report.checks {
            let status = if check.status == validation::CheckStatus::Passed {
                "passed"
            } else {
                "failed"
            };
            println!("  {}: {status}", check.name);
            for detail in &check.details {
                println!("    {detail}");
            }
        }
        println!("  SQLite: {}", report.runtime.sqlite_version);
        println!(
            "  Planner statistics: {} ({} rows)",
            if report.runtime.planner_statistics.present {
                "present"
            } else {
                "absent"
            },
            report.runtime.planner_statistics.rows
        );
        println!(
            "  Compile options: {}",
            report.runtime.compile_options.join(", ")
        );
    }
}

fn resolved_migration_table<'a>(cli: &'a Option<String>, target: &'a DatabaseTarget) -> &'a str {
    cli.as_deref()
        .or(target.migration_table.as_deref())
        .unwrap_or(migrations::TRACKING_TABLE)
}

fn dump_schema_if_configured(
    database: &Path,
    output: Option<&PathBuf>,
) -> Result<(), schema::SchemaError> {
    let Some(output) = output else {
        return Ok(());
    };
    if schema::dump(database, output, false)? == schema::DumpResult::Written {
        println!("Wrote {}", output.display());
    }
    Ok(())
}

fn print_applied(action: &str, applied: &[String]) {
    for version in applied {
        println!("{action} {version}");
    }
}

fn print_view_warnings(audit: &views::ViewAudit, source_root: &Path) {
    for warning in audit.warnings(source_root) {
        eprintln!("{warning}");
    }
}

fn ensure_generated_outputs_do_not_collide(
    outputs: &[BTreeSet<PathBuf>],
) -> Result<(), MarmotError> {
    let mut by_path: BTreeMap<PathBuf, BTreeSet<usize>> = BTreeMap::new();
    for (target_index, paths) in outputs.iter().enumerate() {
        for path in paths {
            by_path
                .entry(path.clone())
                .or_default()
                .insert(target_index);
        }
    }

    let collisions = by_path
        .into_iter()
        .filter_map(|(path, targets)| (targets.len() > 1).then_some(path))
        .collect::<Vec<_>>();

    if collisions.is_empty() {
        Ok(())
    } else {
        Err(MarmotError::GeneratedOutputCollision { paths: collisions })
    }
}

#[derive(Debug)]
struct AnalyzedTarget {
    target: AnalysisTarget,
    project: Project,
    input_fingerprint: Option<String>,
    schema_fingerprint: String,
}

#[derive(Debug)]
struct AnalysisTarget {
    config: Config,
    init_sql: Option<PathBuf>,
    view_source_root: PathBuf,
    serialize_modules: BTreeSet<String>,
    public_bindings: Option<BTreeMap<String, BTreeSet<String>>>,
    no_debug_bindings: BTreeMap<String, BTreeSet<String>>,
    auxiliary_inputs: Vec<PathBuf>,
    statement_labels: bool,
}

fn configs(args: Args, file_config: &FileConfig) -> Result<Vec<AnalysisTarget>, ConfigError> {
    let targets = database_targets(args.database, args.database_name, file_config)?;
    let cli_source_root = args.source_root;
    let output = args.output;
    let target = args.target.or(file_config.target).unwrap_or(Target::Rust);
    let check = args.check;
    let statement_labels = args.statement_labels;

    Ok(targets
        .into_iter()
        .map(|database_target| {
            let config_source_root =
                resolved_source_root(&database_target, cli_source_root.as_ref(), file_config);
            AnalysisTarget {
                config: Config {
                    database: database_target.database,
                    source_root: config_source_root.clone(),
                    output: output
                        .clone()
                        .or(database_target.output)
                        .unwrap_or_else(|| config_source_root.join("generated/sql")),
                    target,
                    check,
                    temporal: file_config.temporal.clone(),
                },
                view_source_root: file_config
                    .view_source_root
                    .clone()
                    .unwrap_or(config_source_root),
                init_sql: database_target.init_sql,
                serialize_modules: file_config.serialize_modules.clone(),
                public_bindings: file_config.public_bindings.clone(),
                no_debug_bindings: file_config.no_debug_bindings.clone(),
                auxiliary_inputs: [
                    Some(
                        database_target
                            .migrations_dir
                            .unwrap_or_else(|| PathBuf::from(migrations::MIGRATION_DIR)),
                    ),
                    database_target.bootstrap_dir,
                ]
                .into_iter()
                .flatten()
                .collect(),
                statement_labels,
            }
        })
        .collect())
}

fn resolved_source_root(
    target: &DatabaseTarget,
    cli_source_root: Option<&PathBuf>,
    file_config: &FileConfig,
) -> PathBuf {
    if let Some(cli_source_root) = cli_source_root {
        target
            .source_root_namespace
            .as_deref()
            .map(|name| join_namespace(cli_source_root.clone(), name))
            .unwrap_or_else(|| cli_source_root.clone())
    } else {
        target
            .source_root
            .clone()
            .or_else(|| file_config.source_root.clone())
            .unwrap_or_else(|| PathBuf::from("src"))
    }
}

#[derive(Debug)]
struct DatabaseTarget {
    database: PathBuf,
    source_root: Option<PathBuf>,
    source_root_namespace: Option<String>,
    output: Option<PathBuf>,
    init_sql: Option<PathBuf>,
    migrations_dir: Option<PathBuf>,
    bootstrap_dir: Option<PathBuf>,
    seeds_dir: Option<PathBuf>,
    migration_table: Option<String>,
    schema_output: Option<PathBuf>,
}

fn database_targets(
    cli_database: Option<PathBuf>,
    cli_database_name: Option<String>,
    file_config: &FileConfig,
) -> Result<Vec<DatabaseTarget>, ConfigError> {
    if file_config.database.is_some() && !file_config.databases.is_empty() {
        return Err(ConfigError::MixedDatabaseConfig);
    }

    if !file_config.databases.is_empty() && cli_database.is_some() && cli_database_name.is_some() {
        return Err(ConfigError::MixedDatabaseCliArgs);
    }

    if let Some(name) = cli_database_name {
        if let Some(reference) = file_config.databases.get(&name) {
            return Ok(vec![named_database_target(&name, reference, file_config)]);
        }
        if file_config.databases.is_empty() {
            return simple_database_target(cli_database, file_config)
                .map(|target| vec![target])
                .map_err(|_| ConfigError::UnknownDatabaseName(name));
        }
        return Err(ConfigError::UnknownDatabaseName(name));
    }

    if !file_config.databases.is_empty() && cli_database.is_none() {
        return Ok(file_config
            .databases
            .iter()
            .map(|(name, reference)| named_database_target(name, reference, file_config))
            .collect());
    }

    if let Some(database) = explicit_database_path(cli_database, file_config) {
        return Ok(vec![DatabaseTarget {
            database,
            source_root: None,
            source_root_namespace: None,
            output: file_config.output.clone(),
            init_sql: file_config.init_sql.clone(),
            migrations_dir: file_config.migrations_dir.clone(),
            bootstrap_dir: file_config.bootstrap_dir.clone(),
            seeds_dir: file_config.seeds_dir.clone(),
            migration_table: file_config.migration_table.clone(),
            schema_output: file_config.schema_output.clone(),
        }]);
    }

    Err(ConfigError::MissingDatabase)
}

fn simple_database_target(
    cli_database: Option<PathBuf>,
    file_config: &FileConfig,
) -> Result<DatabaseTarget, ConfigError> {
    explicit_database_path(cli_database, file_config)
        .map(|database| DatabaseTarget {
            database,
            source_root: None,
            source_root_namespace: None,
            output: file_config.output.clone(),
            init_sql: file_config.init_sql.clone(),
            migrations_dir: file_config.migrations_dir.clone(),
            bootstrap_dir: file_config.bootstrap_dir.clone(),
            seeds_dir: file_config.seeds_dir.clone(),
            migration_table: file_config.migration_table.clone(),
            schema_output: file_config.schema_output.clone(),
        })
        .ok_or(ConfigError::MissingDatabase)
}

fn explicit_database_path(
    cli_database: Option<PathBuf>,
    file_config: &FileConfig,
) -> Option<PathBuf> {
    cli_database
        .or_else(|| std::env::var_os("DATABASE_URL").map(PathBuf::from))
        .or_else(|| file_config.database.clone())
        .filter(|path| !path.as_os_str().is_empty())
}

fn named_database_target(
    name: &str,
    reference: &DatabaseReference,
    file_config: &FileConfig,
) -> DatabaseTarget {
    DatabaseTarget {
        database: reference
            .path
            .clone()
            .unwrap_or_else(|| PathBuf::from("db").join(format!("{name}.sqlite"))),
        source_root: Some(
            reference
                .source_root
                .clone()
                .or_else(|| {
                    file_config
                        .source_root
                        .clone()
                        .map(|base| join_namespace(base, name))
                })
                .unwrap_or_else(|| PathBuf::from("src").join(name)),
        ),
        source_root_namespace: Some(name.to_string()),
        output: reference.output.clone(),
        init_sql: reference
            .init_sql
            .clone()
            .or_else(|| file_config.init_sql.clone()),
        migrations_dir: Some(
            reference
                .migrations_dir
                .clone()
                .or_else(|| {
                    file_config
                        .migrations_dir
                        .clone()
                        .map(|base| join_namespace(base, name))
                })
                .unwrap_or_else(|| PathBuf::from("db/migrations").join(name)),
        ),
        bootstrap_dir: reference.bootstrap_dir.clone().or_else(|| {
            file_config
                .bootstrap_dir
                .clone()
                .map(|base| join_namespace(base, name))
        }),
        seeds_dir: Some(
            reference
                .seeds_dir
                .clone()
                .or_else(|| {
                    file_config
                        .seeds_dir
                        .clone()
                        .map(|base| join_namespace(base, name))
                })
                .unwrap_or_else(|| PathBuf::from("db/seeds").join(name)),
        ),
        migration_table: reference
            .migration_table
            .clone()
            .or_else(|| file_config.migration_table.clone()),
        schema_output: reference.schema_output.clone(),
    }
}

fn join_namespace(base: PathBuf, name: &str) -> PathBuf {
    if base.file_name().and_then(|value| value.to_str()) == Some(name) {
        base
    } else {
        base.join(name)
    }
}

fn validate_output_under_source_root(source_root: &Path, output: &Path) -> Result<(), ConfigError> {
    let source_root = normalize_for_comparison(source_root);
    let output = normalize_for_comparison(output);
    if output == source_root {
        Err(ConfigError::OutputIsSourceRoot { output })
    } else if output.starts_with(&source_root) {
        Ok(())
    } else {
        Err(ConfigError::OutputOutsideSourceRoot {
            output,
            source_root,
        })
    }
}

fn normalize_for_comparison(path: &Path) -> PathBuf {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };
    normalize_path(&absolute)
}

fn normalize_path(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            Component::Normal(part) => normalized.push(part),
            Component::RootDir | Component::Prefix(_) => normalized.push(component.as_os_str()),
        }
    }
    normalized
}
