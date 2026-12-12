mod value_sets;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use heck::{ToPascalCase, ToSnakeCase};
use rusqlite::Connection;

use crate::config::{Config, TemporalConfig};
use crate::discovery::discover_sql_files_for;
use crate::error::{Error, Result};
use crate::model::{
    Column, ColumnChoice, ColumnSubstitution, ConnectionAccess, Parameter, Project, Query,
    ReturnType, ValueType, clean_identifier, rust_identifier,
};
use crate::sql_text::validate_sql;
use crate::sqlite::blocks::parse_sql_blocks;
use crate::sqlite::tokenize::{SpannedToken, Token, tokenize, tokenize_spans};
use crate::views;

pub fn analyze_project(config: &Config) -> Result<Project> {
    analyze_project_with_sources(config, None, &config.source_root)
}

/// Bindings and the database schema snapshot used to analyze them.
pub struct AnalysisSnapshot {
    pub project: Project,
    pub schema_fingerprint: String,
}

pub fn analyze_project_with_sources(
    config: &Config,
    init_sql: Option<&Path>,
    view_source_root: &Path,
) -> Result<Project> {
    Ok(analyze_project_snapshot(config, init_sql, view_source_root)?.project)
}

pub fn analyze_project_snapshot(
    config: &Config,
    init_sql: Option<&Path>,
    view_source_root: &Path,
) -> Result<AnalysisSnapshot> {
    if !view_source_root.is_dir() {
        return Err(views::ViewError::SourcePathIsNotDirectory {
            path: view_source_root.to_path_buf(),
        }
        .into());
    }
    let mut conn = Connection::open(&config.database).map_err(|source| Error::OpenDatabase {
        path: config.database.clone(),
        source,
    })?;
    if let Some(init_sql) = init_sql {
        let sql = fs::read_to_string(init_sql).map_err(|source| Error::ReadInitSql {
            path: init_sql.to_path_buf(),
            source,
        })?;
        register_analysis_functions(&conn, init_sql, &sql)?;
        conn.execute_batch(&sql)
            .map_err(|source| Error::RunInitSql {
                path: init_sql.to_path_buf(),
                source,
            })?;
    }
    views::reconcile_connection(&mut conn, view_source_root)?;
    // Reconcile first, then pin every schema read and query analysis to one
    // SQLite snapshot. The returned identity describes these exact bindings.
    let transaction = conn
        .transaction()
        .map_err(|source| Error::InspectDatabase { source })?;
    let conn = &transaction;
    let schema_fingerprint =
        crate::schema::fingerprint(conn).map_err(|source| Error::InspectDatabase { source })?;
    let mut schema = load_schema(conn, &config.temporal)?;
    for set in crate::value_sets::load(&config.source_root, config.target)?.sets {
        for (table, column) in &set.columns {
            let target = schema
                .tables
                .get_mut(table)
                .and_then(|columns| columns.get_mut(column))
                .ok_or_else(|| {
                    crate::value_sets::invalid(format!(
                        "{}: set {} references unknown column {table}.{column}",
                        set.declaration_path.display(),
                        set.rust_path
                    ))
                })?;
            if target.column_type != ValueType::String {
                return Err(crate::value_sets::invalid(format!(
                    "{}: {table}.{column} must be TEXT",
                    set.declaration_path.display()
                )));
            }
            target.column_type = ValueType::ValueSet(set.clone());
        }
    }
    value_sets::annotate_views(conn, &mut schema, &config.database)?;
    if config.target == crate::config::Target::TypeScript {
        apply_column_types(&mut schema, &config.source_root)?;
    }
    // Scoped IDs are Rust-only; the TypeScript target refuses their directives below.
    let scoped_registry = if config.target == crate::config::Target::TypeScript {
        crate::scoped_ids::Registry::default()
    } else {
        crate::scoped_ids::load(&config.source_root)?
    };
    let files = discover_sql_files_for(&config.source_root, config.target)?;
    let mut queries = Vec::new();

    for file in files {
        let sql = fs::read_to_string(&file.path).map_err(|source| Error::ReadFile {
            path: file.path.clone(),
            source,
        })?;
        let blocks = parse_sql_blocks(&sql).map_err(|reason| Error::InvalidSqlBlock {
            path: file.path.clone(),
            reason,
        })?;

        for block in blocks {
            if config.target == crate::config::Target::TypeScript {
                let directive = if block.scope.produces.is_some() {
                    Some("`-- produces:` (scoped IDs)")
                } else if !block.scope.consumes.is_empty() {
                    Some("`-- consumes:` (scoped IDs)")
                } else {
                    None
                };
                if let Some(directive) = directive {
                    return Err(Error::UnsupportedForTypeScript {
                        directive: directive.to_string(),
                        query: block.function_name.clone(),
                        path: file.path.clone(),
                    });
                }
            }
            let variants = analyze_column_variants(
                conn,
                &schema,
                &config.temporal,
                &file.path,
                &block.function_name,
                &block.sql,
                block.column_substitution.as_ref(),
            )?;
            let first = variants
                .first()
                .expect("every SQL block produces at least one analyzed variant");
            let parameters = merge_variant_parameters(
                &file.path,
                &block.function_name,
                first.value_parameter.as_deref(),
                &variants,
            )?;
            if block.column_substitution.is_some()
                && parameters
                    .iter()
                    .any(|parameter| parameter.name == "column")
            {
                return Err(invalid_column_substitution(
                    &file.path,
                    &block.function_name,
                    "`@column` conflicts with the generated `column` selector field; rename the SQL value parameter",
                ));
            }
            let column_substitution =
                block
                    .column_substitution
                    .as_ref()
                    .map(|_| ColumnSubstitution {
                        value_parameter: first
                            .value_parameter
                            .clone()
                            .expect("column substitutions have an associated value parameter"),
                        choices: variants
                            .iter()
                            .map(|variant| ColumnChoice {
                                name: variant
                                    .choice
                                    .clone()
                                    .expect("column substitution variants have a choice"),
                                sql: variant.sql.clone(),
                            })
                            .collect(),
                    });

            if block.emit_batch
                && (!matches!(first.return_type, ReturnType::Execute)
                    || !matches!(first.connection_access, ConnectionAccess::Mutation)
                    || parameters.is_empty()
                    || column_substitution.is_some())
            {
                return Err(Error::InvalidSqlBlock {
                    path: file.path.clone(),
                    reason: crate::sqlite::blocks::SqlBlockError::InvalidBatch {
                        reason: format!(
                            "{} requires a parameterized mutation without column substitution or RETURNING",
                            block.function_name
                        ),
                    },
                });
            }

            if block.scalar_cardinality.is_some()
                && (!matches!(first.return_type, ReturnType::Rows) || first.columns.len() != 1)
            {
                return Err(Error::InvalidSqlBlock {
                    path: file.path.clone(),
                    reason: crate::sqlite::blocks::SqlBlockError::InvalidCardinality {
                        reason: format!("{} must return exactly one column", block.function_name),
                    },
                });
            }

            let mut query = Query {
                source_path: file.path.clone(),
                module_name: file.module_name.clone(),
                name: block.function_name.clone(),
                return_type: first.return_type.clone(),
                emit_batch: block.emit_batch,
                scalar_cardinality: block.scalar_cardinality.unwrap_or_default(),
                connection_access: first.connection_access.clone(),
                sql: first.sql.clone(),
                parameters,
                columns: first.columns.clone(),
                column_substitution,
            };
            scoped_registry.apply(&block, &mut query)?;
            queries.push(query);
        }
    }

    let mut scoped_ids = Vec::new();
    for path in &scoped_registry.owned {
        let definition = &scoped_registry.ids[path];
        let mut gates = Vec::new();
        for gate in &definition.gates {
            let source = fs::read_to_string(&gate.path).map_err(|source| Error::ReadFile {
                path: gate.path.clone(),
                source,
            })?;
            let blocks = parse_sql_blocks(&source).map_err(|reason| Error::InvalidSqlBlock {
                path: gate.path.clone(),
                reason,
            })?;
            let block = blocks
                .iter()
                .find(|block| block.function_name == gate.function)
                .ok_or_else(|| {
                    crate::scoped_ids::invalid(format!(
                        "missing gate {} in {}",
                        gate.function,
                        gate.path.display()
                    ))
                })?;
            let variants = analyze_column_variants(
                conn,
                &schema,
                &config.temporal,
                &gate.path,
                &block.function_name,
                &block.sql,
                block.column_substitution.as_ref(),
            )?;
            let first = &variants[0];
            let mut query = Query {
                source_path: gate.path.clone(),
                module_name: String::new(),
                name: block.function_name.clone(),
                return_type: first.return_type.clone(),
                emit_batch: block.emit_batch,
                scalar_cardinality: block.scalar_cardinality.unwrap_or_default(),
                connection_access: first.connection_access.clone(),
                sql: first.sql.clone(),
                parameters: first.parameters.clone(),
                columns: first.columns.clone(),
                column_substitution: None,
            };
            let id_index = scoped_registry.apply(block, &mut query)?.ok_or_else(|| {
                crate::scoped_ids::invalid("registered gate has no produces directive")
            })?;
            if !matches!(&query.columns[id_index].column_type,ValueType::ScopedId(id) if id.rust_path==definition.id_type.rust_path)
            {
                return Err(crate::scoped_ids::invalid(
                    "registered gate produces a different scoped type",
                ));
            }
            gates.push(crate::model::ScopedGate { query, id_index });
        }
        scoped_ids.push(crate::model::ScopedIdDefinition {
            id_type: definition.id_type.clone(),
            gates,
        });
    }
    Ok(AnalysisSnapshot {
        project: Project {
            queries,
            scoped_ids,
        },
        schema_fingerprint,
    })
}

pub(crate) fn register_analysis_functions(conn: &Connection, path: &Path, sql: &str) -> Result<()> {
    const DIRECTIVE: &str = "-- marmot: scalar ";
    for (index, line) in sql.lines().enumerate() {
        let Some(declaration) = line.trim().strip_prefix(DIRECTIVE) else {
            continue;
        };
        let mut parts = declaration.split_whitespace();
        let name = parts.next().unwrap_or_default();
        let arity = parts.next().and_then(|value| value.parse::<i32>().ok());
        let option = parts.next();
        if parts.next().is_some()
            || !matches!(option, None | Some("deterministic"))
            || !name.starts_with(|ch: char| ch.is_ascii_alphabetic() || ch == '_')
            || !name
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
            || !matches!(arity, Some(0..=127))
        {
            return Err(Error::InvalidAnalysisFunction {
                path: path.to_path_buf(),
                line: index + 1,
                reason: "expected `-- marmot: scalar FUNCTION_NAME ARITY [deterministic]` with arity 0..127"
                    .to_string(),
            });
        }
        let mut flags = rusqlite::functions::FunctionFlags::SQLITE_UTF8;
        if option == Some("deterministic") {
            flags |= rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC;
        }
        conn.create_scalar_function(
            name,
            arity.expect("validated arity"),
            flags,
            |_| -> rusqlite::Result<rusqlite::types::Null> {
                Err(rusqlite::Error::UserFunctionError(Box::new(
                    std::io::Error::other("analysis-only scalar cannot execute"),
                )))
            },
        )
        .map_err(|source| Error::RunInitSql {
            path: path.to_path_buf(),
            source,
        })?;
    }
    Ok(())
}

#[derive(Debug)]
struct AnalyzedColumnVariant {
    choice: Option<String>,
    value_parameter: Option<String>,
    sql: String,
    parameters: Vec<Parameter>,
    columns: Vec<Column>,
    connection_access: ConnectionAccess,
    return_type: ReturnType,
}

#[derive(Debug)]
struct ColumnSqlVariants {
    value_parameter: Option<String>,
    variants: Vec<ColumnSqlVariant>,
}

#[derive(Debug)]
struct ColumnSqlVariant {
    choice: Option<String>,
    sql: String,
}

fn analyze_column_variants(
    conn: &Connection,
    schema: &Schema,
    temporal: &TemporalConfig,
    path: &Path,
    function: &str,
    source_sql: &str,
    substitution: Option<&crate::sqlite::blocks::ColumnSubstitution>,
) -> Result<Vec<AnalyzedColumnVariant>> {
    let sql_variants = column_sql_variants(schema, path, function, source_sql, substitution)?;
    let mut variants = Vec::with_capacity(sql_variants.variants.len());

    for variant in sql_variants.variants {
        let sql = validate_sql(&variant.sql).map_err(|reason| Error::InvalidSql {
            path: path.to_path_buf(),
            reason,
        })?;
        let sqlite_sql = strip_nullability_overrides(&sql);
        validate_insert_values_counts(&sqlite_sql, schema, path)?;
        validate_temporal_parameter_inferences(&sqlite_sql, schema, temporal, path)?;
        let value_sets = value_sets::validate(&sqlite_sql, schema, path)?;
        let mut parameters = parameters_with_temporal(&sqlite_sql, schema, temporal);
        for parameter in &mut parameters {
            let sets = parameter
                .sql_names
                .iter()
                .filter_map(|name| value_sets.parameters.get(name))
                .collect::<Vec<_>>();
            if let Some(set) = sets.first() {
                if sets.iter().any(|candidate| candidate != set) {
                    return Err(crate::value_sets::invalid(format!(
                        "conflicting column identities for parameter {}",
                        parameter.name
                    )));
                }
                parameter.column_type = ValueType::ValueSet((*set).clone());
            }
        }
        let (mut columns, connection_access) =
            result_columns(conn, schema, path, &sql, &sqlite_sql)?;
        if columns.len() == value_sets.columns.len() {
            for (column, set) in columns.iter_mut().zip(value_sets.columns) {
                if let Some(set) = set {
                    column.column_type = ValueType::ValueSet(set);
                }
            }
        }
        let return_type = if columns.is_empty() {
            ReturnType::Execute
        } else {
            ReturnType::Rows
        };
        variants.push(AnalyzedColumnVariant {
            choice: variant.choice,
            value_parameter: sql_variants.value_parameter.clone(),
            sql: sqlite_sql,
            parameters,
            columns,
            connection_access,
            return_type,
        });
    }

    let first = variants
        .first()
        .expect("every SQL block produces at least one analyzed variant");
    for variant in variants.iter().skip(1) {
        if variant.columns != first.columns
            || variant.connection_access != first.connection_access
            || variant.return_type != first.return_type
        {
            return Err(invalid_column_substitution(
                path,
                function,
                "every allowed column must produce the same result shape and connection access",
            ));
        }
    }

    Ok(variants)
}

fn column_sql_variants(
    schema: &Schema,
    path: &Path,
    function: &str,
    source_sql: &str,
    substitution: Option<&crate::sqlite::blocks::ColumnSubstitution>,
) -> Result<ColumnSqlVariants> {
    let Some(substitution) = substitution else {
        return Ok(ColumnSqlVariants {
            value_parameter: None,
            variants: vec![ColumnSqlVariant {
                choice: None,
                sql: source_sql.to_string(),
            }],
        });
    };

    let marker = "{{column}}";
    let sentinel = "__marmot_allowlisted_column__";
    let parse_sql = source_sql.replace(marker, sentinel);
    let parsed = crate::sqlite::parse::parse_statement(&tokenize(&parse_sql));
    let crate::sqlite::parse::Statement::Update(update) = parsed else {
        return Err(invalid_column_substitution(
            path,
            function,
            "`-- columns:` is supported only for an UPDATE assignment",
        ));
    };
    let value_parameter = split_top_level_commas(&update.set)
        .into_iter()
        .find_map(|assignment| match assignment {
            [
                Token::Word(column),
                Token::Eq,
                Token::ParamNamed { prefix: '@', name },
            ] if column == sentinel => Some(name.clone()),
            _ => None,
        })
        .ok_or_else(|| {
            invalid_column_substitution(
                path,
                function,
                "the marker must be the complete left side of `{{column}} = @value`",
            )
        })?;

    let mut generated_variants = BTreeSet::new();
    for choice in &substitution.choices {
        if schema.column(&update.target.table.name, choice).is_none() {
            return Err(invalid_column_substitution(
                path,
                function,
                format!(
                    "`{choice}` is not a column on `{}`",
                    update.target.table.name
                ),
            ));
        }
        let generated_variant = choice.to_pascal_case();
        if !generated_variants.insert(generated_variant.clone()) {
            return Err(invalid_column_substitution(
                path,
                function,
                format!("allowed columns collide as generated variant `{generated_variant}`"),
            ));
        }
    }

    let variants = substitution
        .choices
        .iter()
        .map(|choice| ColumnSqlVariant {
            choice: Some(choice.clone()),
            sql: source_sql.replace(marker, &format!("\"{choice}\"")),
        })
        .collect();
    Ok(ColumnSqlVariants {
        value_parameter: Some(value_parameter),
        variants,
    })
}

fn merge_variant_parameters(
    path: &Path,
    function: &str,
    value_parameter: Option<&str>,
    variants: &[AnalyzedColumnVariant],
) -> Result<Vec<Parameter>> {
    let mut merged = variants
        .first()
        .expect("every SQL block produces at least one analyzed variant")
        .parameters
        .clone();

    for variant in variants.iter().skip(1) {
        if variant.parameters.len() != merged.len() {
            return Err(invalid_column_substitution(
                path,
                function,
                "allowed columns produced different SQL parameter sets",
            ));
        }
        for (parameter, candidate) in merged.iter_mut().zip(&variant.parameters) {
            if parameter.name != candidate.name || parameter.sql_names != candidate.sql_names {
                return Err(invalid_column_substitution(
                    path,
                    function,
                    "allowed columns produced different SQL parameter sets",
                ));
            }
            if parameter.column_type != candidate.column_type {
                if matches!(parameter.column_type, ValueType::ValueSet(_))
                    || matches!(candidate.column_type, ValueType::ValueSet(_))
                {
                    return Err(crate::value_sets::invalid(format!(
                        "{function}: column substitution mixes a declared value set with another type"
                    )));
                }
                if Some(parameter.name.as_str()) != value_parameter {
                    return Err(invalid_column_substitution(
                        path,
                        function,
                        format!(
                            "parameter @{} has incompatible types across allowed columns",
                            parameter.name
                        ),
                    ));
                }
                parameter.column_type = ValueType::Value;
                parameter.nullable = false;
            } else if parameter.column_type != ValueType::Value {
                parameter.nullable |= candidate.nullable;
            }
        }
    }

    if let Some(value_parameter) = value_parameter
        && !merged
            .iter()
            .any(|parameter| parameter.name == value_parameter)
    {
        return Err(invalid_column_substitution(
            path,
            function,
            format!("value parameter @{value_parameter} was not inferred"),
        ));
    }

    Ok(merged)
}

fn invalid_column_substitution(path: &Path, function: &str, reason: impl Into<String>) -> Error {
    Error::InvalidColumnSubstitution {
        path: path.to_path_buf(),
        function: function.to_string(),
        reason: reason.into(),
    }
}

#[derive(Debug, Clone, Default)]
struct Schema {
    tables: BTreeMap<String, BTreeMap<String, SchemaColumn>>,
}

impl Schema {
    fn has_table(&self, table: &str) -> bool {
        self.tables.contains_key(&table.to_ascii_lowercase())
    }

    fn column(&self, table: &str, column: &str) -> Option<&SchemaColumn> {
        self.tables
            .get(&table.to_ascii_lowercase())
            .and_then(|columns| columns.get(&column.to_ascii_lowercase()))
    }

    fn column_names_in_table_order(&self, table: &str) -> Vec<String> {
        let Some(columns) = self.tables.get(&table.to_ascii_lowercase()) else {
            return vec![];
        };
        let mut columns = columns
            .iter()
            .map(|(name, column)| (name, column.ordinal))
            .collect::<Vec<_>>();
        columns.sort_by_key(|(_, ordinal)| *ordinal);
        columns
            .into_iter()
            .map(|(name, _)| name.to_string())
            .collect()
    }
}

#[derive(Debug, Clone)]
struct SchemaColumn {
    declared_type: String,
    column_type: ValueType,
    nullable: bool,
    notnull: bool,
    primary_key: bool,
    rowid_alias: bool,
    ordinal: i64,
}

/// Bind each declared column type to its table columns. A column keeps one
/// application type; a value set on the same column is a conflict.
fn apply_column_types(schema: &mut Schema, source_root: &Path) -> Result<()> {
    for declared in crate::column_types::load(source_root)?.types {
        for (table, column) in &declared.columns {
            let target = schema
                .tables
                .get_mut(table)
                .and_then(|columns| columns.get_mut(column))
                .ok_or_else(|| {
                    crate::column_types::invalid(format!(
                        "{}: type {} references unknown column {table}.{column}",
                        declared.declaration_path.display(),
                        declared.name
                    ))
                })?;
            if let ValueType::ValueSet(set) = &target.column_type {
                return Err(crate::column_types::invalid(format!(
                    "{}: {table}.{column} has value set {} and column type {}; a column takes one",
                    declared.declaration_path.display(),
                    set.name,
                    declared.name
                )));
            }
            target.column_type = ValueType::ColumnType(crate::model::ColumnTypeRef {
                name: declared.name.clone(),
                module: declared.module.clone(),
                parse: declared.parse.clone(),
                storage: Box::new(target.column_type.clone()),
            });
        }
    }
    Ok(())
}

fn load_schema(conn: &Connection, temporal: &TemporalConfig) -> Result<Schema> {
    let schema_objects = {
        let mut stmt = conn
            .prepare(
                "
                select name, type, sql
                from sqlite_schema
                where type in ('table', 'view')
                  and name not like 'sqlite_%'
                order by name
                ",
            )
            .map_err(|source| Error::InspectDatabase { source })?;
        stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })
        .map_err(|source| Error::InspectDatabase { source })?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|source| Error::InspectDatabase { source })?
    };

    let mut schema = Schema::default();

    for (table_name, object_type, create_sql) in schema_objects {
        let mut stmt = conn
            .prepare(
                r#"
                select cid, name, type, "notnull", pk
                from pragma_table_xinfo(?1)
                where hidden = 0
                "#,
            )
            .map_err(|source| Error::InspectDatabase { source })?;
        let raw_column_rows = stmt
            .query_map([table_name.as_str()], |row| {
                let ordinal: i64 = row.get(0)?;
                let name: String = row.get(1)?;
                let declared_type: String = row.get(2)?;
                let notnull: i64 = row.get(3)?;
                let primary_key: i64 = row.get(4)?;
                Ok((ordinal, name, declared_type, notnull, primary_key))
            })
            .map_err(|source| Error::InspectDatabase { source })?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|source| Error::InspectDatabase { source })?;
        let declared_types = raw_column_rows
            .iter()
            .map(|(_, name, declared_type, _, _)| {
                (name.to_ascii_lowercase(), declared_type.clone())
            })
            .collect::<BTreeMap<_, _>>();
        let named_boolean_columns = if object_type == "table" {
            named_boolean_columns(
                &table_name,
                create_sql.as_deref().unwrap_or_default(),
                &declared_types,
            )?
        } else {
            BTreeSet::new()
        };
        let mut column_rows = Vec::new();
        for (ordinal, name, declared_type, notnull, primary_key) in raw_column_rows {
            let mut column_type =
                value_type_for_schema_column(&table_name, &name, &declared_type, temporal)?;
            if named_boolean_columns.contains(&name.to_ascii_lowercase()) {
                column_type = ValueType::Bool;
            }
            column_rows.push((
                name.to_ascii_lowercase(),
                SchemaColumn {
                    declared_type,
                    column_type,
                    nullable: false,
                    notnull: notnull != 0,
                    primary_key: primary_key != 0,
                    rowid_alias: false,
                    ordinal,
                },
            ));
        }

        let (without_rowid, strict) = table_options(conn, &table_name)?;
        let primary_key_count = column_rows
            .iter()
            .filter(|(_, column)| column.primary_key)
            .count();
        for (_, column) in &mut column_rows {
            column.rowid_alias = !without_rowid
                && primary_key_count == 1
                && column.primary_key
                && column.declared_type.eq_ignore_ascii_case("INTEGER");
            column.nullable = !(column.notnull
                || column.rowid_alias
                || (without_rowid || strict) && column.primary_key);
        }
        let columns = column_rows.into_iter().collect::<BTreeMap<_, _>>();

        schema
            .tables
            .insert(table_name.to_ascii_lowercase(), columns);
    }

    Ok(schema)
}

pub(crate) fn named_boolean_columns(
    table: &str,
    create_sql: &str,
    declared_types: &BTreeMap<String, String>,
) -> Result<BTreeSet<String>> {
    let tokens = tokenize(create_sql);
    let Some(open_index) = tokens
        .iter()
        .position(|token| matches!(token, Token::OpenParen))
    else {
        return Ok(BTreeSet::new());
    };

    let mut segments = Vec::new();
    let mut depth = 1usize;
    let mut segment_start = open_index + 1;
    for (index, token) in tokens.iter().enumerate().skip(open_index + 1) {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => {
                depth -= 1;
                if depth == 0 {
                    segments.push(&tokens[segment_start..index]);
                    break;
                }
            }
            Token::Comma if depth == 1 => {
                segments.push(&tokens[segment_start..index]);
                segment_start = index + 1;
            }
            _ => {}
        }
    }

    let mut boolean_columns = BTreeSet::new();
    for segment in segments {
        let Some(column) = segment.first().and_then(token_identifier) else {
            continue;
        };
        let column_key = column.to_ascii_lowercase();
        let is_table_constraint = matches!(
            segment.first(),
            Some(Token::Word(keyword))
                if matches!(
                    keyword.to_ascii_lowercase().as_str(),
                    "constraint" | "primary" | "unique" | "check" | "foreign"
                )
        );

        for index in 0..segment.len().saturating_sub(1) {
            if !token_is_word(&segment[index], "constraint")
                || !token_identifier(&segment[index + 1])
                    .is_some_and(|name| name.eq_ignore_ascii_case("boolean"))
            {
                continue;
            }

            if is_table_constraint {
                return Err(Error::InvalidBooleanConstraint {
                    table: table.to_string(),
                    column: "<table>".to_string(),
                    reason: "the boolean marker must be attached to a column".to_string(),
                });
            }
            let declared_type = declared_types
                .get(&column_key)
                .map(String::as_str)
                .unwrap_or_default();
            if !matches!(
                normalized_declared_type(declared_type).as_str(),
                "int" | "integer"
            ) {
                return Err(Error::InvalidBooleanConstraint {
                    table: table.to_string(),
                    column: column.to_string(),
                    reason: format!(
                        "the column must be declared as INT or INTEGER, got {declared_type:?}"
                    ),
                });
            }
            if !segment
                .get(index + 2)
                .is_some_and(|token| token_is_word(token, "check"))
            {
                return Err(Error::InvalidBooleanConstraint {
                    table: table.to_string(),
                    column: column.to_string(),
                    reason: "the named constraint must be a CHECK constraint".to_string(),
                });
            }
            let expression = check_expression(segment, index + 3).ok_or_else(|| {
                Error::InvalidBooleanConstraint {
                    table: table.to_string(),
                    column: column.to_string(),
                    reason: "the CHECK expression is missing or unbalanced".to_string(),
                }
            })?;
            if !is_boolean_check_expression(expression, column) {
                return Err(Error::InvalidBooleanConstraint {
                    table: table.to_string(),
                    column: column.to_string(),
                    reason: format!(
                        "expected CHECK ({column} IN (0, 1)) for the named boolean constraint"
                    ),
                });
            }
            boolean_columns.insert(column_key.clone());
        }
    }

    Ok(boolean_columns)
}

fn token_identifier(token: &Token) -> Option<&str> {
    match token {
        Token::Word(identifier) | Token::QuotedId(identifier) => Some(identifier),
        _ => None,
    }
}

fn check_expression(tokens: &[Token], open_index: usize) -> Option<&[Token]> {
    if !tokens
        .get(open_index)
        .is_some_and(|token| matches!(token, Token::OpenParen))
    {
        return None;
    }
    let mut depth = 1usize;
    for (index, token) in tokens.iter().enumerate().skip(open_index + 1) {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => {
                depth -= 1;
                if depth == 0 {
                    return Some(&tokens[open_index + 1..index]);
                }
            }
            _ => {}
        }
    }
    None
}

fn is_boolean_check_expression(tokens: &[Token], column: &str) -> bool {
    matches!(
        tokens,
        [
            column_token,
            Token::Word(in_keyword),
            Token::OpenParen,
            Token::Number(zero),
            Token::Comma,
            Token::Number(one),
            Token::CloseParen,
        ] if token_identifier(column_token).is_some_and(|name| name.eq_ignore_ascii_case(column))
            && in_keyword.eq_ignore_ascii_case("in")
            && zero == "0"
            && one == "1"
    )
}

fn value_type_for_schema_column(
    table: &str,
    column: &str,
    declared_type: &str,
    temporal: &TemporalConfig,
) -> Result<ValueType> {
    let normalized = normalized_declared_type(declared_type);
    if temporal.strict_suffixes {
        if temporal
            .datetime_suffixes
            .iter()
            .any(|suffix| column.ends_with(suffix))
        {
            if normalized != "text" {
                return Err(Error::TemporalColumnTypeMismatch {
                    table: table.to_string(),
                    column: column.to_string(),
                    declared_type: declared_type.to_string(),
                    expected: "TEXT",
                });
            }
            return Ok(ValueType::DbDateTime);
        }
        if temporal
            .date_suffixes
            .iter()
            .any(|suffix| column.ends_with(suffix))
        {
            if normalized != "text" {
                return Err(Error::TemporalColumnTypeMismatch {
                    table: table.to_string(),
                    column: column.to_string(),
                    declared_type: declared_type.to_string(),
                    expected: "TEXT",
                });
            }
            return Ok(ValueType::DbDate);
        }
    }

    Ok(ValueType::from_sqlite_type(declared_type))
}

fn normalized_declared_type(declared_type: &str) -> String {
    declared_type
        .split_once('(')
        .map(|(base, _)| base)
        .unwrap_or(declared_type)
        .trim()
        .to_ascii_lowercase()
}

fn schema_with_ctes(tokens: &[Token], schema: &Schema) -> Schema {
    let mut schema = schema.clone();
    add_ctes_to_schema(tokens, &mut schema);
    schema
}

fn schema_with_derived_tables(tokens: &[Token], schema: &Schema) -> Schema {
    let mut schema = schema.clone();
    add_derived_tables_to_schema(tokens, &mut schema);
    schema
}

fn add_ctes_to_schema(tokens: &[Token], schema: &mut Schema) {
    if !tokens
        .first()
        .is_some_and(|token| token_is_word(token, "WITH"))
    {
        return;
    }

    let mut index = 1usize;
    if tokens
        .get(index)
        .is_some_and(|token| token_is_word(token, "RECURSIVE"))
    {
        index += 1;
    }

    while index < tokens.len() {
        let Some(name) = tokens.get(index).and_then(identifier_from_token) else {
            break;
        };
        let cte_name = name.to_ascii_lowercase();
        index += 1;

        let mut column_names = Vec::new();
        if matches!(tokens.get(index), Some(Token::OpenParen)) {
            let (column_tokens, after_columns) = collect_balanced_parens(tokens, index);
            column_names = split_top_level_commas(column_tokens)
                .into_iter()
                .filter_map(|tokens| tokens.first().and_then(identifier_from_token))
                .map(|name| name.to_ascii_lowercase())
                .collect();
            index = after_columns;
        }

        if !tokens
            .get(index)
            .is_some_and(|token| token_is_word(token, "AS"))
            || !matches!(tokens.get(index + 1), Some(Token::OpenParen))
        {
            break;
        }

        let (body, after_body) = collect_balanced_parens(tokens, index + 1);
        if let Some(columns) = infer_cte_columns(body, &column_names, schema) {
            schema.tables.insert(cte_name, columns);
        }
        index = after_body;

        if matches!(tokens.get(index), Some(Token::Comma)) {
            index += 1;
            continue;
        }
        break;
    }
}

fn infer_cte_columns(
    body_tokens: &[Token],
    column_names: &[String],
    schema: &Schema,
) -> Option<BTreeMap<String, SchemaColumn>> {
    let select_list = first_select_list(body_tokens)?;
    let schema = schema_with_derived_tables(body_tokens, schema);
    let table_refs = table_references_with_derived_tables(body_tokens);
    let nullable_tables = BTreeSet::new();
    let context = ExpressionContext {
        schema: &schema,
        table_refs: &table_refs,
        nullable_tables: &nullable_tables,
        non_null_columns: None,
    };
    let mut columns = BTreeMap::new();

    for (ordinal, expression) in split_top_level_commas(select_list).into_iter().enumerate() {
        let expression_without_alias = expression_without_alias(expression);
        let name = column_names
            .get(ordinal)
            .cloned()
            .or_else(|| expression_alias(expression).map(|alias| alias.name.to_ascii_lowercase()))
            .or_else(|| {
                column_ref_from_expression(expression_without_alias)
                    .map(|column_ref| column_ref.column.to_ascii_lowercase())
            })?;

        let inference = infer_expression_tokens(expression_without_alias, &context);
        let column_type = inference
            .as_ref()
            .and_then(|inference| inference.column_type.clone())
            .unwrap_or(ValueType::Value);
        let nullable = inference
            .as_ref()
            .and_then(|inference| inference.inferred_nullable)
            .unwrap_or(true);

        columns.insert(
            name,
            SchemaColumn {
                declared_type: declared_type_for_value_type(&column_type).to_string(),
                column_type,
                nullable,
                notnull: !nullable,
                primary_key: false,
                rowid_alias: false,
                ordinal: ordinal as i64,
            },
        );
    }

    Some(columns)
}

fn add_derived_tables_to_schema(tokens: &[Token], schema: &mut Schema) {
    for (alias, body) in derived_table_bodies(tokens) {
        if let Some(columns) = infer_cte_columns(body, &[], schema) {
            schema.tables.insert(alias, columns);
        }
    }
}

fn table_references_with_derived_tables(tokens: &[Token]) -> BTreeMap<String, String> {
    let mut refs = table_references(tokens);
    for (alias, _) in derived_table_bodies(tokens) {
        refs.insert(alias.clone(), alias);
    }
    refs
}

fn derived_table_bodies(tokens: &[Token]) -> Vec<(String, &[Token])> {
    let mut bodies = Vec::new();
    let mut index = 0usize;

    while index < tokens.len() {
        if token_is_word(&tokens[index], "FROM") {
            index = collect_derived_from_sequence(tokens, index + 1, &mut bodies);
            continue;
        }
        if token_is_word(&tokens[index], "JOIN")
            && let Some((alias, body, after_alias)) = derived_table_at(tokens, index + 1)
        {
            bodies.push((alias, body));
            index = after_alias;
            continue;
        }
        index += 1;
    }

    bodies
}

fn collect_derived_from_sequence<'a>(
    tokens: &'a [Token],
    mut index: usize,
    bodies: &mut Vec<(String, &'a [Token])>,
) -> usize {
    while index < tokens.len() {
        if matches!(tokens.get(index), Some(Token::Comma)) {
            index += 1;
            continue;
        }
        if tokens.get(index).is_some_and(from_sequence_boundary)
            || tokens.get(index).is_some_and(join_keyword)
        {
            break;
        }

        if let Some((alias, body, after_alias)) = derived_table_at(tokens, index) {
            bodies.push((alias, body));
            index = after_alias;
        } else {
            index += 1;
        }

        while index < tokens.len()
            && !matches!(tokens.get(index), Some(Token::Comma))
            && !tokens.get(index).is_some_and(from_sequence_boundary)
            && !tokens.get(index).is_some_and(join_keyword)
        {
            index += 1;
        }
    }

    index
}

fn derived_table_at(tokens: &[Token], index: usize) -> Option<(String, &[Token], usize)> {
    if !matches!(tokens.get(index), Some(Token::OpenParen)) {
        return None;
    }
    let (body, after_body) = collect_balanced_parens(tokens, index);
    if !body
        .iter()
        .any(|token| token_is_word(token, "SELECT") || token_is_word(token, "WITH"))
    {
        return None;
    }

    let alias_index = if tokens
        .get(after_body)
        .is_some_and(|token| token_is_word(token, "AS"))
    {
        after_body + 1
    } else {
        after_body
    };
    let alias = tokens.get(alias_index).and_then(identifier_from_token)?;
    if alias_stop_word(alias) {
        return None;
    }

    Some((alias.to_ascii_lowercase(), body, alias_index + 1))
}

fn first_select_list(tokens: &[Token]) -> Option<&[Token]> {
    let mut depth = 0usize;
    let mut select_start = None;

    for (index, token) in tokens.iter().enumerate() {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Word(word)
                if depth == 0 && select_start.is_none() && word.eq_ignore_ascii_case("SELECT") =>
            {
                select_start = Some(index + 1);
            }
            Token::Word(word)
                if depth == 0
                    && select_start.is_some()
                    && matches!(
                        word.to_ascii_uppercase().as_str(),
                        "FROM" | "UNION" | "INTERSECT" | "EXCEPT"
                    ) =>
            {
                return select_start.map(|start| &tokens[start..index]);
            }
            _ => {}
        }
    }

    select_start.map(|start| &tokens[start..])
}

fn declared_type_for_value_type(value_type: &ValueType) -> &'static str {
    match value_type {
        ValueType::I64 | ValueType::ScopedId(_) => "integer",
        ValueType::F64 => "real",
        ValueType::Bool => "boolean",
        ValueType::String | ValueType::ValueSet(_) => "text",
        ValueType::Bytes => "blob",
        ValueType::Value => "",
        ValueType::DbDate | ValueType::DbDateTime => "text",
        ValueType::ColumnType(column_type) => declared_type_for_value_type(&column_type.storage),
    }
}

fn validate_insert_values_counts(sql: &str, schema: &Schema, path: &std::path::Path) -> Result<()> {
    let tokens = tokenize(sql);
    let Some((table, columns, values_index)) = insert_values_shape(&tokens, schema) else {
        return Ok(());
    };
    if !schema.has_table(&table) {
        return Ok(());
    }

    let expected = columns.len();
    for (row_index, row) in values_rows(&tokens, values_index + 1)
        .into_iter()
        .enumerate()
    {
        let got = split_top_level_commas(row).len();
        if got != expected {
            return Err(Error::InsertValuesCountMismatch {
                path: path.to_path_buf(),
                expected,
                got,
                row: row_index + 1,
            });
        }
    }

    Ok(())
}

fn insert_values_shape(tokens: &[Token], schema: &Schema) -> Option<(String, Vec<String>, usize)> {
    let into_index = insert_or_replace_into_index(tokens)?;
    let table = tokens
        .get(into_index + 1)
        .and_then(table_name_from_token)?
        .to_string();
    let (columns, after_target) = insert_target_columns(tokens, schema, &table, into_index);
    let values_index = tokens
        .iter()
        .enumerate()
        .skip(after_target)
        .find_map(|(index, token)| token_is_word(token, "VALUES").then_some(index))?;
    Some((table, columns, values_index))
}

fn table_options(conn: &Connection, table_name: &str) -> Result<(bool, bool)> {
    conn.query_row(
        "select wr, strict from pragma_table_list where name = ?1",
        [table_name],
        |row| Ok((row.get::<_, i64>(0)? != 0, row.get::<_, i64>(1)? != 0)),
    )
    .map_err(|source| Error::InspectDatabase { source })
}

#[cfg(test)]
fn parameters(sql: &str, schema: &Schema) -> Vec<Parameter> {
    parameters_with_temporal(sql, schema, &TemporalConfig::default())
}

fn parameters_with_temporal(
    sql: &str,
    schema: &Schema,
    temporal: &TemporalConfig,
) -> Vec<Parameter> {
    let inferences = parameter_inferences(sql, schema, temporal);
    let mut params: Vec<Parameter> = Vec::new();
    let mut slots = ParameterSlots::default();
    let mut slot_params: BTreeMap<usize, String> = BTreeMap::new();

    for token in tokenize(sql) {
        match token {
            Token::ParamNamed { prefix, name } => {
                let sql_name = format!("{prefix}{name}");
                let Some(slot) = slots.slot(&Token::ParamNamed {
                    prefix,
                    name: name.clone(),
                }) else {
                    continue;
                };
                let inference = inferences
                    .get(&sql_name)
                    .cloned()
                    .unwrap_or_else(ParameterInference::default);
                let parameter_name = if let Some(parameter_name) = slot_params.get(&slot.index) {
                    if let Some(param) = params
                        .iter_mut()
                        .find(|param| param.name == *parameter_name)
                        && !param.sql_names.contains(&sql_name)
                    {
                        param.sql_names.push(sql_name);
                    }
                    parameter_name.clone()
                } else {
                    add_named_parameter(&mut params, &name, &sql_name, inference)
                };
                slot_params.insert(slot.index, parameter_name);
            }
            Token::ParamAnon => {
                let Some(slot) = slots.slot(&Token::ParamAnon) else {
                    continue;
                };
                let name = anonymous_parameter_name(slot.index);
                let inference = inferences
                    .get(&slot.key)
                    .cloned()
                    .unwrap_or_else(ParameterInference::default);
                slot_params.insert(slot.index, name.clone());
                params.push(Parameter {
                    name,
                    sql_names: vec![],
                    column_type: inference.column_type,
                    nullable: inference.nullable,
                });
            }
            Token::ParamNumbered { number } => {
                let name = numbered_parameter_name(&number);
                let Some(slot) = slots.slot(&Token::ParamNumbered {
                    number: number.clone(),
                }) else {
                    continue;
                };
                let sql_name = format!("?{number}");
                let inference = inferences
                    .get(&slot.key)
                    .cloned()
                    .unwrap_or_else(ParameterInference::default);
                if let Some(parameter_name) = slot_params.get(&slot.index) {
                    if let Some(param) = params
                        .iter_mut()
                        .find(|param| param.name == *parameter_name)
                        && param
                            .sql_names
                            .iter()
                            .all(|sql_name| sql_name.starts_with('?'))
                        && !param.sql_names.contains(&sql_name)
                    {
                        param.sql_names.push(sql_name.clone());
                    }
                } else if let Some(param) = params
                    .iter_mut()
                    .find(|param| parameter_matches_positional_index(param, &number))
                {
                    if !param.sql_names.contains(&sql_name) {
                        param.sql_names.push(sql_name);
                    }
                    slot_params.insert(slot.index, param.name.clone());
                } else {
                    let name = unique_parameter_name(&name, &params);
                    slot_params.insert(slot.index, name.clone());
                    params.push(Parameter {
                        name,
                        sql_names: vec![sql_name],
                        column_type: inference.column_type,
                        nullable: inference.nullable,
                    });
                }
            }
            _ => {}
        }
    }

    if params.iter().all(|param| {
        param
            .sql_names
            .iter()
            .all(|sql_name| sql_name.starts_with('?'))
    }) {
        params.sort_by_key(parameter_positional_slot);
    }

    params
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParameterInference {
    column_type: ValueType,
    nullable: bool,
}

impl Default for ParameterInference {
    fn default() -> Self {
        Self {
            column_type: ValueType::String,
            nullable: false,
        }
    }
}

fn add_named_parameter(
    params: &mut Vec<Parameter>,
    raw_name: &str,
    sql_name: &str,
    inference: ParameterInference,
) -> String {
    let logical_name = raw_name.to_ascii_lowercase();
    let name = clean_identifier(&raw_name.to_snake_case());
    let sql_name = sql_name.to_string();
    if let Some(param) = params
        .iter_mut()
        .find(|param| parameter_matches_logical_name(param, &logical_name))
    {
        if !param.sql_names.contains(&sql_name) {
            param.sql_names.push(sql_name);
        }
        param.name.clone()
    } else {
        let name = unique_parameter_name(&name, params);
        params.push(Parameter {
            name: name.clone(),
            sql_names: vec![sql_name],
            column_type: inference.column_type,
            nullable: inference.nullable,
        });
        name
    }
}

fn parameter_matches_logical_name(param: &Parameter, logical_name: &str) -> bool {
    param
        .sql_names
        .iter()
        .filter_map(|sql_name| sql_name.get(1..))
        .any(|name| name.to_ascii_lowercase() == logical_name)
}

fn parameter_matches_positional_index(param: &Parameter, number: &str) -> bool {
    let index = numbered_parameter_index(number);
    if param
        .sql_names
        .iter()
        .any(|sql_name| !sql_name.starts_with('?'))
    {
        return false;
    }
    anonymous_parameter_slot(&param.name) == Some(index)
        || param.sql_names.iter().any(|sql_name| {
            sql_name
                .strip_prefix('?')
                .is_some_and(|number| numbered_parameter_index(number) == index)
        })
}

fn unique_parameter_name(base: &str, params: &[Parameter]) -> String {
    // Names collide when any target would spell them alike, so `type` and
    // `type_` stay distinct parameters only if Rust could tell them apart.
    let taken = |candidate: &str| {
        params
            .iter()
            .any(|param| rust_identifier(&param.name) == rust_identifier(candidate))
    };
    if !taken(base) {
        return base.to_string();
    }

    // The suffix follows the Rust spelling, so Rust output keeps `type__2`.
    let spelled = rust_identifier(base);
    for suffix in 2usize.. {
        let candidate = format!("{spelled}_{suffix}");
        if !taken(&candidate) {
            return candidate;
        }
    }

    unreachable!("unbounded suffix loop should return")
}

fn anonymous_parameter_name(index: usize) -> String {
    if index == 1 {
        "param".to_string()
    } else {
        format!("param_{index}")
    }
}

fn anonymous_placeholder_key(index: usize) -> String {
    format!("?{index}")
}

fn numbered_parameter_name(number: &str) -> String {
    anonymous_parameter_name(numbered_parameter_index(number))
}

fn numbered_parameter_index(number: &str) -> usize {
    number.parse::<usize>().unwrap_or(0)
}

fn parameter_positional_slot(param: &Parameter) -> usize {
    param
        .sql_names
        .iter()
        .filter_map(|sql_name| {
            sql_name
                .strip_prefix('?')
                .and_then(|number| number.parse::<usize>().ok())
        })
        .min()
        .or_else(|| anonymous_parameter_slot(&param.name))
        .unwrap_or(usize::MAX)
}

fn anonymous_parameter_slot(name: &str) -> Option<usize> {
    if name == "param" {
        return Some(1);
    }
    name.strip_prefix("param_")
        .and_then(|number| number.parse::<usize>().ok())
}

#[derive(Debug, Default)]
struct ParameterSlots {
    next_index: usize,
    named_slots: BTreeMap<String, usize>,
}

#[derive(Debug)]
struct ParameterSlot {
    key: String,
    index: usize,
}

impl ParameterSlots {
    fn key(&mut self, token: &Token) -> Option<String> {
        self.slot(token).map(|slot| slot.key)
    }

    fn slot(&mut self, token: &Token) -> Option<ParameterSlot> {
        match token {
            Token::ParamNamed { prefix, name } => {
                let sql_name = format!("{prefix}{name}");
                if !self.named_slots.contains_key(&sql_name) {
                    self.next_index += 1;
                    self.named_slots.insert(sql_name.clone(), self.next_index);
                }
                Some(ParameterSlot {
                    index: self.named_slots[&sql_name],
                    key: sql_name,
                })
            }
            Token::ParamNumbered { number } => {
                let index = numbered_parameter_index(number);
                self.next_index = self.next_index.max(index);
                Some(ParameterSlot {
                    key: anonymous_placeholder_key(index),
                    index,
                })
            }
            Token::ParamAnon => {
                self.next_index += 1;
                Some(ParameterSlot {
                    key: anonymous_placeholder_key(self.next_index),
                    index: self.next_index,
                })
            }
            _ => None,
        }
    }
}

fn parameter_inferences(
    sql: &str,
    schema: &Schema,
    temporal: &TemporalConfig,
) -> BTreeMap<String, ParameterInference> {
    let tokens = tokenize(sql);
    let schema = schema_with_ctes(&tokens, schema);
    let mut inferences = insert_parameter_inferences(&tokens, &schema);
    let table_refs = table_references(&tokens);
    for (key, inference) in temporal_suffix_parameter_inferences(&tokens, temporal) {
        inferences.entry(key).or_insert(inference);
    }
    for (key, inference) in sqlite_unixepoch_parameter_inferences(&tokens) {
        inferences.insert(key, inference);
    }

    for (key, inference) in cast_parameter_inferences(&tokens) {
        merge_cast_parameter_inference(&mut inferences, key, inference);
    }
    for (key, inference) in comparison_parameter_inferences(&tokens, &schema, &table_refs) {
        inferences.insert(key, inference);
    }
    for (key, inference) in numeric_literal_parameter_inferences(&tokens) {
        merge_numeric_literal_parameter_inference(&mut inferences, key, inference);
    }
    for (key, inference) in case_result_parameter_inferences(&tokens, &schema, &table_refs) {
        inferences.insert(key, inference);
    }
    for (key, inference) in in_list_parameter_inferences(&tokens, &schema, &table_refs) {
        inferences.insert(key, inference);
    }
    for (key, inference) in between_parameter_inferences(&tokens, &schema, &table_refs) {
        inferences.insert(key, inference);
    }
    for (key, inference) in limit_parameter_inferences(&tokens) {
        inferences.insert(key, inference);
    }
    for (key, inference) in update_set_parameter_inferences(&tokens, &schema, &table_refs) {
        inferences.insert(key, inference);
    }
    for (key, inference) in enclosing_cast_parameter_inferences(&tokens) {
        inferences.entry(key).or_insert(inference);
    }
    for key in null_guard_parameter_keys(&tokens) {
        inferences
            .entry(key)
            .and_modify(|inference| inference.nullable = true)
            .or_insert(ParameterInference {
                column_type: ValueType::String,
                nullable: true,
            });
    }
    inferences
}

fn validate_temporal_parameter_inferences(
    sql: &str,
    schema: &Schema,
    temporal: &TemporalConfig,
    path: &Path,
) -> Result<()> {
    if !temporal.strict_suffixes {
        return Ok(());
    }

    let tokens = tokenize(sql);
    let schema = schema_with_ctes(&tokens, schema);
    let table_refs = table_references(&tokens);
    let mut evidence = temporal_suffix_parameter_inferences(&tokens, temporal)
        .into_iter()
        .collect::<Vec<_>>();
    evidence.extend(comparison_parameter_evidence(&tokens, &schema, &table_refs));

    let mut temporal_types: BTreeMap<String, (String, &'static str)> = BTreeMap::new();
    for (key, inference) in evidence {
        let inferred_type: &'static str = match inference.column_type.storage() {
            ValueType::DbDate => "DbDate",
            ValueType::DbDateTime => "DbDateTime",
            _ => continue,
        };
        let logical_name = key.get(1..).unwrap_or(&key).to_ascii_lowercase();
        if let Some((first_key, first_type)) = temporal_types.get(&logical_name) {
            if *first_type != inferred_type {
                return Err(Error::ConflictingTemporalParameterTypes {
                    path: path.to_path_buf(),
                    parameter: first_key.clone(),
                    first: first_type,
                    second: inferred_type,
                });
            }
        } else {
            temporal_types.insert(logical_name, (key, inferred_type));
        }
    }

    Ok(())
}

fn merge_cast_parameter_inference(
    inferences: &mut BTreeMap<String, ParameterInference>,
    key: String,
    inference: ParameterInference,
) {
    let preserves_temporal_storage_type = inference.column_type == ValueType::String
        && inferences.get(&key).is_some_and(|existing| {
            matches!(
                existing.column_type,
                ValueType::DbDate | ValueType::DbDateTime
            )
        });
    if !preserves_temporal_storage_type {
        inferences.insert(key, inference);
    }
}

fn temporal_suffix_parameter_inferences(
    tokens: &[Token],
    temporal: &TemporalConfig,
) -> BTreeMap<String, ParameterInference> {
    if !temporal.strict_suffixes {
        return BTreeMap::new();
    }

    let mut inferences = BTreeMap::new();
    for token in tokens {
        let Token::ParamNamed { prefix, name } = token else {
            continue;
        };
        let normalized_name = name.to_ascii_lowercase();
        let column_type = if temporal
            .datetime_suffixes
            .iter()
            .any(|suffix| normalized_name.ends_with(&suffix.to_ascii_lowercase()))
        {
            Some(ValueType::DbDateTime)
        } else if temporal
            .date_suffixes
            .iter()
            .any(|suffix| normalized_name.ends_with(&suffix.to_ascii_lowercase()))
        {
            Some(ValueType::DbDate)
        } else {
            None
        };
        if let Some(column_type) = column_type {
            inferences.insert(
                format!("{prefix}{name}"),
                ParameterInference {
                    column_type,
                    nullable: false,
                },
            );
        }
    }
    inferences
}

fn sqlite_unixepoch_parameter_inferences(tokens: &[Token]) -> BTreeMap<String, ParameterInference> {
    let parameter_keys = parameter_keys_by_index(tokens);
    let mut inferences = BTreeMap::new();

    for index in 0..tokens.len() {
        if !token_is_word(&tokens[index], "DATETIME")
            || !matches!(tokens.get(index + 1), Some(Token::OpenParen))
            || !matches!(tokens.get(index + 3), Some(Token::Comma))
            || !matches!(
                tokens.get(index + 4),
                Some(Token::StringLit(modifier)) if modifier.eq_ignore_ascii_case("unixepoch")
            )
        {
            continue;
        }
        let Some(key) = parameter_keys.get(&(index + 2)) else {
            continue;
        };
        inferences.insert(
            key.clone(),
            ParameterInference {
                column_type: ValueType::I64,
                nullable: false,
            },
        );
    }

    inferences
}

fn merge_numeric_literal_parameter_inference(
    inferences: &mut BTreeMap<String, ParameterInference>,
    key: String,
    inference: ParameterInference,
) {
    match inferences.get(&key) {
        Some(existing) if existing.column_type == ValueType::String => {}
        _ => {
            inferences.insert(key, inference);
        }
    }
}

fn insert_parameter_inferences(
    tokens: &[Token],
    schema: &Schema,
) -> BTreeMap<String, ParameterInference> {
    let mut inferences = BTreeMap::new();
    let Some(into_index) = insert_or_replace_into_index(tokens) else {
        return inferences;
    };
    let Some(table) = tokens.get(into_index + 1).and_then(table_name_from_token) else {
        return inferences;
    };

    let (columns, after_target) = insert_target_columns(tokens, schema, table, into_index);

    let Some(values_index) = tokens
        .iter()
        .enumerate()
        .skip(after_target)
        .find_map(|(index, token)| token_is_word(token, "VALUES").then_some(index))
    else {
        return insert_select_parameter_inferences(tokens, schema, table, &columns, after_target);
    };
    let Some(Token::OpenParen) = tokens.get(values_index + 1) else {
        return inferences;
    };

    let mut slots = ParameterSlots::default();

    for value_tokens in values_rows(tokens, values_index + 1) {
        let values = split_top_level_commas(value_tokens);
        for (value, column) in values.into_iter().zip(&columns) {
            for token in value {
                let Some(key) = slots.key(token) else {
                    continue;
                };
                if let Some(schema_column) = schema.column(table, column) {
                    inferences.insert(
                        key,
                        ParameterInference {
                            column_type: schema_column.column_type.clone(),
                            nullable: schema_column.nullable || schema_column.rowid_alias,
                        },
                    );
                }
            }
        }
    }

    inferences
}

fn insert_select_parameter_inferences(
    tokens: &[Token],
    schema: &Schema,
    table: &str,
    columns: &[String],
    after_target: usize,
) -> BTreeMap<String, ParameterInference> {
    let mut inferences = BTreeMap::new();
    let Some(select_index) = top_level_keyword_from(tokens, "SELECT", after_target) else {
        return inferences;
    };
    let select_list_end =
        top_level_keyword_from(tokens, "FROM", select_index + 1).unwrap_or(tokens.len());
    let parameter_keys = parameter_keys_by_index(tokens);

    for ((start, end), column) in
        split_top_level_comma_ranges(tokens, select_index + 1, select_list_end)
            .into_iter()
            .zip(columns)
    {
        let Some(schema_column) = schema.column(table, column) else {
            continue;
        };
        for token_index in start..end {
            let Some(key) = parameter_keys.get(&token_index) else {
                continue;
            };
            inferences.insert(
                key.clone(),
                ParameterInference {
                    column_type: schema_column.column_type.clone(),
                    nullable: schema_column.nullable || schema_column.rowid_alias,
                },
            );
        }
    }

    inferences
}

fn top_level_keyword_from(tokens: &[Token], keyword: &str, start: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate().skip(start) {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Word(word) if depth == 0 && word.eq_ignore_ascii_case(keyword) => {
                return Some(index);
            }
            _ => {}
        }
    }
    None
}

fn split_top_level_comma_ranges(tokens: &[Token], start: usize, end: usize) -> Vec<(usize, usize)> {
    let mut ranges = Vec::new();
    let mut depth = 0usize;
    let mut expression_start = start;

    for (index, token) in tokens.iter().enumerate().take(end).skip(start) {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Comma if depth == 0 => {
                ranges.push((expression_start, index));
                expression_start = index + 1;
            }
            _ => {}
        }
    }

    if expression_start < end {
        ranges.push((expression_start, end));
    }
    ranges
}

fn insert_target_columns(
    tokens: &[Token],
    schema: &Schema,
    table: &str,
    into_index: usize,
) -> (Vec<String>, usize) {
    if matches!(tokens.get(into_index + 2), Some(Token::OpenParen)) {
        let (column_tokens, after_columns) = collect_balanced_parens(tokens, into_index + 2);
        let columns = split_top_level_commas(column_tokens)
            .into_iter()
            .filter_map(|tokens| tokens.first().and_then(identifier_from_token))
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        (columns, after_columns)
    } else {
        (schema.column_names_in_table_order(table), into_index + 2)
    }
}

fn values_rows(tokens: &[Token], mut index: usize) -> Vec<&[Token]> {
    let mut rows = Vec::new();
    while index < tokens.len() {
        if matches!(tokens.get(index), Some(Token::Comma)) {
            index += 1;
            continue;
        }
        if !matches!(tokens.get(index), Some(Token::OpenParen)) {
            break;
        }

        let (row, after_row) = collect_balanced_parens(tokens, index);
        rows.push(row);
        index = after_row;

        if !matches!(tokens.get(index), Some(Token::Comma)) {
            break;
        }
    }
    rows
}

fn insert_or_replace_into_index(tokens: &[Token]) -> Option<usize> {
    if let Some(insert_index) = top_level_keyword(tokens, "INSERT") {
        return insert_into_index(tokens, insert_index);
    }

    if let Some(replace_index) = top_level_keyword(tokens, "REPLACE")
        && tokens
            .get(replace_index + 1)
            .is_some_and(|token| token_is_word(token, "INTO"))
    {
        return Some(replace_index + 1);
    }

    None
}

fn insert_into_index(tokens: &[Token], insert_index: usize) -> Option<usize> {
    if tokens
        .get(insert_index + 1)
        .is_some_and(|token| token_is_word(token, "INTO"))
    {
        return Some(insert_index + 1);
    }

    let has_conflict_action = tokens
        .get(insert_index + 1)
        .is_some_and(|token| token_is_word(token, "OR"))
        && tokens.get(insert_index + 2).is_some_and(|token| {
            matches!(
                identifier_from_token(token).map(|word| word.to_ascii_uppercase()),
                Some(action)
                    if matches!(
                        action.as_str(),
                        "ABORT" | "FAIL" | "IGNORE" | "REPLACE" | "ROLLBACK"
                    )
            )
        });
    if has_conflict_action
        && tokens
            .get(insert_index + 3)
            .is_some_and(|token| token_is_word(token, "INTO"))
    {
        return Some(insert_index + 3);
    }

    None
}

/// One `CAST(<operand> AS <type>)`: the operand's token range (parentheses around a lone
/// operand stripped) and the cast's whole span, both as indexes into the statement's tokens.
struct CastSpan {
    declared_type: String,
    operand: std::ops::Range<usize>,
    inside: std::ops::Range<usize>,
}

fn cast_spans(tokens: &[Token]) -> Vec<CastSpan> {
    let mut spans = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        if !token_is_word(token, "CAST") || !matches!(tokens.get(index + 1), Some(Token::OpenParen))
        {
            continue;
        }
        let (inside, after_cast) = collect_balanced_parens(tokens, index + 1);
        let Some(as_index) = top_level_as_index(inside) else {
            continue;
        };
        let Some(declared_type) = cast_declared_type(inside, as_index) else {
            continue;
        };
        let mut start = index + 2;
        let mut end = index + 2 + as_index;
        while matches!(tokens.get(start), Some(Token::OpenParen))
            && collect_balanced_parens(tokens, start).1 == end
        {
            start += 1;
            end -= 1;
        }
        spans.push(CastSpan {
            declared_type,
            operand: start..end,
            inside: index + 2..after_cast.saturating_sub(1),
        });
    }
    spans
}

/// A cast types a parameter when the parameter is its direct operand, `CAST(@x AS T)`,
/// possibly through parentheses. A parameter nested deeper in the operand does not take the
/// cast's type here: it keeps whatever the other inference stages give it (a comparison, a
/// `datetime(@t, 'unixepoch')`, a literal), and a cast inside the operand is read in its own
/// right. Only a nested parameter that nothing else typed falls back to the nearest enclosing
/// cast (see `enclosing_cast_parameter_inferences`), which is a better guess than String.
fn cast_parameter_inferences(tokens: &[Token]) -> BTreeMap<String, ParameterInference> {
    let keys_by_index = parameter_keys_by_index(tokens);
    let mut inferences = BTreeMap::new();
    for span in cast_spans(tokens) {
        if span.operand.len() == 1
            && let Some(key) = keys_by_index.get(&span.operand.start)
        {
            inferences.insert(
                key.clone(),
                ParameterInference {
                    column_type: ValueType::from_sqlite_type(&span.declared_type),
                    nullable: false,
                },
            );
        }
    }
    inferences
}

/// The type of the nearest enclosing cast, for a parameter nested in a cast's expression.
/// It applies only to a parameter that no other stage typed, and it runs before the null-guard
/// pass so such a parameter can still be nullable. A fallback parameter takes the cast's type
/// rather than the default String; that guess is a decision, not an accident.
fn enclosing_cast_parameter_inferences(tokens: &[Token]) -> BTreeMap<String, ParameterInference> {
    let keys_by_index = parameter_keys_by_index(tokens);
    let mut inferences = BTreeMap::new();
    // Casts are listed outer before inner, so an inner cast's type replaces its outer one.
    for span in cast_spans(tokens) {
        for token_index in span.inside {
            if let Some(key) = keys_by_index.get(&token_index) {
                inferences.insert(
                    key.clone(),
                    ParameterInference {
                        column_type: ValueType::from_sqlite_type(&span.declared_type),
                        nullable: false,
                    },
                );
            }
        }
    }
    inferences
}

fn parameter_keys_by_index(tokens: &[Token]) -> BTreeMap<usize, String> {
    let mut keys = BTreeMap::new();
    let mut slots = ParameterSlots::default();
    for (index, token) in tokens.iter().enumerate() {
        if let Some(key) = slots.key(token) {
            keys.insert(index, key);
        }
    }
    keys
}

fn comparison_parameter_inferences(
    tokens: &[Token],
    schema: &Schema,
    table_refs: &BTreeMap<String, String>,
) -> BTreeMap<String, ParameterInference> {
    comparison_parameter_evidence(tokens, schema, table_refs)
        .into_iter()
        .collect()
}

fn comparison_parameter_evidence(
    tokens: &[Token],
    schema: &Schema,
    table_refs: &BTreeMap<String, String>,
) -> Vec<(String, ParameterInference)> {
    let mut evidence = Vec::new();
    let mut slots = ParameterSlots::default();
    let nullable_tables = BTreeSet::new();
    let expression_context = ExpressionContext {
        schema,
        table_refs,
        nullable_tables: &nullable_tables,
        non_null_columns: None,
    };

    for (index, token) in tokens.iter().enumerate() {
        let Some(key) = slots.key(token) else {
            continue;
        };

        let column_before = comparison_operator_before(tokens, index)
            .and_then(|column_end| comparison_column_ref_ending_at(tokens, column_end));
        let column_after = comparison_operator_after(tokens, index)
            .and_then(|column_start| comparison_column_ref_starting_at(tokens, column_start));
        let arithmetic_column = arithmetic_column_for_parameter(tokens, index);
        let expression_type_before = comparison_operator_before(tokens, index)
            .and_then(|expression_end| comparison_expression_ending_at(tokens, expression_end))
            .and_then(|expression| infer_expression_tokens(expression, &expression_context))
            .and_then(|inference| inference.column_type);

        let column_type = column_before
            .or(column_after)
            .or(arithmetic_column)
            .and_then(|column_ref| resolve_column_ref(schema, table_refs, &column_ref))
            .map(|schema_column| schema_column.column_type.clone())
            .or(expression_type_before);
        let Some(column_type) = column_type else {
            continue;
        };

        evidence.push((
            key,
            ParameterInference {
                column_type,
                nullable: false,
            },
        ));
    }

    evidence
}

fn comparison_expression_ending_at(tokens: &[Token], index: usize) -> Option<&[Token]> {
    if !matches!(tokens.get(index), Some(Token::CloseParen)) {
        return None;
    }
    let open_index = matching_open_paren(tokens, index)?;
    let function_index = open_index.checked_sub(1)?;
    identifier_from_token(tokens.get(function_index)?)?;
    Some(&tokens[function_index..=index])
}

fn numeric_literal_parameter_inferences(tokens: &[Token]) -> BTreeMap<String, ParameterInference> {
    let parameter_keys = parameter_keys_by_index(tokens);
    let mut inferences = BTreeMap::new();

    for (index, _) in tokens.iter().enumerate() {
        let Some(key) = parameter_keys.get(&index) else {
            continue;
        };
        let literal_after = comparison_operator_after(tokens, index).and_then(|literal_start| {
            numeric_literal_starting_at(tokens, literal_start).map(|column_type| {
                ParameterInference {
                    column_type,
                    nullable: false,
                }
            })
        });
        let literal_before = comparison_operator_before(tokens, index).and_then(|literal_end| {
            numeric_literal_ending_at(tokens, literal_end).map(|column_type| ParameterInference {
                column_type,
                nullable: false,
            })
        });

        if let Some(inference) = literal_after.or(literal_before) {
            inferences.insert(key.clone(), inference);
        }
    }

    inferences
}

fn numeric_literal_starting_at(tokens: &[Token], index: usize) -> Option<ValueType> {
    match tokens.get(index)? {
        Token::Number(number) => Some(number_value_type(number)),
        Token::Minus | Token::Plus => {
            let Token::Number(number) = tokens.get(index + 1)? else {
                return None;
            };
            Some(number_value_type(number))
        }
        _ => None,
    }
}

fn numeric_literal_ending_at(tokens: &[Token], index: usize) -> Option<ValueType> {
    let Token::Number(number) = tokens.get(index)? else {
        return None;
    };
    Some(number_value_type(number))
}

fn null_guard_parameter_keys(tokens: &[Token]) -> BTreeSet<String> {
    let parameter_keys = parameter_keys_by_index(tokens);
    let mut keys = BTreeSet::new();

    for (index, _) in tokens.iter().enumerate() {
        let Some(key) = parameter_keys.get(&index) else {
            continue;
        };
        if parameter_is_checked_against_null(tokens, index) {
            keys.insert(key.clone());
        }
    }

    keys
}

fn parameter_is_checked_against_null(tokens: &[Token], param_index: usize) -> bool {
    if tokens
        .get(param_index + 1)
        .is_some_and(|token| token_is_word(token, "IS"))
    {
        let value_index = if tokens
            .get(param_index + 2)
            .is_some_and(|token| token_is_word(token, "NOT"))
        {
            param_index + 3
        } else {
            param_index + 2
        };
        if tokens
            .get(value_index)
            .is_some_and(|token| token_is_word(token, "NULL"))
        {
            return true;
        }
    }

    if param_index >= 2
        && tokens
            .get(param_index - 1)
            .is_some_and(|token| token_is_word(token, "IS"))
        && tokens
            .get(param_index - 2)
            .is_some_and(|token| token_is_word(token, "NULL"))
    {
        return true;
    }

    param_index >= 3
        && tokens
            .get(param_index - 1)
            .is_some_and(|token| token_is_word(token, "NOT"))
        && tokens
            .get(param_index - 2)
            .is_some_and(|token| token_is_word(token, "IS"))
        && tokens
            .get(param_index - 3)
            .is_some_and(|token| token_is_word(token, "NULL"))
}

fn in_list_parameter_inferences(
    tokens: &[Token],
    schema: &Schema,
    table_refs: &BTreeMap<String, String>,
) -> BTreeMap<String, ParameterInference> {
    let parameter_keys = parameter_keys_by_index(tokens);
    let mut inferences = BTreeMap::new();

    for (index, token) in tokens.iter().enumerate() {
        if !token_is_word(token, "IN") {
            continue;
        }
        let Some(Token::OpenParen) = tokens.get(index + 1) else {
            continue;
        };
        let Some(column_ref) = in_list_column_ref(tokens, index) else {
            continue;
        };
        let Some(schema_column) = resolve_column_ref(schema, table_refs, &column_ref) else {
            continue;
        };
        let (inside, after_list) = collect_balanced_parens(tokens, index + 1);
        if inside
            .iter()
            .any(|token| token_is_word(token, "SELECT") || token_is_word(token, "WITH"))
        {
            continue;
        }

        for token_index in index + 2..after_list.saturating_sub(1) {
            let Some(key) = parameter_keys.get(&token_index) else {
                continue;
            };
            inferences.insert(
                key.clone(),
                ParameterInference {
                    column_type: schema_column.column_type.clone(),
                    nullable: false,
                },
            );
        }
    }

    inferences
}

fn in_list_column_ref(tokens: &[Token], in_index: usize) -> Option<ColumnRef> {
    if tokens
        .get(in_index.checked_sub(1)?)
        .is_some_and(|token| token_is_word(token, "NOT"))
    {
        return column_ref_ending_at(tokens, in_index.checked_sub(2)?);
    }
    column_ref_ending_at(tokens, in_index.checked_sub(1)?)
}

fn case_result_parameter_inferences(
    tokens: &[Token],
    schema: &Schema,
    table_refs: &BTreeMap<String, String>,
) -> BTreeMap<String, ParameterInference> {
    let parameter_keys = parameter_keys_by_index(tokens);
    let mut inferences = BTreeMap::new();
    let mut index = 0usize;

    while index < tokens.len() {
        if !token_is_word(&tokens[index], "CASE") {
            index += 1;
            continue;
        }
        let Some(end_index) = matching_case_end(tokens, index) else {
            index += 1;
            continue;
        };
        let Some(column_ref) = compared_column_for_case(tokens, index, end_index) else {
            index = end_index + 1;
            continue;
        };
        let Some(schema_column) = resolve_column_ref(schema, table_refs, &column_ref) else {
            index = end_index + 1;
            continue;
        };

        for token_index in case_result_parameter_indexes(tokens, index, end_index) {
            let Some(key) = parameter_keys.get(&token_index) else {
                continue;
            };
            inferences.insert(
                key.clone(),
                ParameterInference {
                    column_type: schema_column.column_type.clone(),
                    nullable: false,
                },
            );
        }

        index = end_index + 1;
    }

    inferences
}

fn compared_column_for_case(
    tokens: &[Token],
    case_index: usize,
    end_index: usize,
) -> Option<ColumnRef> {
    if tokens.get(end_index + 1).is_some_and(comparison_operator) {
        return comparison_column_ref_starting_at(tokens, end_index + 2);
    }
    if tokens
        .get(case_index.checked_sub(1)?)
        .is_some_and(comparison_operator)
    {
        return comparison_column_ref_ending_at(tokens, case_index.checked_sub(2)?);
    }
    None
}

fn case_result_parameter_indexes(
    tokens: &[Token],
    case_index: usize,
    end_index: usize,
) -> Vec<usize> {
    let mut indexes = Vec::new();
    let mut in_result = false;
    let mut paren_depth = 0usize;
    let mut nested_case_depth = 0usize;

    for (index, token) in tokens
        .iter()
        .enumerate()
        .take(end_index)
        .skip(case_index + 1)
    {
        match token {
            Token::OpenParen => paren_depth += 1,
            Token::CloseParen => paren_depth = paren_depth.saturating_sub(1),
            Token::Word(word) if paren_depth == 0 && word.eq_ignore_ascii_case("CASE") => {
                nested_case_depth += 1;
            }
            Token::Word(word)
                if paren_depth == 0
                    && nested_case_depth > 0
                    && word.eq_ignore_ascii_case("END") =>
            {
                nested_case_depth = nested_case_depth.saturating_sub(1);
            }
            Token::Word(word)
                if paren_depth == 0
                    && nested_case_depth == 0
                    && word.eq_ignore_ascii_case("WHEN") =>
            {
                in_result = false;
            }
            Token::Word(word)
                if paren_depth == 0
                    && nested_case_depth == 0
                    && (word.eq_ignore_ascii_case("THEN") || word.eq_ignore_ascii_case("ELSE")) =>
            {
                in_result = true;
            }
            Token::ParamAnon | Token::ParamNumbered { .. } | Token::ParamNamed { .. }
                if in_result =>
            {
                indexes.push(index);
            }
            _ => {}
        }
    }

    indexes
}

fn matching_case_end(tokens: &[Token], case_index: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate().skip(case_index) {
        if token_is_word(token, "CASE") {
            depth += 1;
        } else if token_is_word(token, "END") {
            depth = depth.checked_sub(1)?;
            if depth == 0 {
                return Some(index);
            }
        }
    }

    None
}

fn arithmetic_column_for_parameter(tokens: &[Token], param_index: usize) -> Option<ColumnRef> {
    if tokens
        .get(param_index.checked_sub(1)?)
        .is_some_and(arithmetic_operator)
    {
        return column_ref_ending_at(tokens, param_index.checked_sub(2)?);
    }

    if tokens.get(param_index + 1).is_some_and(arithmetic_operator) {
        return column_ref_starting_at(tokens, param_index + 2);
    }

    None
}

fn arithmetic_operator(token: &Token) -> bool {
    matches!(
        token,
        Token::Plus | Token::Minus | Token::Star | Token::Slash | Token::Percent
    )
}

fn limit_parameter_inferences(tokens: &[Token]) -> BTreeMap<String, ParameterInference> {
    let mut inferences = BTreeMap::new();
    let mut slots = ParameterSlots::default();

    for (index, token) in tokens.iter().enumerate() {
        let key = slots.key(token);
        if !tokens
            .get(index.saturating_sub(1))
            .is_some_and(|token| token_is_word(token, "LIMIT") || token_is_word(token, "OFFSET"))
        {
            continue;
        }
        if let Some(key) = key {
            inferences.insert(
                key,
                ParameterInference {
                    column_type: ValueType::I64,
                    nullable: false,
                },
            );
        }
    }

    inferences
}

fn between_parameter_inferences(
    tokens: &[Token],
    schema: &Schema,
    table_refs: &BTreeMap<String, String>,
) -> BTreeMap<String, ParameterInference> {
    let mut inferences = BTreeMap::new();
    let mut slots = ParameterSlots::default();

    for (index, token) in tokens.iter().enumerate() {
        let key = slots.key(token);
        let Some(key) = key else {
            continue;
        };

        let Some(column_ref) = between_column_for_parameter(tokens, index) else {
            continue;
        };
        let Some(schema_column) = resolve_column_ref(schema, table_refs, &column_ref) else {
            continue;
        };

        inferences.insert(
            key,
            ParameterInference {
                column_type: schema_column.column_type.clone(),
                nullable: false,
            },
        );
    }

    inferences
}

fn update_set_parameter_inferences(
    tokens: &[Token],
    schema: &Schema,
    table_refs: &BTreeMap<String, String>,
) -> BTreeMap<String, ParameterInference> {
    let mut inferences = BTreeMap::new();
    let Some(set_start) = top_level_keyword(tokens, "SET").map(|index| index + 1) else {
        return inferences;
    };
    let set_end = update_set_clause_end(tokens, set_start);
    let parameter_keys = parameter_keys_by_index(tokens);
    let mut assignment_start = set_start;
    let mut depth = 0usize;

    for index in set_start..=set_end {
        let token = tokens.get(index);
        match token {
            Some(Token::OpenParen) => depth += 1,
            Some(Token::CloseParen) => depth = depth.saturating_sub(1),
            Some(Token::Comma) if depth == 0 => {
                infer_update_assignment_parameters(
                    tokens,
                    assignment_start,
                    index,
                    schema,
                    table_refs,
                    &parameter_keys,
                    &mut inferences,
                );
                assignment_start = index + 1;
            }
            None if assignment_start < set_end => {
                infer_update_assignment_parameters(
                    tokens,
                    assignment_start,
                    set_end,
                    schema,
                    table_refs,
                    &parameter_keys,
                    &mut inferences,
                );
            }
            _ if index == set_end && assignment_start < set_end => {
                infer_update_assignment_parameters(
                    tokens,
                    assignment_start,
                    set_end,
                    schema,
                    table_refs,
                    &parameter_keys,
                    &mut inferences,
                );
            }
            _ => {}
        }
    }

    inferences
}

fn update_set_clause_end(tokens: &[Token], start: usize) -> usize {
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate().skip(start) {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Word(word)
                if depth == 0
                    && matches!(
                        word.to_ascii_uppercase().as_str(),
                        "FROM" | "WHERE" | "ORDER" | "LIMIT" | "RETURNING"
                    ) =>
            {
                return index;
            }
            _ => {}
        }
    }
    tokens.len()
}

fn infer_update_assignment_parameters(
    tokens: &[Token],
    start: usize,
    end: usize,
    schema: &Schema,
    table_refs: &BTreeMap<String, String>,
    parameter_keys: &BTreeMap<usize, String>,
    inferences: &mut BTreeMap<String, ParameterInference>,
) {
    let Some(eq_index) = top_level_eq_index(&tokens[start..end]).map(|index| start + index) else {
        return;
    };
    let Some(column_ref) = column_ref_ending_at(tokens, eq_index.saturating_sub(1)) else {
        return;
    };
    let Some(schema_column) = resolve_column_ref(schema, table_refs, &column_ref) else {
        return;
    };

    for token_index in eq_index + 1..end {
        let Some(key) = parameter_keys.get(&token_index) else {
            continue;
        };
        inferences.insert(
            key.clone(),
            ParameterInference {
                column_type: schema_column.column_type.clone(),
                nullable: schema_column.nullable,
            },
        );
    }
}

fn top_level_eq_index(tokens: &[Token]) -> Option<usize> {
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate() {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Eq if depth == 0 => return Some(index),
            _ => {}
        }
    }

    None
}

fn between_column_for_parameter(tokens: &[Token], param_index: usize) -> Option<ColumnRef> {
    for between_index in (0..param_index).rev() {
        if !token_is_word(&tokens[between_index], "BETWEEN") {
            continue;
        }
        if !parameter_is_inside_between_range(tokens, between_index, param_index) {
            continue;
        }
        let column_end = if between_index >= 2 && token_is_word(&tokens[between_index - 1], "NOT") {
            between_index - 2
        } else {
            between_index.checked_sub(1)?
        };
        return column_ref_ending_at(tokens, column_end);
    }

    None
}

fn parameter_is_inside_between_range(
    tokens: &[Token],
    between_index: usize,
    param_index: usize,
) -> bool {
    let mut depth = 0usize;
    let mut top_level_and_count = 0usize;

    for token in tokens.iter().take(param_index).skip(between_index + 1) {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            _ if depth > 0 => {}
            token if token_is_word(token, "AND") => {
                top_level_and_count += 1;
                if top_level_and_count > 1 {
                    return false;
                }
            }
            token if token_is_word(token, "OR") => return false,
            Token::Comma => return false,
            Token::Word(word)
                if matches!(
                    word.to_ascii_uppercase().as_str(),
                    "ORDER" | "GROUP" | "HAVING" | "LIMIT" | "OFFSET" | "UNION" | "RETURNING"
                ) =>
            {
                return false;
            }
            _ => {}
        }
    }

    true
}

fn collect_balanced_parens(tokens: &[Token], open_index: usize) -> (&[Token], usize) {
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate().skip(open_index) {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return (&tokens[open_index + 1..index], index + 1);
                }
            }
            _ => {}
        }
    }

    (&tokens[open_index + 1..], tokens.len())
}

fn comparison_operator_before(tokens: &[Token], param_index: usize) -> Option<usize> {
    let previous = tokens.get(param_index.checked_sub(1)?)?;
    if comparison_operator(previous) {
        return param_index.checked_sub(2);
    }
    if token_is_word(previous, "LIKE") {
        if tokens
            .get(param_index.checked_sub(2)?)
            .is_some_and(|token| token_is_word(token, "NOT"))
        {
            return param_index.checked_sub(3);
        }
        return param_index.checked_sub(2);
    }
    if token_is_word(previous, "NOT")
        && tokens
            .get(param_index.checked_sub(2)?)
            .is_some_and(|token| token_is_word(token, "IS"))
    {
        return param_index.checked_sub(3);
    }
    if token_is_word(previous, "IS") {
        return param_index.checked_sub(2);
    }
    None
}

fn comparison_operator_after(tokens: &[Token], param_index: usize) -> Option<usize> {
    let next = tokens.get(param_index + 1)?;
    if comparison_operator(next) {
        return Some(param_index + 2);
    }
    if token_is_word(next, "LIKE") {
        return Some(param_index + 2);
    }
    if token_is_word(next, "NOT")
        && tokens
            .get(param_index + 2)
            .is_some_and(|token| token_is_word(token, "LIKE"))
    {
        return Some(param_index + 3);
    }
    if token_is_word(next, "IS") {
        if tokens
            .get(param_index + 2)
            .is_some_and(|token| token_is_word(token, "NOT"))
        {
            return Some(param_index + 3);
        }
        return Some(param_index + 2);
    }
    None
}

fn comparison_operator(token: &Token) -> bool {
    matches!(
        token,
        Token::Eq | Token::Ne | Token::Lt | Token::Gt | Token::Le | Token::Ge
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ColumnRef {
    qualifier: Option<String>,
    column: String,
}

fn column_ref_ending_at(tokens: &[Token], index: usize) -> Option<ColumnRef> {
    let column = identifier_from_token(tokens.get(index)?)?;
    if index >= 2 && matches!(tokens.get(index - 1), Some(Token::Dot)) {
        let qualifier = identifier_from_token(tokens.get(index - 2)?)?;
        Some(ColumnRef {
            qualifier: Some(qualifier.to_string()),
            column: column.to_string(),
        })
    } else {
        Some(ColumnRef {
            qualifier: None,
            column: column.to_string(),
        })
    }
}

fn column_ref_starting_at(tokens: &[Token], index: usize) -> Option<ColumnRef> {
    let first = identifier_from_token(tokens.get(index)?)?;
    if matches!(tokens.get(index + 1), Some(Token::Dot)) {
        let column = identifier_from_token(tokens.get(index + 2)?)?;
        Some(ColumnRef {
            qualifier: Some(first.to_string()),
            column: column.to_string(),
        })
    } else {
        Some(ColumnRef {
            qualifier: None,
            column: first.to_string(),
        })
    }
}

fn comparison_column_ref_ending_at(tokens: &[Token], index: usize) -> Option<ColumnRef> {
    column_ref_ending_at(tokens, index).or_else(|| aggregate_column_ref_ending_at(tokens, index))
}

fn comparison_column_ref_starting_at(tokens: &[Token], index: usize) -> Option<ColumnRef> {
    column_ref_starting_at(tokens, index)
}

fn aggregate_column_ref_ending_at(tokens: &[Token], close_paren_index: usize) -> Option<ColumnRef> {
    if !matches!(tokens.get(close_paren_index), Some(Token::CloseParen)) {
        return None;
    }

    let open_paren_index = matching_open_paren(tokens, close_paren_index)?;
    let function_name = identifier_from_token(tokens.get(open_paren_index.checked_sub(1)?)?)?;
    if !matches!(
        function_name.to_ascii_uppercase().as_str(),
        "AVG" | "MAX" | "MIN" | "SUM" | "TOTAL"
    ) {
        return None;
    }

    let inside = &tokens[open_paren_index + 1..close_paren_index];
    let expressions = split_top_level_commas(inside);
    let [expression] = expressions.as_slice() else {
        return None;
    };
    match *expression {
        [Token::Word(_)] | [Token::QuotedId(_)] => column_ref_starting_at(expression, 0),
        [Token::Word(_), Token::Dot, Token::Word(_)]
        | [Token::Word(_), Token::Dot, Token::QuotedId(_)]
        | [Token::QuotedId(_), Token::Dot, Token::Word(_)]
        | [Token::QuotedId(_), Token::Dot, Token::QuotedId(_)] => {
            column_ref_starting_at(expression, 0)
        }
        _ => None,
    }
}

fn matching_open_paren(tokens: &[Token], close_paren_index: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate().take(close_paren_index + 1).rev() {
        match token {
            Token::CloseParen => depth += 1,
            Token::OpenParen => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(index);
                }
            }
            _ => {}
        }
    }

    None
}

fn resolve_column_ref<'a>(
    schema: &'a Schema,
    table_refs: &BTreeMap<String, String>,
    column_ref: &ColumnRef,
) -> Option<&'a SchemaColumn> {
    resolve_column_ref_with_table(schema, table_refs, column_ref).map(|(_, column)| column)
}

fn resolve_column_ref_with_table<'a>(
    schema: &'a Schema,
    table_refs: &BTreeMap<String, String>,
    column_ref: &ColumnRef,
) -> Option<(String, &'a SchemaColumn)> {
    if let Some(qualifier) = &column_ref.qualifier {
        return table_refs
            .get(&qualifier.to_ascii_lowercase())
            .and_then(|table| {
                schema
                    .column(table, &column_ref.column)
                    .map(|column| (table.clone(), column))
            });
    }

    table_refs
        .values()
        .filter_map(|table| {
            schema
                .column(table, &column_ref.column)
                .map(|column| (table.clone(), column))
        })
        .next()
}

fn table_references(tokens: &[Token]) -> BTreeMap<String, String> {
    let mut refs = crate::sqlite::parse::table_references(tokens);

    match crate::sqlite::parse::parse_statement(tokens) {
        crate::sqlite::parse::Statement::Insert(statement) => {
            add_table_binding_ref(&mut refs, &statement.target);
        }
        crate::sqlite::parse::Statement::Update(statement) => {
            add_table_binding_ref(&mut refs, &statement.target);
        }
        crate::sqlite::parse::Statement::Delete(statement) => {
            add_table_binding_ref(&mut refs, &statement.target);
        }
        _ => {}
    }

    refs
}

fn add_table_binding_ref(
    refs: &mut BTreeMap<String, String>,
    binding: &crate::sqlite::parse::TableBinding,
) {
    let key = binding
        .alias
        .as_deref()
        .unwrap_or(&binding.table.name)
        .to_ascii_lowercase();
    refs.insert(key, binding.table.name.to_ascii_lowercase());
}

fn result_columns(
    conn: &Connection,
    schema: &Schema,
    path: &std::path::Path,
    sql: &str,
    sqlite_sql: &str,
) -> Result<(Vec<Column>, ConnectionAccess)> {
    let stmt = conn
        .prepare(sqlite_sql)
        .map_err(|source| Error::PrepareSql {
            path: path.to_path_buf(),
            source,
        })?;
    let connection_access = statement_connection_access(sql, stmt.readonly());
    let mut seen = BTreeSet::new();
    let mut duplicate_names = BTreeSet::new();
    let mut seen_field_names = BTreeSet::new();
    let mut duplicate_field_names = BTreeSet::new();
    let mut columns = Vec::new();
    let metadata = stmt.columns_with_metadata();
    let nullable_tables = outer_join_nullable_tables(sql);
    let tokens = tokenize(sql);
    let schema = schema_with_ctes(&tokens, schema);
    let expression_inferences = select_expression_inferences(sql, &schema, &nullable_tables);

    for index in 0..stmt.column_count() {
        let name = metadata
            .get(index)
            .map(|column| column.name().to_string())
            .unwrap_or_else(|| format!("column_{index}"));
        if !seen.insert(name.clone()) {
            duplicate_names.insert(name.clone());
        }

        let mut field_name = clean_identifier(&name);
        if field_name.is_empty() {
            field_name = format!("column_{index}");
        }
        // Fields collide if Rust would spell them alike, on every target.
        let spelled = rust_identifier(&field_name);
        if !seen_field_names.insert(spelled.clone()) {
            duplicate_field_names.insert(spelled);
        }
        let schema_column = metadata
            .get(index)
            .and_then(|column| Some((column.table_name()?, column.origin_name()?)))
            .and_then(|(table, column)| schema.column(table, column));
        let expression_inference = expression_inferences
            .by_name
            .get(&name.to_ascii_lowercase())
            .or_else(|| {
                expression_inferences
                    .by_index
                    .get(index)
                    .and_then(Option::as_ref)
            });
        let column_type = schema_column
            .map(|column| column.column_type.clone())
            .or_else(|| expression_inference.and_then(|inference| inference.column_type.clone()))
            .unwrap_or_else(|| infer_column_type(&name));
        let table_nullable = metadata
            .get(index)
            .and_then(|column| column.table_name())
            .filter(|table| nullable_tables.contains(&table.to_ascii_lowercase()))
            .map(|_| true);
        let nullable = expression_inference
            .and_then(|inference| inference.nullable_override)
            .or(table_nullable)
            .or_else(|| expression_inference.and_then(|inference| inference.inferred_nullable))
            .or_else(|| schema_column.map(|column| column.nullable))
            .unwrap_or_else(|| infer_expression_nullability(&name));
        columns.push(Column {
            name,
            field_name,
            column_type,
            nullable,
        });
    }

    if !duplicate_names.is_empty() {
        return Err(Error::DuplicateColumns {
            path: path.to_path_buf(),
            columns: duplicate_names.into_iter().collect(),
        });
    }

    if !duplicate_field_names.is_empty() {
        return Err(Error::GeneratedColumnNameCollision {
            path: path.to_path_buf(),
            columns: duplicate_field_names.into_iter().collect(),
        });
    }

    Ok((columns, connection_access))
}

fn statement_connection_access(sql: &str, sqlite_readonly: bool) -> ConnectionAccess {
    let tokens = tokenize(sql);
    let pragma_optimize = matches!(
        (tokens.first(), tokens.get(1), tokens.get(2)),
        (
            Some(Token::Word(pragma)),
            Some(Token::Word(optimize)),
            None | Some(Token::Semicolon | Token::OpenParen | Token::Eq),
        ) if pragma.eq_ignore_ascii_case("pragma") && optimize.eq_ignore_ascii_case("optimize")
    );
    if pragma_optimize || !sqlite_readonly {
        ConnectionAccess::Mutation
    } else {
        ConnectionAccess::Read
    }
}

fn outer_join_nullable_tables(sql: &str) -> BTreeSet<String> {
    let tokens = tokenize(sql);
    outer_join_nullable_tables_for_tokens(&tokens)
}

fn outer_join_nullable_tables_for_tokens(tokens: &[Token]) -> BTreeSet<String> {
    let mut aliases = BTreeMap::new();
    let mut nullable_tables = BTreeSet::new();
    let mut joined_tables = BTreeSet::new();
    let mut index = 0;

    while index < tokens.len() {
        if token_is_word(&tokens[index], "FROM") {
            register_joined_table(tokens, index + 1, &mut aliases, &mut joined_tables);
            index += 1;
            continue;
        }

        if token_is_word(&tokens[index], "JOIN") {
            register_joined_table(tokens, index + 1, &mut aliases, &mut joined_tables);
            index += 1;
            continue;
        }

        if token_is_word(&tokens[index], "LEFT") {
            let mut join_index = index + 1;
            if tokens
                .get(join_index)
                .is_some_and(|token| token_is_word(token, "OUTER"))
            {
                join_index += 1;
            }

            if !tokens
                .get(join_index)
                .is_some_and(|token| token_is_word(token, "JOIN"))
            {
                index += 1;
                continue;
            }

            if let Some(table_name) =
                register_joined_table(tokens, join_index + 1, &mut aliases, &mut joined_tables)
            {
                nullable_tables.insert(table_name);
            }

            index = join_index + 1;
            continue;
        }

        if token_is_word(&tokens[index], "RIGHT") {
            let mut join_index = index + 1;
            if tokens
                .get(join_index)
                .is_some_and(|token| token_is_word(token, "OUTER"))
            {
                join_index += 1;
            }

            if !tokens
                .get(join_index)
                .is_some_and(|token| token_is_word(token, "JOIN"))
            {
                index += 1;
                continue;
            }

            nullable_tables.extend(joined_tables.iter().cloned());
            register_joined_table(tokens, join_index + 1, &mut aliases, &mut joined_tables);

            index = join_index + 1;
            continue;
        }

        if token_is_word(&tokens[index], "FULL") {
            let mut join_index = index + 1;
            if tokens
                .get(join_index)
                .is_some_and(|token| token_is_word(token, "OUTER"))
            {
                join_index += 1;
            }

            if !tokens
                .get(join_index)
                .is_some_and(|token| token_is_word(token, "JOIN"))
            {
                index += 1;
                continue;
            }

            nullable_tables.extend(joined_tables.iter().cloned());
            if let Some(table_name) =
                register_joined_table(tokens, join_index + 1, &mut aliases, &mut joined_tables)
            {
                nullable_tables.insert(table_name);
            }

            index = join_index + 1;
            continue;
        }

        index += 1;
    }

    for table in where_null_rejected_tables(tokens, &aliases) {
        nullable_tables.remove(&table);
    }

    nullable_tables
}

fn register_joined_table(
    tokens: &[Token],
    table_index: usize,
    aliases: &mut BTreeMap<String, String>,
    joined_tables: &mut BTreeSet<String>,
) -> Option<String> {
    let table_name = tokens
        .get(table_index)
        .and_then(table_name_from_token)?
        .to_ascii_lowercase();
    aliases.insert(table_name.clone(), table_name.clone());
    if let Some(alias) = table_alias_after_join(tokens, table_index + 1) {
        aliases.insert(alias.to_ascii_lowercase(), table_name.clone());
    }
    joined_tables.insert(table_name.clone());
    Some(table_name)
}

fn table_alias_after_join(tokens: &[Token], mut index: usize) -> Option<&str> {
    if tokens
        .get(index)
        .is_some_and(|token| token_is_word(token, "AS"))
    {
        index += 1;
    }

    let token = tokens.get(index)?;
    let alias = table_name_from_token(token)?;
    (!join_clause_boundary(alias)).then_some(alias)
}

fn join_clause_boundary(word: &str) -> bool {
    matches!(
        word.to_ascii_uppercase().as_str(),
        "ON" | "USING" | "JOIN" | "LEFT" | "RIGHT" | "INNER" | "CROSS" | "FULL" | "WHERE"
    )
}

fn where_null_rejected_tables(
    tokens: &[Token],
    aliases: &BTreeMap<String, String>,
) -> BTreeSet<String> {
    let Some(where_start) = top_level_keyword(tokens, "WHERE") else {
        return BTreeSet::new();
    };
    let where_end = top_level_clause_end(tokens, where_start + 1);
    let mut rejected = BTreeSet::new();
    let mut index = where_start + 1;

    while index < where_end {
        let Some((qualifier, next_index)) = qualified_column_at(tokens, index) else {
            index += 1;
            continue;
        };

        if null_rejecting_predicate_follows(tokens, next_index, where_end)
            && let Some(table) = aliases.get(&qualifier.to_ascii_lowercase())
        {
            rejected.insert(table.clone());
        }

        index = next_index;
    }

    rejected
}

fn top_level_keyword(tokens: &[Token], keyword: &str) -> Option<usize> {
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate() {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Word(word) if depth == 0 && word.eq_ignore_ascii_case(keyword) => {
                return Some(index);
            }
            _ => {}
        }
    }
    None
}

fn top_level_clause_end(tokens: &[Token], start: usize) -> usize {
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate().skip(start) {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Word(word)
                if depth == 0
                    && matches!(
                        word.to_ascii_uppercase().as_str(),
                        "GROUP"
                            | "HAVING"
                            | "ORDER"
                            | "LIMIT"
                            | "RETURNING"
                            | "UNION"
                            | "INTERSECT"
                            | "EXCEPT"
                    ) =>
            {
                return index;
            }
            _ => {}
        }
    }
    tokens.len()
}

fn qualified_column_at(tokens: &[Token], index: usize) -> Option<(&str, usize)> {
    match (
        tokens.get(index),
        tokens.get(index + 1),
        tokens.get(index + 2),
    ) {
        (Some(Token::Word(qualifier)), Some(Token::Dot), Some(Token::Word(_)))
        | (Some(Token::QuotedId(qualifier)), Some(Token::Dot), Some(Token::Word(_)))
        | (Some(Token::Word(qualifier)), Some(Token::Dot), Some(Token::QuotedId(_)))
        | (Some(Token::QuotedId(qualifier)), Some(Token::Dot), Some(Token::QuotedId(_))) => {
            Some((qualifier.as_str(), index + 3))
        }
        _ => None,
    }
}

fn null_rejecting_predicate_follows(tokens: &[Token], index: usize, end: usize) -> bool {
    match tokens.get(index) {
        Some(Token::Eq | Token::Ne | Token::Lt | Token::Gt | Token::Le | Token::Ge) => true,
        Some(Token::Word(word)) if word.eq_ignore_ascii_case("IS") => {
            tokens
                .get(index + 1)
                .is_some_and(|token| token_is_word(token, "NOT"))
                && tokens
                    .get(index + 2)
                    .is_some_and(|token| token_is_word(token, "NULL"))
                && index + 2 < end
        }
        _ => false,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ExpressionInference {
    column_type: Option<ValueType>,
    inferred_nullable: Option<bool>,
    nullable_override: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Alias {
    name: String,
    nullable_override: Option<bool>,
}

#[derive(Debug, Clone, Default)]
struct SelectExpressionInferences {
    by_name: BTreeMap<String, ExpressionInference>,
    by_index: Vec<Option<ExpressionInference>>,
}

fn select_expression_inferences(
    sql: &str,
    schema: &Schema,
    nullable_tables: &BTreeSet<String>,
) -> SelectExpressionInferences {
    let tokens = tokenize(sql);
    let arms = top_level_compound_arms(&tokens);
    if arms.len() == 1 {
        return select_expression_inferences_for_arm(arms[0], schema, nullable_tables);
    }

    let mut arm_inferences = arms.into_iter().map(|arm| {
        let nullable_tables = outer_join_nullable_tables_for_tokens(arm);
        select_expression_inferences_for_arm(arm, schema, &nullable_tables)
    });
    let mut inferences = arm_inferences.next().unwrap_or_default();
    for arm in arm_inferences {
        merge_compound_expression_inferences(&mut inferences, &arm);
    }
    inferences.by_name.clear();
    inferences
}

fn select_expression_inferences_for_arm(
    tokens: &[Token],
    schema: &Schema,
    nullable_tables: &BTreeSet<String>,
) -> SelectExpressionInferences {
    let Some(expression_list) =
        top_level_select_list(tokens).or_else(|| top_level_returning_list(tokens))
    else {
        return SelectExpressionInferences::default();
    };
    let expression_list = match expression_list.first() {
        Some(token) if token_is_word(token, "DISTINCT") || token_is_word(token, "ALL") => {
            &expression_list[1..]
        }
        _ => expression_list,
    };
    let schema = schema_with_derived_tables(tokens, schema);
    let table_refs = table_references_with_derived_tables(tokens);
    let non_null_columns = top_level_non_null_columns(tokens, &schema, &table_refs);
    let context = ExpressionContext {
        schema: &schema,
        table_refs: &table_refs,
        nullable_tables,
        non_null_columns: Some(&non_null_columns),
    };
    let mut inferences = SelectExpressionInferences::default();

    for expression in split_top_level_commas(expression_list) {
        let alias = expression_alias(expression);
        let expression = expression_without_alias(expression);
        let name = alias
            .as_ref()
            .map(|alias| alias.name.clone())
            .or_else(|| column_ref_from_expression(expression).map(|column_ref| column_ref.column));
        let expression_inference = infer_expression_tokens(expression, &context);
        let nullable_override = alias.and_then(|alias| alias.nullable_override);
        let inference = if expression_inference.is_some() || nullable_override.is_some() {
            let mut inference = expression_inference.unwrap_or(ExpressionInference {
                column_type: None,
                inferred_nullable: None,
                nullable_override: None,
            });
            inference.nullable_override = nullable_override;
            Some(inference)
        } else {
            None
        };

        if let (Some(name), Some(inference)) = (&name, &inference) {
            inferences
                .by_name
                .insert(name.to_ascii_lowercase(), inference.clone());
        }
        inferences.by_index.push(inference);
    }

    inferences
}

fn top_level_compound_arms(tokens: &[Token]) -> Vec<&[Token]> {
    let mut arms = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    let mut index = 0usize;

    while index < tokens.len() {
        match &tokens[index] {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Word(word)
                if depth == 0
                    && matches!(
                        word.to_ascii_uppercase().as_str(),
                        "UNION" | "INTERSECT" | "EXCEPT"
                    ) =>
            {
                arms.push(&tokens[start..index]);
                index += 1;
                if tokens
                    .get(index)
                    .is_some_and(|token| token_is_word(token, "ALL"))
                {
                    index += 1;
                }
                start = index;
                continue;
            }
            _ => {}
        }
        index += 1;
    }

    arms.push(&tokens[start..]);
    arms
}

fn merge_compound_expression_inferences(
    inferences: &mut SelectExpressionInferences,
    arm: &SelectExpressionInferences,
) {
    for index in 0..inferences.by_index.len() {
        let Some(existing) = inferences.by_index[index].as_mut() else {
            continue;
        };
        let arm_nullable = arm
            .by_index
            .get(index)
            .and_then(Option::as_ref)
            .and_then(|inference| inference.nullable_override.or(inference.inferred_nullable))
            .unwrap_or(true);
        let existing_nullable = existing
            .nullable_override
            .or(existing.inferred_nullable)
            .unwrap_or(true);
        existing.inferred_nullable = Some(existing_nullable || arm_nullable);
        existing.nullable_override = None;
    }
}

fn top_level_select_list(tokens: &[Token]) -> Option<&[Token]> {
    let mut depth = 0usize;
    let mut select_start = None;

    for (index, token) in tokens.iter().enumerate() {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Word(word) if depth == 0 && word.eq_ignore_ascii_case("SELECT") => {
                select_start = Some(index + 1);
            }
            Token::Word(word) if depth == 0 && word.eq_ignore_ascii_case("FROM") => {
                if let Some(start) = select_start {
                    return Some(&tokens[start..index]);
                }
            }
            _ => {}
        }
    }

    select_start.map(|start| &tokens[start..])
}

fn top_level_returning_list(tokens: &[Token]) -> Option<&[Token]> {
    let mut depth = 0usize;
    let mut returning_start = None;

    for (index, token) in tokens.iter().enumerate() {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Word(word) if depth == 0 && word.eq_ignore_ascii_case("RETURNING") => {
                returning_start = Some(index + 1);
            }
            Token::Semicolon if depth == 0 => {
                if let Some(start) = returning_start {
                    return Some(&tokens[start..index]);
                }
            }
            _ => {}
        }
    }

    returning_start.map(|start| &tokens[start..])
}

#[derive(Debug)]
struct ExpressionContext<'a> {
    schema: &'a Schema,
    table_refs: &'a BTreeMap<String, String>,
    nullable_tables: &'a BTreeSet<String>,
    non_null_columns: Option<&'a BTreeSet<(String, String)>>,
}

fn top_level_non_null_columns(
    tokens: &[Token],
    schema: &Schema,
    table_refs: &BTreeMap<String, String>,
) -> BTreeSet<(String, String)> {
    let Some(where_start) = top_level_keyword(tokens, "WHERE") else {
        return BTreeSet::new();
    };
    let where_end = top_level_clause_end(tokens, where_start + 1);
    let where_tokens = &tokens[where_start + 1..where_end];
    let mut depth = 0usize;
    for token in where_tokens {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            token if depth == 0 && token_is_word(token, "OR") => return BTreeSet::new(),
            _ => {}
        }
    }

    let mut columns = BTreeSet::new();
    let mut index = where_start + 1;
    let mut depth = 0usize;
    while index < where_end {
        match &tokens[index] {
            Token::OpenParen => {
                depth += 1;
                index += 1;
                continue;
            }
            Token::CloseParen => {
                depth = depth.saturating_sub(1);
                index += 1;
                continue;
            }
            _ if depth > 0 => {
                index += 1;
                continue;
            }
            _ => {}
        }

        let Some(column_ref) = column_ref_starting_at(tokens, index) else {
            index += 1;
            continue;
        };
        let after_column = if column_ref.qualifier.is_some() {
            index + 3
        } else {
            index + 1
        };
        let is_not_null = tokens
            .get(after_column)
            .is_some_and(|token| token_is_word(token, "IS"))
            && tokens
                .get(after_column + 1)
                .is_some_and(|token| token_is_word(token, "NOT"))
            && tokens
                .get(after_column + 2)
                .is_some_and(|token| token_is_word(token, "NULL"));
        if is_not_null
            && let Some((table, _)) = resolve_column_ref_with_table(schema, table_refs, &column_ref)
        {
            columns.insert((
                table.to_ascii_lowercase(),
                column_ref.column.to_ascii_lowercase(),
            ));
        }
        index = after_column;
    }

    columns
}

fn split_top_level_commas(tokens: &[Token]) -> Vec<&[Token]> {
    let mut expressions = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;

    for (index, token) in tokens.iter().enumerate() {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Comma if depth == 0 => {
                expressions.push(&tokens[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }

    if start < tokens.len() {
        expressions.push(&tokens[start..]);
    }

    expressions
}

fn expression_alias(tokens: &[Token]) -> Option<Alias> {
    let mut depth = 0usize;
    let mut alias = None;

    for (index, token) in tokens.iter().enumerate() {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Word(word) if depth == 0 && word.eq_ignore_ascii_case("AS") => {
                alias = tokens
                    .get(index + 1)
                    .and_then(identifier_from_token)
                    .map(|name| {
                        let nullable_override = match tokens.get(index + 2) {
                            Some(Token::NullOverride) => Some(false),
                            Some(Token::NullableOverride) => Some(true),
                            _ => None,
                        };
                        Alias {
                            name: name.to_string(),
                            nullable_override,
                        }
                    });
            }
            _ => {}
        }
    }

    alias
}

fn expression_without_alias(tokens: &[Token]) -> &[Token] {
    let mut depth = 0usize;

    for (index, token) in tokens.iter().enumerate() {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Word(word) if depth == 0 && word.eq_ignore_ascii_case("AS") => {
                return &tokens[..index];
            }
            _ => {}
        }
    }

    tokens
}

fn infer_expression_tokens(
    tokens: &[Token],
    context: &ExpressionContext<'_>,
) -> Option<ExpressionInference> {
    if let Some(inference) = infer_scalar_subquery_expression(tokens, context) {
        return Some(inference);
    }
    if let Some(inference) = infer_top_level_numeric_binary_expression(tokens, context) {
        return Some(inference);
    }
    if tokens
        .first()
        .is_some_and(|token| token_is_word(token, "CASE"))
    {
        return infer_case_expression(tokens, context);
    }
    if tokens
        .first()
        .is_some_and(|token| token_is_word(token, "CAST"))
    {
        return infer_cast_expression(tokens, context);
    }
    if let [Token::Minus | Token::Plus, Token::Number(number)] = tokens {
        return Some(ExpressionInference {
            column_type: Some(number_value_type(number)),
            inferred_nullable: Some(false),
            nullable_override: None,
        });
    }
    if let Some(Token::Number(number)) = tokens.first() {
        return Some(ExpressionInference {
            column_type: Some(number_value_type(number)),
            inferred_nullable: Some(false),
            nullable_override: None,
        });
    }
    if matches!(tokens.first(), Some(Token::StringLit(_))) {
        return Some(ExpressionInference {
            column_type: Some(ValueType::String),
            inferred_nullable: Some(false),
            nullable_override: None,
        });
    }
    if let Some((table, schema_column)) = infer_column_ref_expression(tokens, context) {
        let column = column_ref_from_expression(tokens)?;
        let proven_non_null = context.non_null_columns.is_some_and(|columns| {
            columns.contains(&(
                table.to_ascii_lowercase(),
                column.column.to_ascii_lowercase(),
            ))
        });
        return Some(ExpressionInference {
            column_type: Some(schema_column.column_type.clone()),
            inferred_nullable: Some(
                !proven_non_null
                    && (schema_column.nullable || context.nullable_tables.contains(&table)),
            ),
            nullable_override: None,
        });
    }

    let function_name = match (tokens.first(), tokens.get(1)) {
        (Some(Token::Word(name)), Some(Token::OpenParen)) => name,
        _ => return None,
    };
    let function_name = function_name.to_ascii_lowercase();

    match function_name.as_str() {
        "row_number" | "rank" | "dense_rank" | "ntile" => Some(ExpressionInference {
            column_type: Some(ValueType::I64),
            inferred_nullable: Some(false),
            nullable_override: None,
        }),
        "count" => Some(ExpressionInference {
            column_type: Some(ValueType::I64),
            inferred_nullable: Some(false),
            nullable_override: None,
        }),
        "exists" => Some(ExpressionInference {
            column_type: Some(ValueType::I64),
            inferred_nullable: Some(false),
            nullable_override: None,
        }),
        "sum" => infer_sum_expression(tokens, context),
        "avg" => Some(ExpressionInference {
            column_type: Some(ValueType::F64),
            inferred_nullable: Some(true),
            nullable_override: None,
        }),
        "total" => Some(ExpressionInference {
            column_type: Some(ValueType::F64),
            inferred_nullable: Some(false),
            nullable_override: None,
        }),
        "max" | "min" => infer_min_max_expression(tokens, context),
        "coalesce" => infer_coalesce_expression(tokens, context),
        _ => None,
    }
}

fn infer_scalar_subquery_expression(
    tokens: &[Token],
    context: &ExpressionContext<'_>,
) -> Option<ExpressionInference> {
    if !matches!(tokens.first(), Some(Token::OpenParen)) {
        return None;
    }

    let (inside, after_inside) = collect_balanced_parens(tokens, 0);
    if after_inside != tokens.len()
        || !inside
            .iter()
            .any(|token| token_is_word(token, "SELECT") || token_is_word(token, "WITH"))
    {
        return None;
    }

    let select_list = first_select_list(inside)?;
    let selected_expression = split_top_level_commas(select_list).into_iter().next()?;
    let selected_expression = expression_without_alias(selected_expression);
    let schema = schema_with_ctes(inside, context.schema);
    let schema = schema_with_derived_tables(inside, &schema);
    let table_refs = table_references_with_derived_tables(inside);
    let nullable_tables = BTreeSet::new();
    let inner_context = ExpressionContext {
        schema: &schema,
        table_refs: &table_refs,
        nullable_tables: &nullable_tables,
        non_null_columns: None,
    };
    let mut inference = infer_expression_tokens(selected_expression, &inner_context).unwrap_or(
        ExpressionInference {
            column_type: None,
            inferred_nullable: None,
            nullable_override: None,
        },
    );
    inference.inferred_nullable = Some(true);
    inference.nullable_override = None;

    Some(inference)
}

fn infer_top_level_numeric_binary_expression(
    tokens: &[Token],
    context: &ExpressionContext<'_>,
) -> Option<ExpressionInference> {
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate() {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Plus | Token::Minus if depth == 0 && index > 0 => {
                let left = infer_expression_tokens(&tokens[..index], context)?;
                let right = infer_expression_tokens(&tokens[index + 1..], context)?;
                let column_type = common_numeric_type(left.column_type?, right.column_type?)?;
                return Some(ExpressionInference {
                    column_type: Some(column_type),
                    inferred_nullable: Some(
                        left.inferred_nullable.unwrap_or(true)
                            || right.inferred_nullable.unwrap_or(true),
                    ),
                    nullable_override: None,
                });
            }
            _ => {}
        }
    }
    None
}

fn common_numeric_type(left: ValueType, right: ValueType) -> Option<ValueType> {
    match (left, right) {
        (ValueType::F64, ValueType::I64)
        | (ValueType::I64, ValueType::F64)
        | (ValueType::F64, ValueType::F64) => Some(ValueType::F64),
        (ValueType::I64, ValueType::I64) => Some(ValueType::I64),
        _ => None,
    }
}

/// SUM over integers is an integer, and over anything else a real. It is NULL
/// when no row has a value. A column type sums as its storage, since a sum of
/// branded values is not itself one of them.
fn infer_sum_expression(
    tokens: &[Token],
    context: &ExpressionContext<'_>,
) -> Option<ExpressionInference> {
    let (inside, _) = collect_balanced_parens(tokens, 1);
    let args = split_top_level_commas(inside);
    let [arg] = args.as_slice() else {
        return None;
    };
    let arg = match arg.first() {
        Some(token) if token_is_word(token, "DISTINCT") || token_is_word(token, "ALL") => &arg[1..],
        _ => *arg,
    };
    let integer = infer_expression_tokens(arg, context)
        .and_then(|inference| inference.column_type)
        .is_some_and(|column_type| column_type.storage() == &ValueType::I64);
    Some(ExpressionInference {
        column_type: Some(if integer {
            ValueType::I64
        } else {
            ValueType::F64
        }),
        inferred_nullable: Some(true),
        nullable_override: None,
    })
}

fn infer_coalesce_expression(
    tokens: &[Token],
    context: &ExpressionContext<'_>,
) -> Option<ExpressionInference> {
    let (inside, _) = collect_balanced_parens(tokens, 1);
    let mut column_type = None;
    let mut nullable = true;

    for arg in split_top_level_commas(inside) {
        let Some(inference) = infer_expression_tokens(arg, context) else {
            continue;
        };
        if column_type.is_none() {
            column_type = inference.column_type;
        }
        if inference.inferred_nullable == Some(false) {
            nullable = false;
        }
    }

    Some(ExpressionInference {
        column_type: Some(column_type.unwrap_or(ValueType::String)),
        inferred_nullable: Some(nullable),
        nullable_override: None,
    })
}

fn infer_min_max_expression(
    tokens: &[Token],
    context: &ExpressionContext<'_>,
) -> Option<ExpressionInference> {
    let (inside, _) = collect_balanced_parens(tokens, 1);
    let args = split_top_level_commas(inside);
    let [arg] = args.as_slice() else {
        return None;
    };
    let mut inference = infer_expression_tokens(arg, context)?;
    inference.inferred_nullable = Some(true);
    Some(inference)
}

fn infer_cast_expression(
    tokens: &[Token],
    context: &ExpressionContext<'_>,
) -> Option<ExpressionInference> {
    if !matches!(tokens.get(1), Some(Token::OpenParen)) {
        return None;
    }
    let (inside, _) = collect_balanced_parens(tokens, 1);
    let as_index = top_level_as_index(inside)?;
    let declared_type = cast_declared_type(inside, as_index)?;
    let nullable = infer_expression_tokens(&inside[..as_index], context)
        .and_then(|inference| inference.inferred_nullable)
        .unwrap_or(true);

    Some(ExpressionInference {
        column_type: Some(ValueType::from_sqlite_type(&declared_type)),
        inferred_nullable: Some(nullable),
        nullable_override: None,
    })
}

fn cast_declared_type(tokens: &[Token], as_index: usize) -> Option<String> {
    let parts = tokens
        .iter()
        .skip(as_index + 1)
        .map_while(identifier_from_token)
        .collect::<Vec<_>>();
    (!parts.is_empty()).then(|| parts.join(" "))
}

fn top_level_as_index(tokens: &[Token]) -> Option<usize> {
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate() {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            Token::Word(word) if depth == 0 && word.eq_ignore_ascii_case("AS") => {
                return Some(index);
            }
            _ => {}
        }
    }
    None
}

fn infer_case_expression(
    tokens: &[Token],
    context: &ExpressionContext<'_>,
) -> Option<ExpressionInference> {
    let mut branch_types = Vec::new();
    let mut nullable = false;
    let mut has_else = false;
    let mut index = 1usize;

    while index < tokens.len() {
        if token_is_word(&tokens[index], "THEN") {
            let start = index + 1;
            let end = case_branch_end(tokens, start);
            let branch = infer_case_branch(&tokens[start..end], context);
            nullable |= branch.nullable;
            if let Some(column_type) = branch.column_type {
                branch_types.push(column_type);
            }
            index = end;
        } else if token_is_word(&tokens[index], "ELSE") {
            has_else = true;
            let start = index + 1;
            let end = case_branch_end(tokens, start);
            let branch = infer_case_branch(&tokens[start..end], context);
            nullable |= branch.nullable;
            if let Some(column_type) = branch.column_type {
                branch_types.push(column_type);
            }
            index = end;
        } else {
            index += 1;
        }
    }

    if !has_else {
        nullable = true;
    }

    let case_type = common_case_branch_type(branch_types)?;
    nullable |= case_type.mixed;
    Some(ExpressionInference {
        column_type: Some(case_type.column_type),
        inferred_nullable: Some(nullable),
        nullable_override: None,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CaseBranch {
    column_type: Option<ValueType>,
    nullable: bool,
}

fn case_branch_end(tokens: &[Token], start: usize) -> usize {
    let mut paren_depth = 0usize;
    let mut nested_case_depth = 0usize;

    for (index, token) in tokens.iter().enumerate().skip(start) {
        match token {
            Token::OpenParen => paren_depth += 1,
            Token::CloseParen => paren_depth = paren_depth.saturating_sub(1),
            Token::Word(word) if paren_depth == 0 && word.eq_ignore_ascii_case("CASE") => {
                nested_case_depth += 1;
            }
            Token::Word(word) if paren_depth == 0 && word.eq_ignore_ascii_case("END") => {
                if nested_case_depth == 0 {
                    return index;
                }
                nested_case_depth -= 1;
            }
            Token::Word(word)
                if paren_depth == 0
                    && nested_case_depth == 0
                    && (word.eq_ignore_ascii_case("WHEN") || word.eq_ignore_ascii_case("ELSE")) =>
            {
                return index;
            }
            _ => {}
        }
    }

    tokens.len()
}

fn infer_case_branch(tokens: &[Token], context: &ExpressionContext<'_>) -> CaseBranch {
    match tokens.first() {
        Some(Token::Number(number)) => CaseBranch {
            column_type: Some(number_value_type(number)),
            nullable: false,
        },
        Some(Token::StringLit(_)) => CaseBranch {
            column_type: Some(ValueType::String),
            nullable: false,
        },
        Some(Token::Word(word)) if word.eq_ignore_ascii_case("NULL") => CaseBranch {
            column_type: None,
            nullable: true,
        },
        Some(Token::Word(word)) if word.eq_ignore_ascii_case("CASE") => CaseBranch {
            column_type: Some(ValueType::String),
            nullable: true,
        },
        _ => infer_column_ref_case_branch(tokens, context).unwrap_or(CaseBranch {
            column_type: None,
            nullable: true,
        }),
    }
}

fn infer_column_ref_case_branch(
    tokens: &[Token],
    context: &ExpressionContext<'_>,
) -> Option<CaseBranch> {
    let (table, schema_column) = infer_column_ref_expression(tokens, context)?;
    let column = column_ref_from_expression(tokens)?;
    let proven_non_null = context.non_null_columns.is_some_and(|columns| {
        columns.contains(&(
            table.to_ascii_lowercase(),
            column.column.to_ascii_lowercase(),
        ))
    });

    Some(CaseBranch {
        column_type: Some(schema_column.column_type.clone()),
        nullable: !proven_non_null
            && (schema_column.nullable || context.nullable_tables.contains(&table)),
    })
}

fn infer_column_ref_expression<'a>(
    tokens: &[Token],
    context: &ExpressionContext<'a>,
) -> Option<(String, &'a SchemaColumn)> {
    let column_ref = column_ref_from_expression(tokens)?;
    resolve_column_ref_with_table(context.schema, context.table_refs, &column_ref)
}

fn column_ref_from_expression(tokens: &[Token]) -> Option<ColumnRef> {
    match tokens {
        [Token::Word(_)] | [Token::QuotedId(_)] => column_ref_starting_at(tokens, 0),
        [Token::Word(_), Token::Dot, Token::Word(_)]
        | [Token::Word(_), Token::Dot, Token::QuotedId(_)]
        | [Token::QuotedId(_), Token::Dot, Token::Word(_)]
        | [Token::QuotedId(_), Token::Dot, Token::QuotedId(_)] => column_ref_starting_at(tokens, 0),
        _ => None,
    }
}

fn number_value_type(number: &str) -> ValueType {
    if number.contains('.') || number.contains('e') {
        ValueType::F64
    } else {
        ValueType::I64
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CaseType {
    column_type: ValueType,
    mixed: bool,
}

fn common_case_branch_type(branch_types: Vec<ValueType>) -> Option<CaseType> {
    let Some(first) = branch_types.first().cloned() else {
        return Some(CaseType {
            column_type: ValueType::String,
            mixed: false,
        });
    };
    if let Some(set) = branch_types
        .iter()
        .find(|kind| matches!(kind, ValueType::ValueSet(_)))
        && branch_types
            .iter()
            .all(|kind| kind == set || *kind == ValueType::String)
    {
        return Some(CaseType {
            column_type: set.clone(),
            mixed: false,
        });
    }
    if branch_types.iter().all(|column_type| column_type == &first) {
        Some(CaseType {
            column_type: first,
            mixed: false,
        })
    } else {
        Some(CaseType {
            column_type: ValueType::String,
            mixed: true,
        })
    }
}

/// Removes the `!` and `?` nullability overrides Marmot reads from result
/// aliases, leaving the SQL SQLite executes.
pub fn strip_nullability_overrides(sql: &str) -> String {
    let tokens = tokenize_spans(sql);
    if !tokens.iter().any(is_nullability_override) {
        return sql.to_string();
    }

    let mut stripped = String::with_capacity(sql.len());
    let mut copied_until = 0usize;
    for token in tokens.iter().filter(|token| is_nullability_override(token)) {
        stripped.push_str(&sql[copied_until..token.start]);
        copied_until = token.end;
    }
    stripped.push_str(&sql[copied_until..]);
    stripped
}

fn is_nullability_override(token: &SpannedToken) -> bool {
    matches!(token.token, Token::NullOverride | Token::NullableOverride)
}

fn token_is_word(token: &Token, expected: &str) -> bool {
    matches!(token, Token::Word(text) if text.eq_ignore_ascii_case(expected))
}

fn from_sequence_boundary(token: &Token) -> bool {
    matches!(token, Token::Semicolon)
        || matches!(
            identifier_from_token(token).map(|word| word.to_ascii_uppercase()),
            Some(word)
                if matches!(
                    word.as_str(),
                    "WHERE"
                        | "GROUP"
                        | "HAVING"
                        | "ORDER"
                        | "LIMIT"
                        | "OFFSET"
                        | "UNION"
                        | "INTERSECT"
                        | "EXCEPT"
                )
        )
}

fn join_keyword(token: &Token) -> bool {
    matches!(
        identifier_from_token(token).map(|word| word.to_ascii_uppercase()),
        Some(word)
            if matches!(
                word.as_str(),
                "JOIN" | "LEFT" | "RIGHT" | "INNER" | "OUTER" | "CROSS" | "NATURAL" | "FULL"
            )
    )
}

fn alias_stop_word(word: &str) -> bool {
    matches!(
        word.to_ascii_uppercase().as_str(),
        "ON" | "USING"
            | "WHERE"
            | "GROUP"
            | "HAVING"
            | "ORDER"
            | "LIMIT"
            | "OFFSET"
            | "UNION"
            | "INTERSECT"
            | "EXCEPT"
            | "JOIN"
            | "LEFT"
            | "RIGHT"
            | "INNER"
            | "OUTER"
            | "CROSS"
            | "NATURAL"
            | "FULL"
    )
}

fn identifier_from_token(token: &Token) -> Option<&str> {
    match token {
        Token::Word(name) | Token::QuotedId(name) => Some(name.as_str()),
        _ => None,
    }
}

fn table_name_from_token(token: &Token) -> Option<&str> {
    identifier_from_token(token)
}

fn infer_column_type(name: &str) -> ValueType {
    let normalized = name.trim().to_ascii_lowercase();
    if normalized == "id"
        || normalized.ends_with("_id")
        || normalized == "counter"
        || normalized.contains("count(")
    {
        return ValueType::I64;
    }
    if normalized.contains("sum(") || normalized.contains("avg(") {
        return ValueType::F64;
    }
    ValueType::Value
}

fn infer_expression_nullability(name: &str) -> bool {
    let normalized = name.trim().to_ascii_lowercase();
    !(normalized.contains("count(") || normalized.contains("coalesce("))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Target;
    use std::fs;
    use std::path::Path;
    use tempfile::tempdir;

    #[test]
    fn declared_app_scalar_functions_are_available_only_for_analysis_preparation() {
        let conn = Connection::open_in_memory().unwrap();
        let path = Path::new("marmot_init.sql");
        assert!(conn.prepare("select search_fold('ÉQUIPE')").is_err());

        register_analysis_functions(&conn, path, "-- marmot: scalar search_fold 1\n").unwrap();
        conn.prepare("select search_fold('ÉQUIPE')").unwrap();
        assert!(
            conn.query_row("select search_fold('ÉQUIPE')", [], |row| row
                .get::<_, Option<String>>(0))
                .is_err()
        );
        assert!(matches!(
            register_analysis_functions(&conn, path, "-- marmot: scalar invalid-name 1\n"),
            Err(Error::InvalidAnalysisFunction { line: 1, .. })
        ));
    }

    #[test]
    fn deterministic_analysis_scalar_prepares_indexed_schema_without_values() {
        let conn = Connection::open_in_memory().unwrap();
        let path = Path::new("marmot_init.sql");
        register_analysis_functions(
            &conn,
            path,
            "-- marmot: scalar identity_key 1 deterministic\n",
        )
        .unwrap();
        conn.execute_batch(
            "create table spellings(email text);
            create index spelling_identity on spellings(identity_key(email));",
        )
        .unwrap();
        conn.prepare("select email from spellings where identity_key(email)=?1")
            .unwrap();
        for query in [
            "select identity_key('member@example.test')",
            "select identity_key(NULL)",
        ] {
            let error = conn
                .query_row(query, [], |row| row.get::<_, Option<String>>(0))
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("analysis-only scalar cannot execute")
            );
        }
        assert!(
            conn.execute("insert into spellings values('member@example.test')", [])
                .is_err()
        );
        assert_eq!(
            conn.query_row("select count(*) from spellings", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }

    #[test]
    fn deterministic_analysis_scalar_rejects_unknown_or_extra_declaration_options() {
        let conn = Connection::open_in_memory().unwrap();
        for declaration in [
            "identity_key 1 stable",
            "identity_key 1 deterministic extra",
            "identity_key 128 deterministic",
            "identity_key -1 deterministic",
        ] {
            assert!(
                matches!(
                    register_analysis_functions(
                        &conn,
                        Path::new("init.sql"),
                        &format!("-- marmot: scalar {declaration}\n")
                    ),
                    Err(Error::InvalidAnalysisFunction { line: 1, .. })
                ),
                "{declaration}"
            );
        }
    }

    fn write_sql_file(module_path: &Path, file_name: &str, sql: impl AsRef<str>) {
        fs::create_dir_all(module_path.parent().unwrap()).unwrap();
        fs::write(module_path.with_extension("rs"), "").unwrap();
        let companion = module_path.with_extension("sql");
        let existing = fs::read_to_string(&companion).unwrap_or_default();
        let separator = if existing.trim().is_empty() {
            ""
        } else {
            "\n\n"
        };
        let function_name = file_name.trim_end_matches(".sql");
        fs::write(
            companion,
            format!(
                "{existing}{separator}-- func: {function_name}\n{}",
                sql.as_ref()
            ),
        )
        .unwrap();
    }

    #[test]
    fn scalar_cardinality_defaults_to_many_and_requires_one_result_column() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("cardinality.sqlite3");
        Connection::open(&database)
            .unwrap()
            .execute("create table items (id integer, label text)", [])
            .unwrap();
        let source_root = dir.path().join("src");
        fs::create_dir_all(&source_root).unwrap();
        fs::write(source_root.join("items.rs"), "").unwrap();
        let config = Config {
            database,
            source_root: source_root.clone(),
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        };
        use crate::model::ScalarCardinality;
        for (sql, expected) in [
            ("select id from items", Some(ScalarCardinality::Many)),
            (
                "-- cardinality: one\nselect id from items",
                Some(ScalarCardinality::One),
            ),
            (
                "-- cardinality: both\nselect id from items",
                Some(ScalarCardinality::Both),
            ),
            (
                "-- cardinality: one\ninsert into items (id) values (@id) returning id",
                Some(ScalarCardinality::One),
            ),
            ("-- cardinality: one\nselect id, label from items", None),
            ("-- cardinality: one\nupdate items set label = @label", None),
        ] {
            fs::write(
                source_root.join("items.sql"),
                format!("-- func: query\n{sql}"),
            )
            .unwrap();
            let result = analyze_project(&config);
            if let Some(expected) = expected {
                assert_eq!(result.unwrap().queries[0].scalar_cardinality, expected);
            } else {
                assert!(
                    matches!(
                        result,
                        Err(Error::InvalidSqlBlock {
                            reason: crate::sqlite::blocks::SqlBlockError::InvalidCardinality { .. },
                            ..
                        })
                    ),
                    "{sql}: {result:?}"
                );
            }
        }
    }

    #[test]
    fn prepared_batches_require_a_parameterized_plain_mutation() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("batch.sqlite3");
        Connection::open(&database)
            .unwrap()
            .execute("create table items (id integer)", [])
            .unwrap();
        let source_root = dir.path().join("src");
        fs::create_dir_all(&source_root).unwrap();
        fs::write(source_root.join("items.rs"), "").unwrap();
        let config = Config {
            database,
            source_root: source_root.clone(),
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        };
        for (sql, valid) in [
            ("insert into items values (@id)", true),
            ("select @id", false),
            ("insert into items values (1)", false),
            ("insert into items values (@id) returning id", false),
        ] {
            fs::write(
                source_root.join("items.sql"),
                format!("-- func: insert_item\n-- batch\n{sql}"),
            )
            .unwrap();
            let result = analyze_project(&config);
            if valid {
                assert!(result.unwrap().queries[0].emit_batch);
            } else {
                assert!(
                    matches!(
                        result,
                        Err(Error::InvalidSqlBlock {
                            reason: crate::sqlite::blocks::SqlBlockError::InvalidBatch { .. },
                            ..
                        })
                    ),
                    "{sql}: {result:?}"
                );
            }
        }
    }

    fn analyze_single_query(schema_sql: &str, query_sql: &str) -> Vec<Parameter> {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(schema_sql).unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("queries");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(&module_dir, "query.sql", query_sql);

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        project.queries[0].parameters.clone()
    }

    #[test]
    fn pragma_optimize_is_a_mutation_even_when_sqlite_reports_it_readonly() {
        assert_eq!(
            statement_connection_access("PRAGMA optimize", true),
            ConnectionAccess::Mutation
        );
        assert_eq!(
            statement_connection_access("pragma optimize(0xffff)", true),
            ConnectionAccess::Mutation
        );
        assert_eq!(
            statement_connection_access("PRAGMA optimize=0x10002", true),
            ConnectionAccess::Mutation
        );
    }

    #[test]
    fn owner_relative_output_keeps_other_owners_unchanged() {
        let dir = tempdir().unwrap();
        let database = std::path::PathBuf::from(format!(
            "file:marmot-owner-{}?mode=memory&cache=shared",
            dir.path().file_name().unwrap().to_string_lossy()
        ));
        let keeper = Connection::open(&database).unwrap();
        keeper
            .execute_batch("create table resources (id integer primary key);")
            .unwrap();
        let app = dir.path().join("app/src");
        let feature = dir.path().join("feature/src");
        write_sql_file(
            &app.join("pages/settings/resources/index"),
            "list_resources.sql",
            "select id from resources",
        );
        write_sql_file(
            &feature.join("reorder/update"),
            "resource_ids.sql",
            "select id from resources",
        );
        let config = |source: &std::path::Path| Config {
            database: database.clone(),
            source_root: source.to_path_buf(),
            output: source.join("generated/sql"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        };
        let app_config = config(&app);
        crate::emit_project(&app_config, &analyze_project(&app_config).unwrap()).unwrap();
        let app_binding = app.join("pages/settings/resources/index.generated.rs");
        let app_bytes = fs::read(&app_binding).unwrap();
        let app_mtime = fs::metadata(&app_binding).unwrap().modified().unwrap();
        let feature_config = config(&feature);
        let project = analyze_project(&feature_config).unwrap();
        assert_eq!(project.queries.len(), 1);
        assert_eq!(project.queries[0].module_name, "reorder/update");
        crate::emit_project(&feature_config, &project).unwrap();
        let binding = feature.join("reorder/update.generated.rs");
        assert!(fs::read_to_string(&binding).unwrap().contains("pub fn"));
        let mtime = fs::metadata(&binding).unwrap().modified().unwrap();
        crate::emit_project(&feature_config, &analyze_project(&feature_config).unwrap()).unwrap();
        assert_eq!(fs::metadata(&binding).unwrap().modified().unwrap(), mtime);
        assert_eq!(fs::read(&app_binding).unwrap(), app_bytes);
        assert_eq!(
            fs::metadata(&app_binding).unwrap().modified().unwrap(),
            app_mtime
        );
        assert!(!feature.join("pages").exists());
    }

    #[test]
    fn feature_companions_use_the_declared_view_owner() {
        let dir = tempdir().unwrap();
        let database = std::path::PathBuf::from(format!(
            "file:marmot-views-{}?mode=memory&cache=shared",
            dir.path().file_name().unwrap().to_string_lossy()
        ));
        let keeper = Connection::open(&database).unwrap();
        keeper
            .execute_batch(
                "create table resources (id integer primary key, position integer not null);",
            )
            .unwrap();
        let schema = dir.path().join("app/src");
        fs::create_dir_all(schema.join("db_views")).unwrap();
        fs::write(
            schema.join("db_views/view_resource_order.sql"),
            "create view view_resource_order (id, position) as select id, position from resources;",
        )
        .unwrap();
        write_sql_file(&schema.join("unused"), "app_only.sql", "select 99");
        let feature = dir.path().join("feature/src");
        write_sql_file(
            &feature.join("reorder"),
            "resource_ids.sql",
            "select id from view_resource_order",
        );
        let file = crate::FileConfig::from_toml_str(&format!(
            "[tools.marmot]\nview_source_root = {:?}\n",
            schema.to_string_lossy()
        ))
        .unwrap();
        let config = Config {
            database: database.clone(),
            source_root: feature.clone(),
            output: feature.join("generated/sql"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        };
        let project =
            analyze_project_with_sources(&config, None, file.view_source_root.as_deref().unwrap())
                .unwrap();
        assert_eq!(project.queries.len(), 1);
        assert_eq!(project.queries[0].name, "resource_ids");
        assert_eq!(project.queries[0].columns[0].name, "id");
        assert!(
            views::audit_database(&database, &schema)
                .unwrap()
                .database_only
                .is_empty()
        );
        assert_eq!(
            views::audit_database(&database, &feature)
                .unwrap()
                .database_only,
            ["view_resource_order"]
        );
        assert!(views::discover(&feature).unwrap().is_empty());
        let missing = dir.path().join("missing-owner");
        assert!(
            matches!(analyze_project_with_sources(&config, None, &missing),
            Err(Error::View { source: views::ViewError::SourcePathIsNotDirectory { path } }) if path == missing)
        );
    }

    #[test]
    fn analyzes_queries_through_declared_views_conservatively() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "CREATE TABLE users (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                score INTEGER NOT NULL
             );
             CREATE TABLE score_entries (
                user_id INTEGER NOT NULL REFERENCES users(id),
                amount INTEGER NOT NULL
             );",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let view_root = source_root.join("db_views");
        fs::create_dir_all(&view_root).unwrap();
        fs::write(
            view_root.join("view_user_scores.sql"),
            "CREATE VIEW view_user_scores (id, name, score_plus_one, score_cast) AS\n\
             SELECT id, name, score + 1, CAST(score + 1 AS INTEGER) FROM users;",
        )
        .unwrap();
        fs::write(
            view_root.join("view_score_summary.sql"),
            "CREATE VIEW view_score_summary (name, total_raw, total_cast) AS\n\
             SELECT users.name, SUM(score_entries.amount),
                    CAST(SUM(score_entries.amount) AS INTEGER)\n\
             FROM users\n\
             LEFT JOIN score_entries ON score_entries.user_id = users.id\n\
             GROUP BY users.id;",
        )
        .unwrap();
        fs::write(
            view_root.join("view_nested_score_summary.sql"),
            "CREATE VIEW view_nested_score_summary (name, total_cast) AS\n\
             SELECT name, total_cast FROM view_score_summary;",
        )
        .unwrap();
        let module_path = source_root.join("scores");
        write_sql_file(
            &module_path,
            "list.sql",
            "SELECT id, name, score_plus_one, score_cast FROM view_user_scores",
        );
        write_sql_file(
            &module_path,
            "summaries.sql",
            "SELECT summary.name, summary.total_raw, nested.total_cast\n\
             FROM view_score_summary AS summary\n\
             JOIN view_nested_score_summary AS nested ON nested.name = summary.name",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();
        let columns = &project.queries[0].columns;

        assert_eq!(columns[0].column_type, ValueType::I64);
        assert_eq!(columns[1].column_type, ValueType::String);
        assert_eq!(columns[2].column_type, ValueType::Value);
        assert_eq!(columns[3].column_type, ValueType::I64);
        assert!(columns.iter().all(|column| column.nullable));

        let summary_columns = &project.queries[1].columns;
        assert_eq!(summary_columns[0].column_type, ValueType::String);
        assert_eq!(summary_columns[1].column_type, ValueType::Value);
        assert_eq!(summary_columns[2].column_type, ValueType::I64);
        assert!(summary_columns.iter().all(|column| column.nullable));
    }

    #[test]
    fn extracts_unique_named_parameters_in_encounter_order() {
        let params = parameters(
            "where org_id = @org_id or parent_id = @org_id and x = @x",
            &Schema::default(),
        );
        let names = params
            .into_iter()
            .map(|param| (param.name, param.sql_names))
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            [
                ("org_id".to_string(), vec!["@org_id".to_string()]),
                ("x".to_string(), vec!["@x".to_string()])
            ]
        );
    }

    #[test]
    fn extracts_mixed_named_parameter_prefixes_as_one_argument_per_name() {
        let params = parameters(
            "where user_id = @user_id and created_at >= :since and name like $pattern or id = :user_id",
            &Schema::default(),
        );
        let names = params
            .into_iter()
            .map(|param| (param.name, param.sql_names))
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            [
                (
                    "user_id".to_string(),
                    vec!["@user_id".to_string(), ":user_id".to_string()]
                ),
                ("since".to_string(), vec![":since".to_string()]),
                ("pattern".to_string(), vec!["$pattern".to_string()])
            ]
        );
    }

    #[test]
    fn infers_dollar_named_parameter_types_from_where_columns() {
        let params = analyze_single_query(
            "create table users (id integer primary key, name text not null);",
            "select id, name from users where id = $id and name = $name",
        );

        assert_eq!(
            params,
            [
                Parameter {
                    name: "id".to_string(),
                    sql_names: vec!["$id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Parameter {
                    name: "name".to_string(),
                    sql_names: vec!["$name".to_string()],
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn ignores_named_parameter_tokens_inside_strings_identifiers_and_comments() {
        let params = parameters(
            r#"
            select '@not_param', ":also_not_param", id
            from users
            where name = @name -- @comment_param
              and bio = 'literal :still_not_param'
              and note = /* $block_param */ $note
            "#,
            &Schema::default(),
        );
        let names = params
            .into_iter()
            .map(|param| param.name)
            .collect::<Vec<_>>();

        assert_eq!(names, ["name", "note"]);
    }

    #[test]
    fn extracts_anonymous_parameters_in_encounter_order() {
        let params = parameters("where name = ? and age > ?", &Schema::default());
        let names = params
            .into_iter()
            .map(|param| (param.name, param.sql_names))
            .collect::<Vec<_>>();

        assert_eq!(
            names,
            [
                ("param".to_string(), vec![]),
                ("param_2".to_string(), vec![])
            ]
        );
    }

    #[test]
    fn deduplicates_anonymous_and_numbered_parameters_that_share_a_sqlite_slot() {
        let params = parameters("where id = ? and parent_id = ?1", &Schema::default());
        let names = params
            .into_iter()
            .map(|param| (param.name, param.sql_names))
            .collect::<Vec<_>>();

        assert_eq!(names, [("param".to_string(), vec!["?1".to_string()])]);
    }

    #[test]
    fn deduplicates_named_and_numbered_parameters_that_share_a_sqlite_slot() {
        let params = parameters("where name = @param and id = ?1", &Schema::default());
        let names = params
            .into_iter()
            .map(|param| (param.name, param.sql_names))
            .collect::<Vec<_>>();

        assert_eq!(names, [("param".to_string(), vec!["@param".to_string()])]);
    }

    #[test]
    fn deduplicates_numbered_parameters_that_reference_later_named_slots() {
        let params = parameters(
            "where id = ?1 and name = @name and nickname = ?2",
            &Schema::default(),
        );
        let names = params
            .into_iter()
            .map(|param| (param.name, param.sql_names))
            .collect::<Vec<_>>();

        assert_eq!(
            names,
            [
                ("param".to_string(), vec!["?1".to_string()]),
                ("name".to_string(), vec!["@name".to_string()]),
            ]
        );
    }

    #[test]
    fn infers_common_integer_columns() {
        assert_eq!(infer_column_type("id"), ValueType::I64);
        assert_eq!(infer_column_type("count(*)"), ValueType::I64);
        assert_eq!(infer_column_type("coalesce(sum(id), 0)"), ValueType::F64);
        assert_eq!(infer_column_type("sum(id)"), ValueType::F64);
        assert_eq!(infer_column_type("name"), ValueType::Value);
    }

    #[test]
    fn analyzes_result_column_types_from_sqlite_schema() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table items (
                id integer primary key,
                org_id integer not null,
                name text not null,
                description text,
                active boolean not null,
                price real,
                payload blob
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("items");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_items.sql",
            "
            select id, org_id, name, description, active, price, payload
            from items
            where org_id = @org_id
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let columns = &project.queries[0].columns;
        let facts = columns
            .iter()
            .map(|column| {
                (
                    column.field_name.as_str(),
                    column.column_type.clone(),
                    column.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("id", ValueType::I64, false),
                ("org_id", ValueType::I64, false),
                ("name", ValueType::String, false),
                ("description", ValueType::String, true),
                ("active", ValueType::Bool, false),
                ("price", ValueType::F64, true),
                ("payload", ValueType::Bytes, true),
            ]
        );
    }

    #[test]
    fn named_boolean_constraints_supply_integer_column_semantics() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table items (
                id integer primary key,
                enabled integer not null
                    constraint boolean check (enabled in (0, 1)),
                featured integer
                    constraint boolean check (featured in (0, 1)),
                winner_side integer check (winner_side in (0, 1))
            ) strict;
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("items");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_items.sql",
            "
            select enabled, featured, winner_side
            from items
            where enabled = @enabled and featured is @featured
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0]
                .columns
                .iter()
                .map(|column| (column.column_type.clone(), column.nullable))
                .collect::<Vec<_>>(),
            [
                (ValueType::Bool, false),
                (ValueType::Bool, true),
                (ValueType::I64, true),
            ]
        );
        assert_eq!(
            project.queries[0]
                .parameters
                .iter()
                .map(|parameter| (parameter.column_type.clone(), parameter.nullable))
                .collect::<Vec<_>>(),
            [(ValueType::Bool, false), (ValueType::Bool, false)]
        );
    }

    #[test]
    fn named_boolean_constraint_does_not_depend_on_strict_tables() {
        for suffix in ["", " strict"] {
            let sql = format!(
                "
                create table items (
                    \"active flag\" int
                        constraint boolean check (\"active flag\" in (0, 1))
                ){suffix}
                "
            );
            let columns = named_boolean_columns(
                "items",
                &sql,
                &BTreeMap::from([("active flag".to_string(), "INT".to_string())]),
            )
            .unwrap();

            assert_eq!(columns, BTreeSet::from(["active flag".to_string()]));
        }
    }

    #[test]
    fn rejects_named_boolean_constraint_without_canonical_check() {
        let error = named_boolean_columns(
            "items",
            "
            create table items (
                active integer constraint boolean check (active in (0, 2))
            )
            ",
            &BTreeMap::from([("active".to_string(), "INTEGER".to_string())]),
        )
        .unwrap_err();

        assert_eq!(
            error.to_string(),
            "invalid boolean constraint on items.active: expected CHECK (active IN (0, 1)) for the named boolean constraint"
        );
    }

    #[test]
    fn rejects_named_boolean_constraint_on_non_integer_column() {
        let error = named_boolean_columns(
            "items",
            "
            create table items (
                active text constraint boolean check (active in (0, 1))
            )
            ",
            &BTreeMap::from([("active".to_string(), "TEXT".to_string())]),
        )
        .unwrap_err();

        assert_eq!(
            error.to_string(),
            "invalid boolean constraint on items.active: the column must be declared as INT or INTEGER, got \"TEXT\""
        );
    }

    #[test]
    fn rejects_table_level_boolean_marker() {
        let error = named_boolean_columns(
            "items",
            "
            create table items (
                active integer,
                constraint boolean check (active in (0, 1))
            )
            ",
            &BTreeMap::from([("active".to_string(), "INTEGER".to_string())]),
        )
        .unwrap_err();

        assert_eq!(
            error.to_string(),
            "invalid boolean constraint on items.<table>: the boolean marker must be attached to a column"
        );
    }

    #[test]
    fn infers_anonymous_parameter_types_from_where_columns() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null,
                age integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_users.sql",
            "select id from users where name = ? and age > ?",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                    param.sql_names.clone(),
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("param", ValueType::String, false, vec![]),
                ("param_2", ValueType::I64, false, vec![]),
            ]
        );
    }

    #[test]
    fn infers_parameter_type_from_indexed_non_first_column() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                username text not null,
                email text not null,
                age integer not null
            );
            create index users_email_idx on users(email);
            insert into users (id, username, email, age)
            values (1, 'alice', 'alice@example.com', 30);
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_users.sql",
            "select id, username, email, age from users where email = ?",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn infers_numbered_parameter_types_by_sqlite_index() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                parent_id integer,
                name text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_users.sql",
            "select id from users where id = ?1 or parent_id = ?1 or name = ?2",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                    param.sql_names.clone(),
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("param", ValueType::I64, false, vec!["?1".to_string()]),
                ("param_2", ValueType::String, false, vec!["?2".to_string()]),
            ]
        );
    }

    #[test]
    fn infers_mixed_numbered_and_anonymous_parameters_by_sqlite_slot() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_users.sql",
            "select id from users where id = ?1 and name = ?",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                    param.sql_names.clone(),
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("param", ValueType::I64, false, vec!["?1".to_string()]),
                ("param_2", ValueType::String, false, vec![]),
            ]
        );
    }

    #[test]
    fn infers_update_set_and_where_parameter_types_without_spaces() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table users (id integer primary key, name text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "update_user.sql",
            "update users set name=? where id=?",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("param", ValueType::String, false),
                ("param_2", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn infers_update_parameters_inside_coalesce_assignments() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table participants (
                id integer primary key,
                gender text,
                birthdate text,
                updated_at integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("participants");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "update_participant.sql",
            "
            update participants
            set gender = coalesce(@gender, gender),
                birthdate = coalesce(@birthdate, birthdate),
                updated_at = @updated_at
            where id = @id
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("gender", ValueType::String, true),
                ("birthdate", ValueType::String, true),
                ("updated_at", ValueType::I64, false),
                ("id", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn update_with_nested_function_assignment_keeps_where_parameter_inference() {
        let params = analyze_single_query(
            "create table t (id integer primary key, name text not null);",
            "update t set name = lower(trim(name)) where id = ?",
        );

        assert_eq!(
            params,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn update_table_name_containing_set_does_not_confuse_set_clause_parsing() {
        let params = analyze_single_query(
            "create table asset (id integer primary key, value real not null);",
            "update asset set value = ? where id = ?",
        );

        assert_eq!(
            params,
            [
                Parameter {
                    name: "param".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::F64,
                    nullable: false,
                },
                Parameter {
                    name: "param_2".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn mixed_case_logical_operator_keeps_parameter_inference() {
        let params = analyze_single_query(
            "
            create table users (
                id integer primary key,
                name text not null,
                age integer not null
            );
            ",
            "select id from users where name = ? And age > ?",
        );

        assert_eq!(
            params,
            [
                Parameter {
                    name: "param".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "param_2".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn update_string_literals_do_not_split_where_clause() {
        let params = analyze_single_query(
            "create table t (id integer primary key, name text not null);",
            "update t set name = 'hello WHERE world' where id = ?",
        );

        assert_eq!(
            params,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn update_with_eq_subquery_infers_set_and_nested_where_parameters() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table waitlist_registrations (
                id integer primary key,
                item_id integer not null,
                account_id integer not null,
                org_id integer not null,
                claimed_at integer,
                updated_at integer not null,
                approved_at integer,
                cancelled_at integer
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("waitlist");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "claim_registration.sql",
            "
            update waitlist_registrations
            set claimed_at = @claimed_at, updated_at = @updated_at
            where id = (
                select wr.id
                from waitlist_registrations wr
                where wr.item_id = @item_id
                  and wr.account_id = @account_id
                  and wr.org_id = @org_id
                  and wr.approved_at is not null
                  and wr.claimed_at is null
                  and wr.cancelled_at is null
                order by wr.approved_at asc
                limit 1
            )
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("claimed_at", ValueType::I64, true),
                ("updated_at", ValueType::I64, false),
                ("item_id", ValueType::I64, false),
                ("account_id", ValueType::I64, false),
                ("org_id", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn read_parameter_against_nullable_column_is_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table tasks (
                id integer primary key,
                account_id integer
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("tasks");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_tasks.sql",
            "select id from tasks where account_id = @account_id",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "account_id".to_string(),
                sql_names: vec!["@account_id".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn read_parameter_with_is_operator_uses_column_type_and_is_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table standings (
                id integer primary key,
                season integer
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("standings");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_standings.sql",
            "select id from standings where season is @season",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "season".to_string(),
                sql_names: vec!["@season".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn read_parameter_with_is_not_operator_uses_column_type_and_is_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table standings (
                id integer primary key,
                season text
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("standings");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_standings.sql",
            "select id from standings where season is not @season",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "season".to_string(),
                sql_names: vec!["@season".to_string()],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn null_guard_read_parameters_are_nullable() {
        for (file_name, sql, expected_name, expected_type) in [
            (
                "prefix_null_guard.sql",
                "select id from tasks where (@account_id is null or account_id = @account_id)",
                "account_id",
                ValueType::I64,
            ),
            (
                "suffix_null_guard.sql",
                "select id from tasks where account_id = @account_id or @account_id is null",
                "account_id",
                ValueType::I64,
            ),
            (
                "not_null_guard.sql",
                "select id from tasks where @account_id is not null and account_id = @account_id",
                "account_id",
                ValueType::I64,
            ),
            (
                "range_null_guard.sql",
                "select id from tasks where @from_date is null or created_at >= @from_date",
                "from_date",
                ValueType::I64,
            ),
            (
                "string_null_guard.sql",
                "select id from tasks where @status is null or status = @status",
                "status",
                ValueType::String,
            ),
        ] {
            let dir = tempdir().unwrap();
            let database = dir.path().join("app.sqlite3");
            let conn = Connection::open(&database).unwrap();
            conn.execute_batch(
                "
                create table tasks (
                    id integer primary key,
                    account_id integer not null,
                    created_at integer not null,
                    status text not null
                );
                ",
            )
            .unwrap();
            drop(conn);

            let source_root = dir.path().join("src");
            let module_dir = source_root.join("tasks");
            fs::create_dir_all(&module_dir).unwrap();
            write_sql_file(&module_dir, file_name, sql);

            let project = analyze_project(&Config {
                database,
                source_root,
                output: dir.path().join("generated"),
                target: Target::Rust,
                check: false,
                temporal: Default::default(),
            })
            .unwrap();

            assert_eq!(
                project.queries[0].parameters,
                [Parameter {
                    name: expected_name.to_string(),
                    sql_names: vec![format!("@{expected_name}")],
                    column_type: expected_type,
                    nullable: true,
                }],
                "{file_name}"
            );
        }
    }

    #[test]
    fn delete_where_read_parameter_against_nullable_column_is_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table tasks (
                id integer primary key,
                account_id integer
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("tasks");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "delete_tasks.sql",
            "delete from tasks where account_id = @account_id",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "account_id".to_string(),
                sql_names: vec!["@account_id".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn update_write_nullable_column_but_read_parameter_is_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table tasks (
                id integer primary key,
                account_id integer,
                deleted_at integer
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("tasks");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "soft_delete_tasks.sql",
            "
            update tasks
            set deleted_at = @deleted_at
            where account_id = @account_id
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [
                Parameter {
                    name: "deleted_at".to_string(),
                    sql_names: vec!["@deleted_at".to_string()],
                    column_type: ValueType::I64,
                    nullable: true,
                },
                Parameter {
                    name: "account_id".to_string(),
                    sql_names: vec!["@account_id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn read_parameter_inside_select_list_subquery_resolves_column_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table feature_requests (
                id integer primary key
            );
            create table feature_request_votes (
                id integer primary key,
                feature_request_id integer not null,
                org_id integer
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("feature_requests");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_feature_requests.sql",
            "
            select (
                select count(*)
                from feature_request_votes frv
                where frv.org_id = @org_id
            ) as vote_count
            from feature_requests
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "org_id".to_string(),
                sql_names: vec!["@org_id".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn correlated_select_list_subquery_parameters_resolve_column_types() {
        let parameters = analyze_single_query(
            "
            create table feature_requests (
                id integer primary key
            );
            create table feature_request_votes (
                id integer primary key,
                feature_request_id integer not null,
                org_id integer not null
            );
            ",
            "
            select
                fr.id,
                cast((
                    select count(*)
                    from feature_request_votes frv
                    where frv.feature_request_id = fr.id
                      and frv.org_id = @org_id
                ) as integer) as has_voted
            from feature_requests fr
            where fr.id = @id
            ",
        );

        assert_eq!(
            parameters,
            [
                Parameter {
                    name: "org_id".to_string(),
                    sql_names: vec!["@org_id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Parameter {
                    name: "id".to_string(),
                    sql_names: vec!["@id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn derived_table_subquery_parameters_resolve_column_types() {
        let parameters = analyze_single_query(
            "
            create table participants (
                id integer primary key,
                org_id integer not null
            );
            ",
            "
            select count(*) from (
                select id from participants p where p.org_id = @org_id
            )
            ",
        );

        assert_eq!(
            parameters,
            [Parameter {
                name: "org_id".to_string(),
                sql_names: vec!["@org_id".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn derived_table_exists_parameters_resolve_names_and_types() {
        let parameters = analyze_single_query(
            "
            create table participants (
                id integer primary key,
                name text not null
            );
            create table participant_orgs (
                participant_id integer not null,
                org_id integer not null
            );
            ",
            "
            select count(*) from (
                select distinct p.id
                from participants p
                where exists (
                    select 1
                    from participant_orgs po
                    where po.participant_id = p.id
                      and po.org_id = @org_id
                )
                and cast(@search as text) = ''
            )
            ",
        );

        assert_eq!(
            parameters,
            [
                Parameter {
                    name: "org_id".to_string(),
                    sql_names: vec!["@org_id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Parameter {
                    name: "search".to_string(),
                    sql_names: vec!["@search".to_string()],
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn count_wrapper_preserves_real_world_parameter_names() {
        let parameters = analyze_single_query(
            "
            create table participants (
                id integer primary key,
                first_name text not null,
                last_name text not null,
                email text not null
            );
            create table line_items (
                participant_id integer not null,
                item_id integer
            );
            create table items (
                id integer primary key,
                org_id integer not null,
                season integer
            );
            create table waiver_responses (
                participant_id integer,
                org_id integer not null
            );
            ",
            "
            select cast(count(*) as integer) as count from (
                select distinct p.id
                from participants p
                where (
                    exists (
                        select 1 from line_items li2
                        join items pr2 on li2.item_id = pr2.id
                        where li2.participant_id = p.id and pr2.org_id = @org_id
                    )
                    or exists (
                        select 1 from waiver_responses wa
                        where wa.participant_id = p.id and wa.org_id = @org_id
                    )
                )
                and (cast(@search as text) = ''
                    or p.first_name like cast(@search as text) || '%'
                    or p.last_name like cast(@search as text) || '%'
                    or p.email like cast(@search as text) || '%')
                and (cast(@season as integer) = 0 or exists (
                    select 1 from line_items li3
                    join items pr3 on li3.item_id = pr3.id
                    where li3.participant_id = p.id
                      and pr3.org_id = @org_id
                      and pr3.season = cast(@season as integer)
                ))
            )
            ",
        );

        assert_eq!(
            parameters,
            [
                Parameter {
                    name: "org_id".to_string(),
                    sql_names: vec!["@org_id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Parameter {
                    name: "search".to_string(),
                    sql_names: vec!["@search".to_string()],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "season".to_string(),
                    sql_names: vec!["@season".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn cte_result_columns_keep_underlying_metadata() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table orders (
                id integer primary key,
                org_id integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("orders");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "recent_orders.sql",
            "
            with recent as (
                select id from orders where org_id = @org_id
            )
            select id from recent
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "id".to_string(),
                field_name: "id".to_string(),
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "org_id".to_string(),
                sql_names: vec!["@org_id".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn recursive_cte_result_and_parameter_use_seed_column_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        Connection::open(&database).unwrap().close().unwrap();

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("reports");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "count_to_limit.sql",
            "
            with recursive counter(n) as (
                select 1
                union all
                select n + 1 from counter where n < @limit
            )
            select n from counter
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "n".to_string(),
                field_name: "n".to_string(),
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "limit".to_string(),
                sql_names: vec!["@limit".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn multiple_ctes_can_infer_from_previous_cte_columns() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table orders (
                id integer primary key,
                org_id integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("orders");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_order_ids.sql",
            "
            with filtered(id) as (
                select id from orders where org_id = @org_id
            ),
            ids(id) as (
                select id from filtered
            )
            select id from ids
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "id".to_string(),
                field_name: "id".to_string(),
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "org_id".to_string(),
                sql_names: vec!["@org_id".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn with_update_parameters_use_write_target_columns() {
        let params = analyze_single_query(
            "
            create table users (
                id integer primary key,
                active boolean not null
            );
            ",
            "
            with ids as (select 1 as id)
            update users
            set active = @active
            where id = @id
            ",
        );

        assert_eq!(
            params,
            [
                Parameter {
                    name: "active".to_string(),
                    sql_names: vec!["@active".to_string()],
                    column_type: ValueType::Bool,
                    nullable: false,
                },
                Parameter {
                    name: "id".to_string(),
                    sql_names: vec!["@id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn with_insert_parameters_use_write_target_columns() {
        let params = analyze_single_query(
            "
            create table users (
                id integer primary key,
                name text not null,
                active boolean not null
            );
            ",
            "
            with defaults as (select 1 as id)
            insert into users (id, name, active)
            values (@id, @name, @active)
            ",
        );

        assert_eq!(
            params,
            [
                Parameter {
                    name: "id".to_string(),
                    sql_names: vec!["@id".to_string()],
                    column_type: ValueType::I64,
                    nullable: true,
                },
                Parameter {
                    name: "name".to_string(),
                    sql_names: vec!["@name".to_string()],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "active".to_string(),
                    sql_names: vec!["@active".to_string()],
                    column_type: ValueType::Bool,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn with_delete_parameters_use_write_target_columns() {
        let params = analyze_single_query(
            "
            create table users (
                id integer primary key,
                active boolean not null
            );
            ",
            "
            with ids as (select 1 as id)
            delete from users
            where id = @id and active = @active
            ",
        );

        assert_eq!(
            params,
            [
                Parameter {
                    name: "id".to_string(),
                    sql_names: vec!["@id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Parameter {
                    name: "active".to_string(),
                    sql_names: vec!["@active".to_string()],
                    column_type: ValueType::Bool,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn infers_update_parameters_inside_in_subquery() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table line_item_question_values (
                id integer primary key,
                line_item_id integer not null,
                question_key text not null,
                question_name text
            );
            create table line_items (
                id integer primary key,
                order_id integer not null
            );
            create table orders (
                id integer primary key,
                org_id integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("questions");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "update_question_names.sql",
            "
            update line_item_question_values
            set question_name = @question_name
            where question_key = @question_key
              and line_item_id in (
                select li.id
                from line_items li
                join orders o on o.id = li.order_id
                where o.org_id = @org_id
              )
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("question_name", ValueType::String, true),
                ("question_key", ValueType::String, false),
                ("org_id", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn infers_named_parameter_type_from_qualified_alias_column() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                email text not null
            );
            create table orders (
                id text primary key,
                user_id integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("orders");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_order.sql",
            "select u.email from users u join orders o on o.user_id = u.id where o.id = @order_id",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "order_id".to_string(),
                sql_names: vec!["@order_id".to_string()],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn sanitizes_reserved_words_in_named_parameters() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            r#"
            create table things (
                id integer primary key,
                "type" text not null
            );
            "#,
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_by_type.sql",
            r#"select id from things where "type" = @type"#,
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "type".to_string(),
                sql_names: vec!["@type".to_string()],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn suffixes_colliding_generated_parameter_names() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            r#"
            create table things (
                id integer primary key,
                "type" text not null,
                type_ text not null
            );
            "#,
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_by_types.sql",
            r#"select id from things where "type" = @type and type_ = @type_"#,
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [
                Parameter {
                    name: "type".to_string(),
                    sql_names: vec!["@type".to_string()],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "type__2".to_string(),
                    sql_names: vec!["@type_".to_string()],
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn infers_insert_parameter_types_and_nullability_from_columns() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key autoincrement,
                username text not null,
                bio text,
                created_at integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_user.sql",
            "insert into users (username, bio, created_at) values (@username, @bio, @created_at)",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("username", ValueType::String, false),
                ("bio", ValueType::String, true),
                ("created_at", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn infers_insert_parameters_when_literals_are_interleaved_with_values() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table entries (
                order_id integer not null,
                kind text not null,
                item_id integer,
                description text not null,
                amount integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("entries");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_entry.sql",
            "
            insert into entries (order_id, kind, item_id, description, amount)
            values (@order_id, 'adjustment', null, @description, @amount)
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("order_id", ValueType::I64, false),
                ("description", ValueType::String, false),
                ("amount", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn string_literals_in_insert_values_do_not_split_value_positions() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table notes (
                id integer primary key,
                title text not null,
                body text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("notes");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_note.sql",
            "insert into notes (id, title, body) values (?, 'hello, world', ?)",
        );
        write_sql_file(
            &module_dir,
            "insert_quoted_note.sql",
            "insert into notes (id, title, body) values (?, 'it''s, complicated', ?)",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        for query in &project.queries {
            let facts = query
                .parameters
                .iter()
                .map(|param| {
                    (
                        param.name.as_str(),
                        param.column_type.clone(),
                        param.nullable,
                    )
                })
                .collect::<Vec<_>>();

            assert_eq!(
                facts,
                [
                    ("param", ValueType::I64, true),
                    ("param_2", ValueType::String, false),
                ],
                "{}",
                query.name
            );
        }
    }

    #[test]
    fn infers_insert_select_parameters_from_target_columns() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table item_features (
                id integer primary key,
                item_id integer not null,
                field_key text not null,
                created_at integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("features");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "copy_features.sql",
            "
            insert into item_features (item_id, field_key, created_at)
            select @item_id, lf.field_key, @created_at
            from item_features lf
            where lf.item_id = @source_item_id
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [
                Parameter {
                    name: "item_id".to_string(),
                    sql_names: vec!["@item_id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Parameter {
                    name: "created_at".to_string(),
                    sql_names: vec!["@created_at".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Parameter {
                    name: "source_item_id".to_string(),
                    sql_names: vec!["@source_item_id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn insert_select_where_parameter_uses_source_query_column_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null
            );
            create table logs (
                user_id integer not null,
                action text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("logs");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_login_logs.sql",
            "
            insert into logs (user_id, action)
            select id, 'login'
            from users
            where name = ?
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn infers_insert_values_without_column_list_from_schema_order() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null,
                age integer
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_user.sql",
            "insert into users values (?, ?, ?)",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("param", ValueType::I64, true),
                ("param_2", ValueType::String, false),
                ("param_3", ValueType::I64, true),
            ]
        );
    }

    #[test]
    fn insert_values_without_column_list_skips_generated_columns() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table metrics (
                id integer primary key,
                value integer not null,
                doubled integer generated always as (value * 2) virtual
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("metrics");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_metric.sql",
            "insert into metrics values (?, ?)",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("param", ValueType::I64, true),
                ("param_2", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn infers_insert_values_parameters_across_multiple_rows() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table line_items (
                quantity integer not null,
                label text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("line_items");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_line_items.sql",
            "insert into line_items values (1, ?), (?, 'second')",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("param", ValueType::String, false),
                ("param_2", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn strict_text_primary_keys_are_not_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table uploads (
                uuid text primary key,
                name text not null
            ) strict;
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("uploads");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "queries.sql",
            "select uuid from uploads;\n\n-- func: insert_upload\ninsert into uploads (uuid, name) values (?, ?)",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert!(!project.queries[0].columns[0].nullable);
        assert!(!project.queries[1].parameters[0].nullable);
    }

    #[test]
    fn insert_values_without_rowid_primary_key_is_not_nullable_on_write() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text
            ) without rowid;
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_user.sql",
            "insert into users values (?, ?)",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("param", ValueType::I64, false),
                ("param_2", ValueType::String, true),
            ]
        );
    }

    #[test]
    fn insert_values_int_primary_key_is_not_treated_as_rowid_alias_on_write() {
        for (table_name, primary_key_type) in [("int_t", "int"), ("bigint_t", "bigint")] {
            let dir = tempdir().unwrap();
            let database = dir.path().join("app.sqlite3");
            let conn = Connection::open(&database).unwrap();
            conn.execute_batch(&format!(
                "create table {table_name} (id {primary_key_type} primary key, name text not null);"
            ))
            .unwrap();
            drop(conn);

            let source_root = dir.path().join("src");
            let module_dir = source_root.join("items");
            fs::create_dir_all(&module_dir).unwrap();
            write_sql_file(
                &module_dir,
                "insert_item.sql",
                format!("insert into {table_name} (id, name) values (?, ?)"),
            );

            let project = analyze_project(&Config {
                database,
                source_root,
                output: dir.path().join("generated"),
                target: Target::Rust,
                check: false,
                temporal: Default::default(),
            })
            .unwrap();

            assert_eq!(
                project.queries[0].parameters,
                [
                    Parameter {
                        name: "param".to_string(),
                        sql_names: vec![],
                        column_type: ValueType::I64,
                        nullable: true,
                    },
                    Parameter {
                        name: "param_2".to_string(),
                        sql_names: vec![],
                        column_type: ValueType::String,
                        nullable: false,
                    },
                ],
                "{primary_key_type} primary key should not be treated as an integer rowid alias"
            );
        }
    }

    #[test]
    fn insert_values_composite_primary_key_columns_are_nullable_on_write() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table memberships (
                user_id integer,
                org_id integer,
                primary key (user_id, org_id)
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("memberships");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_membership.sql",
            "insert into memberships values (?, ?)",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("param", ValueType::I64, true),
                ("param_2", ValueType::I64, true),
            ]
        );
    }

    #[test]
    fn rejects_insert_values_count_mismatch_with_row_number() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table events (
                id integer,
                label text
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("events");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_events.sql",
            "insert into events values (?, ?), (?)",
        );

        let result = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        });

        assert!(matches!(
            result,
            Err(Error::InsertValuesCountMismatch {
                expected: 2,
                got: 1,
                row: 2,
                ..
            })
        ));
    }

    #[test]
    fn rejects_explicit_insert_values_count_mismatch() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table events (
                id integer,
                label text,
                created_at integer
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("events");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_events.sql",
            "insert into events (id, label) values (?, ?, ?)",
        );

        let result = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        });

        assert!(matches!(
            result,
            Err(Error::InsertValuesCountMismatch {
                expected: 2,
                got: 3,
                row: 1,
                ..
            })
        ));
    }

    #[test]
    fn missing_insert_target_table_falls_through_to_prepare_error() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        Connection::open(&database).unwrap();

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("events");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_events.sql",
            "insert into missing values (?)",
        );

        let result = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        });

        assert!(matches!(result, Err(Error::PrepareSql { .. })));
    }

    #[test]
    fn invalid_insert_values_default_is_rejected_by_sqlite_prepare() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table events (
                id integer primary key,
                name text not null default 'untitled',
                created_at integer not null default 0
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("events");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_event.sql",
            "insert into events (id, name, created_at) values (?, default, ?)",
        );

        let result = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        });

        assert!(matches!(result, Err(Error::PrepareSql { .. })));
    }

    #[test]
    fn infers_insert_or_replace_parameter_types_and_primary_key_nullability() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "replace_user.sql",
            "insert or replace into users (id, name) values (?, ?)",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("param", ValueType::I64, true),
                ("param_2", ValueType::String, false),
            ]
        );
    }

    #[test]
    fn infers_insert_conflict_action_variants_like_insert() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_ignore.sql",
            "insert or ignore into users (id, name) values (?, ?)",
        );
        write_sql_file(
            &module_dir,
            "insert_fail.sql",
            "insert or fail into users (id, name) values (?, ?)",
        );
        write_sql_file(
            &module_dir,
            "insert_rollback.sql",
            "insert or rollback into users (id, name) values (?, ?)",
        );
        write_sql_file(
            &module_dir,
            "insert_abort.sql",
            "insert or abort into users (id, name) values (?, ?)",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        for query_name in [
            "insert_abort",
            "insert_fail",
            "insert_ignore",
            "insert_rollback",
        ] {
            let query = project
                .queries
                .iter()
                .find(|query| query.name == query_name)
                .unwrap();
            assert!(matches!(query.return_type, ReturnType::Execute));
            assert_eq!(
                query.parameters,
                [
                    Parameter {
                        name: "param".to_string(),
                        sql_names: vec![],
                        column_type: ValueType::I64,
                        nullable: true,
                    },
                    Parameter {
                        name: "param_2".to_string(),
                        sql_names: vec![],
                        column_type: ValueType::String,
                        nullable: false,
                    },
                ],
                "{query_name}"
            );
        }
    }

    #[test]
    fn analyzes_insert_default_values_as_execute_without_parameters() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table events (
                id integer primary key,
                name text not null default 'untitled'
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("events");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "create_event.sql",
            "insert into events default values",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert!(matches!(
            project.queries[0].return_type,
            ReturnType::Execute
        ));
        assert!(project.queries[0].parameters.is_empty());
        assert!(project.queries[0].columns.is_empty());
    }

    #[test]
    fn infers_replace_into_parameter_types_like_insert() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "replace_user.sql",
            "replace into users (id, name) values (?, ?)",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("param", ValueType::I64, true),
                ("param_2", ValueType::String, false),
            ]
        );
    }

    #[test]
    fn infers_upsert_do_update_parameter_types_from_insert_table() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table t (
                id integer primary key,
                val text not null,
                version integer not null default 0
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "upsert_thing.sql",
            "
            insert into t (id, val, version)
            values (?, ?, ?)
            on conflict(id) do update
            set val = ?, version = ?
            where version < ?
            returning id, val, version
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("param", ValueType::I64, true),
                ("param_2", ValueType::String, false),
                ("param_3", ValueType::I64, false),
                ("param_4", ValueType::String, false),
                ("param_5", ValueType::I64, false),
                ("param_6", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn infers_upsert_do_nothing_returning_from_insert_table() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table t (
                id integer primary key,
                val text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_thing.sql",
            "
            insert into t (id, val)
            values (?, ?)
            on conflict(id) do nothing
            returning id, val
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert!(matches!(project.queries[0].return_type, ReturnType::Rows));
        assert_eq!(
            project.queries[0].parameters,
            [
                Parameter {
                    name: "param".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::I64,
                    nullable: true,
                },
                Parameter {
                    name: "param_2".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "id".to_string(),
                    field_name: "id".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "val".to_string(),
                    field_name: "val".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn infers_upsert_do_nothing_without_returning_as_execute() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table t (
                id integer primary key,
                val text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_thing.sql",
            "
            insert into t (id, val)
            values (?, ?)
            on conflict(id) do nothing
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert!(matches!(
            project.queries[0].return_type,
            ReturnType::Execute
        ));
        assert!(project.queries[0].columns.is_empty());
        assert_eq!(
            project.queries[0].parameters,
            [
                Parameter {
                    name: "param".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::I64,
                    nullable: true,
                },
                Parameter {
                    name: "param_2".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn deduplicates_named_upsert_do_update_parameters() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table t (
                id integer primary key,
                val text not null,
                counter integer not null default 1
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "upsert_thing.sql",
            "
            insert into t (id, val, counter)
            values (@id, @val, @counter)
            on conflict(id) do update
            set val = @val, counter = @counter
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [
                Parameter {
                    name: "id".to_string(),
                    sql_names: vec!["@id".to_string()],
                    column_type: ValueType::I64,
                    nullable: true,
                },
                Parameter {
                    name: "val".to_string(),
                    sql_names: vec!["@val".to_string()],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "counter".to_string(),
                    sql_names: vec!["@counter".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn analyzes_upsert_insert_select_returning_columns() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table t (
                id integer primary key,
                val text not null
            );
            create table src (
                id integer primary key,
                val text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "copy_things.sql",
            "
            insert into t (id, val)
            select id, val from src where true
            on conflict(id) do update set val = excluded.val
            returning id, val
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert!(project.queries[0].parameters.is_empty());
        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "id".to_string(),
                    field_name: "id".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "val".to_string(),
                    field_name: "val".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn infers_limit_and_offset_parameters_as_i64() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table users (id integer primary key);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_users.sql",
            "select id from users limit @limit offset @offset",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("limit", ValueType::I64, false),
                ("offset", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn infers_order_by_query_parameters_and_limit_parameter() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table users (id integer primary key, name text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_users.sql",
            "select id, name from users where name = ? order by id limit ?",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [
                Parameter {
                    name: "param".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "param_2".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn infers_like_parameter_type_from_column() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_users.sql",
            "select id, name from users where name like ?",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn infers_not_like_parameter_type_from_column() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table users (id integer primary key, name text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_users.sql",
            "select id from users where name not like ?",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn keeps_like_concat_parameter_as_text() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table accounts (id integer primary key, email text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("accounts");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_accounts.sql",
            "select id, email from accounts where lower(email) like @prefix || '%'",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "prefix".to_string(),
                sql_names: vec!["@prefix".to_string()],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn keeps_not_in_subquery_from_interfering_with_following_parameter_inference() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null
            );
            create table deleted (
                user_id integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_users.sql",
            "
            select id, name
            from users
            where id not in (select user_id from deleted)
              and name = ?
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn subquery_where_parameter_uses_subquery_column_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null
            );
            create table orders (
                id integer primary key,
                user_id integer not null,
                total real not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_users.sql",
            "
            select id, name
            from users
            where id in (
                select user_id from orders where total > ?
            )
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::F64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn quoted_identifier_containing_placeholder_does_not_create_parameter() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (\"what?\" integer primary key, val text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_thing.sql",
            "select \"what?\", val from t where val = ?",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "what?".to_string(),
                    field_name: "what".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "val".to_string(),
                    field_name: "val".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn quoted_identifier_with_escaped_quotes_resolves_column_metadata() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "create table t (\"my\"\"col\" integer primary key, name text not null);",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select \"my\"\"col\", name from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "my\"col".to_string(),
                    field_name: "mycol".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "name".to_string(),
                    field_name: "name".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn quoted_keyword_identifier_in_where_infers_parameter_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key, \"AND\" text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_thing.sql",
            "select id from t where \"AND\" = ?",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn order_by_collate_nocase_keeps_where_parameter_inference() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                last_name text not null,
                first_name text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_users.sql",
            "
            select id, last_name, first_name
            from users
            where id > @min_id
            order by last_name collate nocase, first_name collate nocase
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(project.queries[0].columns.len(), 3);
        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "min_id".to_string(),
                sql_names: vec!["@min_id".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn extracts_parameters_from_in_literal_list() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                status text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_users.sql",
            "select id from users where status in (?, ?, ?)",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("param", ValueType::String, false),
                ("param_2", ValueType::String, false),
                ("param_3", ValueType::String, false),
            ]
        );
    }

    #[test]
    fn string_keywords_do_not_disrupt_where_parameter_inference() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null,
                email text not null,
                status text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_users.sql",
            "
            select id
            from users
            where name != 'foo AND bar'
              and email != 'yes or no'
              and status = ?
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn escaped_quote_does_not_hide_following_placeholder() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key, name text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_thing.sql",
            "select id from t where name != 'it''s' and id = ?",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn infers_parameters_from_in_list_column_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table fees (
                id integer primary key,
                club_id integer not null,
                active integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("fees");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "count_fees.sql",
            "select count(*) from fees where club_id in (@club_id, @parent_id, @grandparent_id) and active = @active",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("club_id", ValueType::I64, false),
                ("parent_id", ValueType::I64, false),
                ("grandparent_id", ValueType::I64, false),
                ("active", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn infers_between_parameter_types_from_column() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table events (
                id integer primary key,
                created_at integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("events");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_events.sql",
            "select id from events where created_at between @from_ts and @to_ts",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("from_ts", ValueType::I64, false),
                ("to_ts", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn infers_not_between_parameter_types_from_column() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table events (
                id integer primary key,
                created_at integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("events");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_events.sql",
            "select id from events where created_at not between @start and @end",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("start", ValueType::I64, false),
                ("end", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn infers_having_aggregate_parameter_type_from_aggregate_column() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table orders (
                id integer primary key,
                region text not null,
                amount integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("orders");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "region_totals.sql",
            "
            select region, sum(amount) as total
            from orders
            group by region
            having sum(amount) > @min_amount
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "min_amount".to_string(),
                sql_names: vec!["@min_amount".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn infers_parameter_type_from_cast_target() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table events (id integer primary key);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("events");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_events.sql",
            "select id from events where cast(@season as integer) = 0",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "season".to_string(),
                sql_names: vec!["@season".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    /// The parameter types Marmot infers for one query over `events(id, amount, label)`.
    fn inferred_parameter_types(sql: &str) -> Vec<(String, ValueType)> {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "create table events (id integer primary key, amount integer not null, label text not null);",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("events");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(&module_dir, "find_events.sql", sql);

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();
        project.queries[0]
            .parameters
            .iter()
            .map(|parameter| (parameter.name.clone(), parameter.column_type.clone()))
            .collect()
    }

    /// The same, with each parameter's nullability.
    fn inferred_parameter_details(sql: &str) -> Vec<(String, ValueType, bool)> {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "create table events (id integer primary key, amount integer not null, label text not null);",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("events");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(&module_dir, "find_events.sql", sql);

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();
        project.queries[0]
            .parameters
            .iter()
            .map(|parameter| {
                (
                    parameter.name.clone(),
                    parameter.column_type.clone(),
                    parameter.nullable,
                )
            })
            .collect()
    }

    #[test]
    fn a_cast_types_its_direct_operand_and_is_the_fallback_for_nested_parameters() {
        let named = |name: &str, column_type| (name.to_string(), column_type);

        // Direct operand, bare and through any number of parentheses.
        assert_eq!(
            inferred_parameter_types("select id from events where cast(@a as text) = ''"),
            [named("a", ValueType::String)]
        );
        assert_eq!(
            inferred_parameter_types("select id from events where cast((@a) as text) = ''"),
            [named("a", ValueType::String)]
        );
        assert_eq!(
            inferred_parameter_types("select id from events where cast(((@a)) as text) = ''"),
            [named("a", ValueType::String)]
        );

        // Nested in the operand with an inference of its own: that inference wins over the cast.
        assert_eq!(
            inferred_parameter_types(
                "select cast(exists(select 1 from events where amount = @p) as boolean) as flag from events"
            ),
            [named("p", ValueType::I64)]
        );

        // Nested with no inference of its own: the enclosing cast's type applies.
        assert_eq!(
            inferred_parameter_types("select cast(not @flag as boolean) as f from events"),
            [named("flag", ValueType::Bool)]
        );

        // A nested direct cast keeps its own type; a sibling with no inference takes the outer cast's.
        assert_eq!(
            inferred_parameter_types(
                "select cast(not @b or cast(@a as integer) = 1 as boolean) as f from events"
            ),
            [named("b", ValueType::Bool), named("a", ValueType::I64)]
        );

        // Several levels deep, including a nested cast over a different parameter.
        assert_eq!(
            inferred_parameter_types(
                "select cast(case when exists(select 1 from events e where e.label = @q \
                 and e.amount = cast(@inner as integer)) then 1 else 0 end as boolean) as flag from events"
            ),
            [
                named("q", ValueType::String),
                named("inner", ValueType::I64)
            ]
        );
    }

    #[test]
    fn a_parameter_with_no_inference_falls_back_to_the_enclosing_cast_and_stays_nullable() {
        assert_eq!(
            inferred_parameter_details(
                "select cast(exists(select 1 from events where @clock is null) as boolean) as flag from events"
            ),
            [("clock".to_string(), ValueType::Bool, true)]
        );
    }

    #[test]
    fn an_early_stage_inference_nested_in_a_cast_keeps_its_own_type() {
        assert_eq!(
            inferred_parameter_types(
                "select cast(exists(select 1 from events where datetime(@t, 'unixepoch') > label) as boolean) as flag from events"
            ),
            [("t".to_string(), ValueType::I64)]
        );
    }

    #[test]
    fn a_comparison_overrides_a_direct_cast() {
        assert_eq!(
            inferred_parameter_types(
                "select id from events where cast(@a as text) = '' and amount = @a"
            ),
            [("a".to_string(), ValueType::I64)]
        );
    }

    #[test]
    fn a_numeric_literal_beside_a_parameter_beats_the_enclosing_text_cast() {
        assert_eq!(
            inferred_parameter_types(
                "select cast(exists(select 1 from events where @n > 0) as text) as flag from events"
            ),
            [("n".to_string(), ValueType::I64)]
        );
    }

    #[test]
    fn infers_parameter_type_from_multi_token_cast_target() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table events (id integer primary key);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("events");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_events.sql",
            "select id from events where cast(@season as unsigned big int) = 0",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "season".to_string(),
                sql_names: vec!["@season".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn text_sentinel_filter_uses_text_column_type_for_reused_named_param() {
        let params = analyze_single_query(
            "
            create table line_items (
                id integer primary key,
                status text not null
            );
            ",
            "
            select id
            from line_items
            where @status = ''
               or @status = 'all'
               or (@status = 'owing' and status in ('submitted', 'partially_paid'))
               or status = @status
            ",
        );

        assert_eq!(
            params,
            [Parameter {
                name: "status".to_string(),
                sql_names: vec!["@status".to_string()],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn report_like_text_sentinel_filters_emit_string_arguments() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table products (
                id integer primary key,
                product_type text not null
            );
            create table line_items (
                id integer primary key,
                product_id integer not null,
                status text not null,
                kind text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("reports");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "line_items.sql",
            "
            select line_items.id
            from line_items
            join products on products.id = line_items.product_id
            where (
              @status = ''
              or @status = 'all'
              or (@status = 'owing' and line_items.status in ('submitted', 'partially_paid'))
              or line_items.status = @status
            )
            and (
              @type_filter = ''
              or @type_filter = 'all'
              or (@type_filter = 'adjustment' and line_items.kind = 'adjustment')
              or products.product_type = @type_filter
            )
            ",
        );

        let config = Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        };

        let project = analyze_project(&config).unwrap();
        crate::emit_project(&config, &project).unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [
                Parameter {
                    name: "status".to_string(),
                    sql_names: vec!["@status".to_string()],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "type_filter".to_string(),
                    sql_names: vec!["@type_filter".to_string()],
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );

        let output = fs::read_to_string(config.source_root.join("reports.generated.rs")).unwrap();
        assert!(output.contains("pub struct LineItemsParams<'a>"));
        assert!(output.contains("pub status: &'a str"));
        assert!(output.contains("pub type_filter: &'a str"));
        assert!(
            output.contains("pub fn line_items(conn: &Connection, params: LineItemsParams<'_>)")
        );
    }

    #[test]
    fn report_like_text_sentinel_filters_with_extra_params_emit_string_arguments() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table orders (
                id integer primary key,
                org_id integer not null,
                status text not null
            );
            create table products (
                id integer primary key,
                org_id integer not null,
                product_type text not null
            );
            create table line_items (
                id integer primary key,
                order_id integer not null,
                product_id integer,
                status text not null,
                kind text not null,
                created_at integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("reports");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "line_items.sql",
            "
            select line_items.id
            from line_items
            join orders on orders.id = line_items.order_id
            left join products on products.id = line_items.product_id
            where orders.org_id = @org_id
              and orders.status != 'pending'
              and line_items.created_at between @from_ts and @to_ts
              and (
                cast(@status as text) = ''
                or cast(@status as text) = 'all'
                or (cast(@status as text) = 'owing' and line_items.status in ('submitted', 'partially_paid'))
                or line_items.status = cast(@status as text)
              )
              and (
                cast(@type_filter as text) = ''
                or cast(@type_filter as text) = 'all'
                or (cast(@type_filter as text) = 'adjustment' and line_items.kind = 'adjustment')
                or products.product_type = cast(@type_filter as text)
              )
              and (@item_id = 0 or line_items.product_id = @item_id)
            order by line_items.created_at desc, line_items.id desc
            limit @limit offset @offset
            ",
        );

        let config = Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        };

        let project = analyze_project(&config).unwrap();
        crate::emit_project(&config, &project).unwrap();

        let params = project.queries[0]
            .parameters
            .iter()
            .map(|param| (param.name.as_str(), param.column_type.clone()))
            .collect::<Vec<_>>();
        assert_eq!(
            params,
            [
                ("org_id", ValueType::I64),
                ("from_ts", ValueType::I64),
                ("to_ts", ValueType::I64),
                ("status", ValueType::String),
                ("type_filter", ValueType::String),
                ("item_id", ValueType::I64),
                ("limit", ValueType::I64),
                ("offset", ValueType::I64),
            ]
        );

        let output = fs::read_to_string(config.source_root.join("reports.generated.rs")).unwrap();
        assert!(output.contains("pub status: &'a str"));
        assert!(output.contains("pub type_filter: &'a str"));
    }

    #[test]
    fn text_cast_inference_survives_numeric_literal_comparison() {
        let params = analyze_single_query(
            "create table events (id integer primary key);",
            "select id from events where cast(@season as text) = 'all' or @season = 0",
        );

        assert_eq!(
            params,
            [Parameter {
                name: "season".to_string(),
                sql_names: vec!["@season".to_string()],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn numeric_sentinel_filter_against_boolean_column_stays_integer() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table waiver_responses (
                id integer primary key,
                accepted boolean not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("waivers");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_responses.sql",
            "select id from waiver_responses where ?1 = -1 or accepted = ?1",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec!["?1".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn rejects_sql_files_with_multiple_statements() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        Connection::open(&database).unwrap();

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("items");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(&module_dir, "bad.sql", "select 1; select 2");

        let result = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        });

        assert!(matches!(result, Err(Error::InvalidSql { .. })));
    }

    #[test]
    fn rejects_duplicate_result_column_names() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table users (id integer primary key, name text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(&module_dir, "bad.sql", "select id, id from users");

        let result = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        });

        assert!(matches!(
            result,
            Err(Error::DuplicateColumns { columns, .. }) if columns == ["id"]
        ));
    }

    #[test]
    fn rejects_generated_result_column_name_collisions() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        Connection::open(&database).unwrap();

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "bad.sql",
            r#"select 1 as "foo-bar", 2 as foo_bar"#,
        );

        let result = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        });

        assert!(matches!(
            result,
            Err(Error::GeneratedColumnNameCollision { columns, .. }) if columns == ["foo_bar"]
        ));
    }

    #[test]
    fn analyzes_func_blocks_from_module_companion_sql() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table orgs (id integer primary key, name text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let orgs_dir = source_root.join("orgs");
        fs::create_dir_all(&orgs_dir).unwrap();
        fs::write(orgs_dir.join("index.rs"), "").unwrap();
        fs::write(
            orgs_dir.join("index.sql"),
            "
            -- func: find_org
            select id, name from orgs where id = @id;

            -- func: delete_org
            delete from orgs where id = @id;
            ",
        )
        .unwrap();

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(project.queries.len(), 2);
        assert_eq!(project.queries[0].module_name, "orgs/index");
        assert_eq!(project.queries[0].name, "find_org");
        assert_eq!(project.queries[0].return_type, ReturnType::Rows);
        assert_eq!(
            project.queries[0].sql,
            "select id, name from orgs where id = @id"
        );
        assert_eq!(project.queries[1].name, "delete_org");
        assert_eq!(project.queries[1].return_type, ReturnType::Execute);
    }

    #[test]
    fn analyzes_allowlisted_update_columns_and_uses_value_for_mixed_types() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null,
                active integer constraint boolean check (active in (0, 1))
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let users_dir = source_root.join("users");
        fs::create_dir_all(&users_dir).unwrap();
        fs::write(users_dir.join("update.rs"), "").unwrap();
        fs::write(
            users_dir.join("update.sql"),
            "
            -- func: update_user_field
            -- columns: name, active
            update users set {{column}} = @value where id = @id;
            ",
        )
        .unwrap();

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let query = &project.queries[0];
        assert_eq!(
            query.column_substitution,
            Some(ColumnSubstitution {
                value_parameter: "value".to_string(),
                choices: vec![
                    ColumnChoice {
                        name: "name".to_string(),
                        sql: "update users set \"name\" = @value where id = @id".to_string(),
                    },
                    ColumnChoice {
                        name: "active".to_string(),
                        sql: "update users set \"active\" = @value where id = @id".to_string(),
                    },
                ],
            })
        );
        assert_eq!(
            query.parameters,
            [
                Parameter {
                    name: "value".to_string(),
                    sql_names: vec!["@value".to_string()],
                    column_type: ValueType::Value,
                    nullable: false,
                },
                Parameter {
                    name: "id".to_string(),
                    sql_names: vec!["@id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn rejects_unknown_or_non_assignment_column_substitutions() {
        for sql in [
            "
            -- func: update_user_field
            -- columns: name, missing
            update users set {{column}} = @value where id = @id;
            ",
            "
            -- func: update_user_field
            -- columns: users, archived_users
            update {{column}} set name = @value where id = @id;
            ",
        ] {
            let dir = tempdir().unwrap();
            let database = dir.path().join("app.sqlite3");
            let conn = Connection::open(&database).unwrap();
            conn.execute_batch("create table users (id integer primary key, name text not null);")
                .unwrap();
            drop(conn);
            let source_root = dir.path().join("src");
            fs::create_dir_all(&source_root).unwrap();
            fs::write(source_root.join("users.rs"), "").unwrap();
            fs::write(source_root.join("users.sql"), sql).unwrap();

            let error = analyze_project(&Config {
                database,
                source_root,
                output: dir.path().join("generated"),
                target: Target::Rust,
                check: false,
                temporal: Default::default(),
            })
            .unwrap_err();
            assert!(
                matches!(error, Error::InvalidColumnSubstitution { .. }),
                "{error}"
            );
        }
    }

    #[test]
    fn rejects_column_parameter_that_collides_with_generated_selector() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "create table users (
                id integer primary key,
                name text not null,
                nickname text
            );",
        )
        .unwrap();
        drop(conn);
        let source_root = dir.path().join("src");
        fs::create_dir_all(&source_root).unwrap();
        fs::write(source_root.join("users.rs"), "").unwrap();
        fs::write(
            source_root.join("users.sql"),
            "
            -- func: update_user_field
            -- columns: name, nickname
            update users set {{column}} = @column where id = @id;
            ",
        )
        .unwrap();

        let error = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("`@column` conflicts with the generated `column` selector field"),
            "{error}"
        );
    }

    #[test]
    fn rejects_invalid_func_blocks_in_companion_sql() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table orgs (id integer primary key);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let orgs_dir = source_root.join("orgs");
        fs::create_dir_all(&orgs_dir).unwrap();
        fs::write(orgs_dir.join("index.rs"), "").unwrap();
        fs::write(
            orgs_dir.join("index.sql"),
            "-- func: find-org\nselect id from orgs",
        )
        .unwrap();

        let result = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        });

        assert!(matches!(result, Err(Error::InvalidSqlBlock { .. })));
    }

    #[test]
    fn left_join_marks_right_side_result_columns_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null
            );
            create table profiles (
                id integer primary key,
                user_id integer not null,
                bio text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_users.sql",
            "
            select u.id, u.name, p.bio
            from users u
            left join profiles p on p.user_id = u.id
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| (column.field_name.as_str(), column.nullable))
            .collect::<Vec<_>>();

        assert_eq!(facts, [("id", false), ("name", false), ("bio", true)]);
    }

    #[test]
    fn left_join_on_unindexed_column_marks_right_side_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null
            );
            create table profiles (
                id integer primary key,
                user_name text not null,
                bio text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_users.sql",
            "
            select u.name, p.bio
            from users u
            left join profiles p on p.user_name = u.name
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| (column.field_name.as_str(), column.nullable))
            .collect::<Vec<_>>();

        assert_eq!(facts, [("name", false), ("bio", true)]);
    }

    #[test]
    fn right_join_marks_left_side_result_columns_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                org_id integer not null,
                name text not null
            );
            create table orgs (
                id integer primary key,
                org_name text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_org_users.sql",
            "
            select u.id, o.org_name
            from users u
            right join orgs o on u.org_id = o.id
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| (column.field_name.as_str(), column.nullable))
            .collect::<Vec<_>>();

        assert_eq!(facts, [("id", true), ("org_name", false)]);
    }

    #[test]
    fn full_outer_join_marks_both_sides_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null
            );
            create table profiles (
                id integer primary key,
                user_id integer not null,
                bio text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_users.sql",
            "
            select u.id as user_id, p.bio
            from users u
            full outer join profiles p on p.user_id = u.id
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| (column.field_name.as_str(), column.nullable))
            .collect::<Vec<_>>();

        assert_eq!(facts, [("user_id", true), ("bio", true)]);
    }

    #[test]
    fn inner_join_keeps_result_columns_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null
            );
            create table profiles (
                id integer primary key,
                user_id integer not null,
                bio text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_users.sql",
            "
            select u.name, p.bio
            from users u
            join profiles p on p.user_id = u.id
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| (column.field_name.as_str(), column.nullable))
            .collect::<Vec<_>>();

        assert_eq!(facts, [("name", false), ("bio", false)]);
    }

    #[test]
    fn cross_join_keeps_result_columns_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table a (id integer primary key, val_a text not null);
            create table b (id integer primary key, val_b text not null);
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select a.id, b.id as b_id from a cross join b",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| (column.field_name.as_str(), column.nullable))
            .collect::<Vec<_>>();

        assert_eq!(facts, [("id", false), ("b_id", false)]);
    }

    #[test]
    fn chained_left_joins_mark_each_right_side_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table a (id integer primary key, a_val text not null);
            create table b (id integer primary key, a_id integer not null, b_val text not null);
            create table c (id integer primary key, b_id integer not null, c_val text not null);
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "
            select a.a_val, b.b_val, c.c_val
            from a
            left join b on b.a_id = a.id
            left join c on c.b_id = b.id
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| (column.field_name.as_str(), column.nullable))
            .collect::<Vec<_>>();

        assert_eq!(facts, [("a_val", false), ("b_val", true), ("c_val", true)]);
    }

    #[test]
    fn mixed_inner_and_left_joins_only_mark_left_join_side_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table a (id integer primary key, a_val text not null);
            create table b (id integer primary key, a_id integer not null, b_val text not null);
            create table c (id integer primary key, b_id integer not null, c_val text not null);
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "
            select a.a_val, b.b_val, c.c_val
            from a
            join b on b.a_id = a.id
            left join c on c.b_id = b.id
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| (column.field_name.as_str(), column.nullable))
            .collect::<Vec<_>>();

        assert_eq!(facts, [("a_val", false), ("b_val", false), ("c_val", true)]);
    }

    #[test]
    fn natural_join_result_columns_use_origin_metadata() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table a (id integer primary key, val_a text not null);
            create table b (id integer primary key, val_b text not null);
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select a.id, a.val_a from a natural join b",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "id".to_string(),
                    field_name: "id".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "val_a".to_string(),
                    field_name: "val_a".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn natural_left_join_uses_origin_metadata_and_left_side_nullability() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table a (id integer primary key, val_a text not null);
            create table b (id integer primary key, val_b text not null);
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select a.id, a.val_a from a natural left join b",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "id".to_string(),
                    field_name: "id".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "val_a".to_string(),
                    field_name: "val_a".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn join_using_result_columns_use_origin_metadata() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table orders (
                id integer primary key,
                org_id integer not null,
                total integer not null
            );
            create table line_items (
                id integer primary key,
                org_id integer not null,
                product text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("orders");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_orders.sql",
            "select o.total, l.product from orders o join line_items l using (org_id)",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "total".to_string(),
                    field_name: "total".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "product".to_string(),
                    field_name: "product".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn left_join_strength_reduced_by_where_keeps_result_column_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null
            );
            create table profiles (
                id integer primary key,
                user_id integer not null,
                bio text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_users.sql",
            "
            select p.bio
            from users u
            left join profiles p on p.user_id = u.id
            where p.bio = 'x'
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "bio".to_string(),
                field_name: "bio".to_string(),
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn row_number_window_function_returns_i64_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table items (
                id integer primary key,
                created_at integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("items");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "ranked_items.sql",
            "
            select id, row_number() over (order by created_at) as position
            from items
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| {
                (
                    column.field_name.as_str(),
                    column.column_type.clone(),
                    column.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("id", ValueType::I64, false),
                ("position", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn rank_window_function_returns_i64_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table items (
                id integer primary key,
                score integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("items");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "ranked_items.sql",
            "
            select id, rank() over (order by score desc) as rk
            from items
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| {
                (
                    column.field_name.as_str(),
                    column.column_type.clone(),
                    column.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [("id", ValueType::I64, false), ("rk", ValueType::I64, false)]
        );
    }

    #[test]
    fn dense_rank_and_ntile_window_functions_return_i64_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table items (
                id integer primary key,
                name text not null,
                score integer not null,
                created_at integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("items");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "ranked_items.sql",
            "
            select
                id,
                dense_rank() over (order by score desc) as dense_position,
                ntile(4) over (order by created_at) as quartile
            from items
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| {
                (
                    column.field_name.as_str(),
                    column.column_type.clone(),
                    column.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("id", ValueType::I64, false),
                ("dense_position", ValueType::I64, false),
                ("quartile", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn sum_returns_f64_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table payments (
                amount real not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("payments");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "sum_payments.sql",
            "
            select sum(amount) as total
            from payments
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| {
                (
                    column.field_name.as_str(),
                    column.column_type.clone(),
                    column.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(facts, [("total", ValueType::F64, true)]);
    }

    #[test]
    fn sum_of_integers_is_integer_and_total_and_avg_are_real() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table payments (
                id integer primary key,
                amount real not null,
                quantity integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("payments");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "sum_payments.sql",
            "
            select sum(quantity) as int_sum,
                   sum(distinct quantity) as distinct_int_sum,
                   coalesce(sum(id), 0) as coalesced_int_sum,
                   sum(amount) as real_sum,
                   coalesce(sum(amount), 0) as coalesced_real_sum,
                   total(quantity) as int_total,
                   avg(quantity) as int_avg
            from payments
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| {
                (
                    column.field_name.as_str(),
                    column.column_type.clone(),
                    column.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("int_sum", ValueType::I64, true),
                ("distinct_int_sum", ValueType::I64, true),
                ("coalesced_int_sum", ValueType::I64, false),
                ("real_sum", ValueType::F64, true),
                ("coalesced_real_sum", ValueType::F64, false),
                ("int_total", ValueType::F64, false),
                ("int_avg", ValueType::F64, true),
            ]
        );
    }

    #[test]
    fn avg_min_and_max_return_aggregate_result_types() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table scores (
                score integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("scores");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "summarize_scores.sql",
            "
            select avg(score) as avg_score, min(score) as min_score, max(score) as max_score
            from scores
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| {
                (
                    column.field_name.as_str(),
                    column.column_type.clone(),
                    column.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("avg_score", ValueType::F64, true),
                ("min_score", ValueType::I64, true),
                ("max_score", ValueType::I64, true),
            ]
        );
    }

    #[test]
    fn literal_result_expressions_infer_result_types() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("reports");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "literal_values.sql",
            "
            select 42 as answer,
                   -5 as debt,
                   3.14 as ratio,
                   -3.14 as negative_ratio,
                   'hello' as greeting
            from t
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| {
                (
                    column.field_name.as_str(),
                    column.column_type.clone(),
                    column.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("answer", ValueType::I64, false),
                ("debt", ValueType::I64, false),
                ("ratio", ValueType::F64, false),
                ("negative_ratio", ValueType::F64, false),
                ("greeting", ValueType::String, false),
            ]
        );
    }

    #[test]
    fn coalesce_literal_result_expressions_infer_result_types() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("reports");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "coalesce_values.sql",
            "
            select coalesce(null, 42) as answer,
                   coalesce(null, 3.14) as ratio,
                   coalesce(null, 'fallback') as label,
                   coalesce(null, null) as unknown
            from t
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| {
                (
                    column.field_name.as_str(),
                    column.column_type.clone(),
                    column.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("answer", ValueType::I64, false),
                ("ratio", ValueType::F64, false),
                ("label", ValueType::String, false),
                ("unknown", ValueType::String, true),
            ]
        );
    }

    #[test]
    fn unaliased_coalesce_expression_uses_expression_inference() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "names.sql",
            "select coalesce(name, '') from users",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "coalesce(name, '')".to_string(),
                field_name: "coalescename_".to_string(),
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn count_distinct_returns_i64_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table orders (
                id integer primary key,
                customer_id integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("orders");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "unique_customers.sql",
            "select count(distinct customer_id) as unique_customers from orders",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "unique_customers".to_string(),
                field_name: "unique_customers".to_string(),
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn exists_subquery_returns_i64_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (id integer primary key);
            create table events (id integer primary key, user_id integer not null);
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "user_flags.sql",
            "
            select exists(select 1 from events where events.user_id = users.id) as has_events
            from users
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "has_events".to_string(),
                field_name: "has_events".to_string(),
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn scalar_subquery_column_is_nullable_even_when_selected_column_is_not_null() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table carts (id integer primary key);
            create table waivers (
                id integer primary key,
                cart_id integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("carts");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "show_cart.sql",
            "
            select carts.id,
                   (
                       select waivers.id
                       from waivers
                       where waivers.cart_id = carts.id
                       order by waivers.id asc
                       limit 1
                   ) as first_required_waiver_id
            from carts
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "id".to_string(),
                    field_name: "id".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "first_required_waiver_id".to_string(),
                    field_name: "first_required_waiver_id".to_string(),
                    column_type: ValueType::I64,
                    nullable: true,
                },
            ]
        );
    }

    #[test]
    fn cast_subquery_column_as_integer_returns_i64_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key, val integer not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "cast_value.sql",
            "
            select cast(sub.val as integer) as v
            from (select val from t) sub
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "v".to_string(),
                field_name: "v".to_string(),
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn string_literals_do_not_split_select_expressions() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table users (id integer primary key, name text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "display_user.sql",
            "select coalesce(name, 'unknown, unnamed') as display_name from users where id = ?",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "display_name".to_string(),
                field_name: "display_name".to_string(),
                column_type: ValueType::String,
                nullable: false,
            }]
        );
        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn string_literals_do_not_change_parenthesis_depth() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key, name text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "display_thing.sql",
            "select coalesce(name, 'default)value') as display from t where id = ?",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "display".to_string(),
                field_name: "display".to_string(),
                column_type: ValueType::String,
                nullable: false,
            }]
        );
        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn select_distinct_with_where_param_preserves_metadata_and_param_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table tickets (
                id integer primary key,
                status text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("tickets");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_statuses.sql",
            "select distinct status from tickets where id > ? order by status",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "status".to_string(),
                field_name: "status".to_string(),
                column_type: ValueType::String,
                nullable: false,
            }]
        );
        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn select_distinct_multiple_columns_and_order_by_preserve_metadata() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table tickets (
                id integer primary key,
                status text not null,
                priority integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("tickets");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_ticket_states.sql",
            "
            select distinct status, priority
            from tickets
            order by status, priority
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "status".to_string(),
                    field_name: "status".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
                Column {
                    name: "priority".to_string(),
                    field_name: "priority".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn order_by_sorter_preserves_result_column_metadata() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table items (
                id integer not null primary key,
                name_en text not null,
                name_fr text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("items");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_items.sql",
            "select id, name_en, name_fr from items order by name_fr",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .columns
            .iter()
            .map(|column| {
                (
                    column.field_name.as_str(),
                    column.column_type.clone(),
                    column.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("id", ValueType::I64, false),
                ("name_en", ValueType::String, false),
                ("name_fr", ValueType::String, false),
            ]
        );
    }

    #[test]
    fn group_by_with_multiple_aggregates_infers_result_columns() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table measurements (
                id integer primary key,
                grp text not null,
                val integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("measurements");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "summarize.sql",
            "
            select
                grp,
                count(*) as cnt,
                avg(val) as avg_val,
                max(val) as max_val
            from measurements
            group by grp
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "grp".to_string(),
                    field_name: "grp".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
                Column {
                    name: "cnt".to_string(),
                    field_name: "cnt".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "avg_val".to_string(),
                    field_name: "avg_val".to_string(),
                    column_type: ValueType::F64,
                    nullable: true,
                },
                Column {
                    name: "max_val".to_string(),
                    field_name: "max_val".to_string(),
                    column_type: ValueType::I64,
                    nullable: true,
                },
            ]
        );
    }

    #[test]
    fn group_by_with_count_infers_grouped_column_and_count_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table tickets (
                id integer primary key,
                status text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("tickets");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "count_by_status.sql",
            "
            select status, count(*) as cnt
            from tickets
            group by status
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "status".to_string(),
                    field_name: "status".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
                Column {
                    name: "cnt".to_string(),
                    field_name: "cnt".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn group_by_multiple_columns_preserves_grouped_columns_and_sum_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table orders (
                id integer primary key,
                region text not null,
                category text not null,
                amount integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("orders");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "region_category_totals.sql",
            "
            select region, category, sum(amount) as total
            from orders
            group by region, category
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "region".to_string(),
                    field_name: "region".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
                Column {
                    name: "category".to_string(),
                    field_name: "category".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
                Column {
                    name: "total".to_string(),
                    field_name: "total".to_string(),
                    column_type: ValueType::I64,
                    nullable: true,
                },
            ]
        );
    }

    #[test]
    fn group_by_with_where_param_infers_grouped_result_and_param_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table tickets (
                id integer primary key,
                status text not null,
                count integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("tickets");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "status_totals.sql",
            "
            select status, sum(count) as total
            from tickets
            where status = ?
            group by status
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "status".to_string(),
                    field_name: "status".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
                Column {
                    name: "total".to_string(),
                    field_name: "total".to_string(),
                    column_type: ValueType::I64,
                    nullable: true,
                },
            ]
        );
        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn group_by_with_having_param_infers_aggregate_param_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table tickets (
                id integer primary key,
                status text not null,
                count integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("tickets");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "large_status_totals.sql",
            "
            select status, sum(count) as total
            from tickets
            group by status
            having sum(count) > ?
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "status".to_string(),
                    field_name: "status".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
                Column {
                    name: "total".to_string(),
                    field_name: "total".to_string(),
                    column_type: ValueType::I64,
                    nullable: true,
                },
            ]
        );
        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn compound_query_as_subquery_infers_outer_where_param() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table active_users (
                id integer primary key,
                name text not null
            );
            create table archived_users (
                id integer primary key,
                name text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_all.sql",
            "
            select id, name
            from (
                select id, name from active_users
                union
                select id, name from archived_users
            )
            where name = ?
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "id".to_string(),
                    field_name: "id".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "name".to_string(),
                    field_name: "name".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn union_parameters_in_both_arms_keep_positional_order_and_column_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table active_users (
                id integer primary key,
                name text not null
            );
            create table archived_users (
                id integer primary key,
                name text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "find_matching_users.sql",
            "
            select id, name from active_users where name = ?
            union
            select id, name from archived_users where name = ?
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "id".to_string(),
                    field_name: "id".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "name".to_string(),
                    field_name: "name".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
        assert_eq!(
            project.queries[0].parameters,
            [
                Parameter {
                    name: "param".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "param_2".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn union_and_union_all_preserve_first_arm_result_metadata() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table active_users (
                id integer primary key,
                name text not null
            );
            create table archived_users (
                id integer primary key,
                name text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_all_users.sql",
            "
            select id, name from active_users
            union
            select id, name from archived_users
            ",
        );
        write_sql_file(
            &module_dir,
            "list_all_users_with_duplicates.sql",
            "
            select id, name from active_users
            union all
            select id, name from archived_users
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        for query_name in ["list_all_users", "list_all_users_with_duplicates"] {
            let query = project
                .queries
                .iter()
                .find(|query| query.name == query_name)
                .unwrap();
            assert_eq!(
                query.columns,
                [
                    Column {
                        name: "id".to_string(),
                        field_name: "id".to_string(),
                        column_type: ValueType::I64,
                        nullable: false,
                    },
                    Column {
                        name: "name".to_string(),
                        field_name: "name".to_string(),
                        column_type: ValueType::String,
                        nullable: false,
                    },
                ],
                "{query_name}"
            );
        }
    }

    #[test]
    fn intersect_and_except_preserve_result_metadata() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table t1 (id integer primary key);
            create table t2 (id integer primary key);
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "common_things.sql",
            "select id from t1 intersect select id from t2",
        );
        write_sql_file(
            &module_dir,
            "remaining_things.sql",
            "select id from t1 except select id from t2",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        for query_name in ["common_things", "remaining_things"] {
            let query = project
                .queries
                .iter()
                .find(|query| query.name == query_name)
                .unwrap();
            assert_eq!(
                query.columns,
                [Column {
                    name: "id".to_string(),
                    field_name: "id".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                }],
                "{query_name}"
            );
        }
    }

    #[test]
    fn aggregate_filter_where_preserves_aggregate_result_types_and_params() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table orders (
                id integer primary key,
                status text not null,
                amount real not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("orders");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "filtered_totals.sql",
            "
            select
                count(*) filter(where status = 'active') as active_count,
                sum(amount) filter(where status = @status) as total
            from orders
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "active_count".to_string(),
                    field_name: "active_count".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "total".to_string(),
                    field_name: "total".to_string(),
                    column_type: ValueType::F64,
                    nullable: true,
                },
            ]
        );
        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "status".to_string(),
                sql_names: vec!["@status".to_string()],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn cast_count_as_integer_returns_i64_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "count_things.sql",
            "select cast(count(*) as integer) as count from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "count".to_string(),
                field_name: "count".to_string(),
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn cast_coalesce_sum_as_integer_returns_i64_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table t (
                id integer primary key,
                amount_cents integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "sum_things.sql",
            "select cast(coalesce(sum(amount_cents), 0) as integer) as total from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "total".to_string(),
                field_name: "total".to_string(),
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn cast_nullable_column_preserves_nullability() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table t (
                id integer primary key,
                val text
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "convert_things.sql",
            "select cast(val as integer) as converted from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "converted".to_string(),
                field_name: "converted".to_string(),
                column_type: ValueType::I64,
                nullable: true,
            }]
        );
    }

    #[test]
    fn multi_token_cast_target_returns_affinity_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table t (
                id integer primary key,
                val text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "convert_things.sql",
            "select cast(val as unsigned big int) as converted from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "converted".to_string(),
                field_name: "converted".to_string(),
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn cast_scalar_subquery_preserves_nullable_output() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table carts (id integer primary key);
            create table waivers (
                id integer primary key,
                cart_id integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("carts");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "show_cart.sql",
            "
            select cast((
                       select waivers.id
                       from waivers
                       where waivers.cart_id = carts.id
                       order by waivers.id asc
                       limit 1
                   ) as integer) as first_required_waiver_id
            from carts
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "first_required_waiver_id".to_string(),
                field_name: "first_required_waiver_id".to_string(),
                column_type: ValueType::I64,
                nullable: true,
            }]
        );
    }

    #[test]
    fn nested_cast_returns_outer_cast_type_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table t (
                id integer primary key,
                val real not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "convert_things.sql",
            "select cast(cast(val as integer) as text) as converted from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "converted".to_string(),
                field_name: "converted".to_string(),
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn returning_cast_alias_uses_cast_result_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key, val text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_thing.sql",
            "insert into t (val) values (?) returning cast(id as text) as id_text",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "id_text".to_string(),
                field_name: "id_text".to_string(),
                column_type: ValueType::String,
                nullable: false,
            }]
        );
        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn returning_direct_column_alias_preserves_case_and_origin_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table users (id integer primary key, name text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_user.sql",
            "insert into users (name) values (?) returning id as userId, name as userName",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "userId".to_string(),
                    field_name: "userid".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "userName".to_string(),
                    field_name: "username".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn insert_returning_uses_insert_params_and_returned_column_metadata() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key autoincrement,
                username text not null,
                created_at timestamp not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_user.sql",
            "insert into users (username, created_at) values (?, ?) returning id, created_at",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "id".to_string(),
                    field_name: "id".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "created_at".to_string(),
                    field_name: "created_at".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
        assert_eq!(
            project.queries[0].parameters,
            [
                Parameter {
                    name: "param".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "param_2".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn update_returning_uses_set_where_params_and_returned_column_metadata() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                name text not null,
                updated_at timestamp not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "update_user.sql",
            "update users set name = ?, updated_at = ? where id = ? returning id, updated_at",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "id".to_string(),
                    field_name: "id".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "updated_at".to_string(),
                    field_name: "updated_at".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
        assert_eq!(
            project.queries[0].parameters,
            [
                Parameter {
                    name: "param".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "param_2".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "param_3".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn infers_update_parameters_inside_column_arithmetic() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table credits (
                id integer primary key,
                balance integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("credits");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "add_credit.sql",
            "
            update credits
            set balance = balance + @delta
            where id = @id and balance + @min_delta >= 0
            returning id, balance
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        let facts = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            facts,
            [
                ("delta", ValueType::I64, false),
                ("id", ValueType::I64, false),
                ("min_delta", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn infers_select_parameter_inside_multiplication_expression() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table line_items (
                id integer primary key,
                quantity integer not null,
                unit_price integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("line_items");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "expensive_items.sql",
            "select id from line_items where quantity * unit_price >= quantity * @threshold",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "threshold".to_string(),
                sql_names: vec!["@threshold".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn infers_parameter_inside_cte_body() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table orders (
                id integer primary key,
                org_id integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("orders");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "count_filtered.sql",
            "
            with filtered as (
                select id from orders where org_id = @org_id
            )
            select count(*) from filtered
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "org_id".to_string(),
                sql_names: vec!["@org_id".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn infers_parameter_in_second_union_arm() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key,
                org_id integer not null
            );
            create table archived_users (
                id integer primary key,
                org_id integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_all_users.sql",
            "
            select id from users
            union all
            select id from archived_users where org_id = @org_id
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "org_id".to_string(),
                sql_names: vec!["@org_id".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn infers_parameter_in_join_on_clause() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table participants (
                id integer primary key
            );
            create table line_items (
                id integer primary key,
                participant_id integer not null,
                org_id integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("participants");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_participants.sql",
            "
            select p.id
            from participants p
            join line_items li
              on li.participant_id = p.id
             and li.org_id = @org_id
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "org_id".to_string(),
                sql_names: vec!["@org_id".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn infers_parameter_in_update_from_where_clause() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table participants (
                id integer primary key,
                name text not null
            );
            create table line_items (
                id integer primary key,
                participant_id integer not null,
                org_id integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("participants");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "rename_participants.sql",
            "
            update participants
            set name = @name
            from line_items li
            where li.participant_id = participants.id
              and li.org_id = @org_id
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [
                Parameter {
                    name: "name".to_string(),
                    sql_names: vec!["@name".to_string()],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "org_id".to_string(),
                    sql_names: vec!["@org_id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn infers_parameter_from_inner_alias_shadowing_outer_alias() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key
            );
            create table audit_logs (
                id integer primary key,
                actor_id integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_actor_users.sql",
            "
            select *
            from users u
            where exists (
                select 1 from audit_logs u where u.actor_id = @actor_id
            )
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "actor_id".to_string(),
                sql_names: vec!["@actor_id".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn infers_parameter_inside_not_exists_subquery() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table participants (
                id integer primary key,
                name text not null
            );
            create table line_items (
                participant_id integer not null,
                status text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("participants");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "without_status.sql",
            "
            select p.id, p.name
            from participants p
            where not exists (
                select 1
                from line_items li
                where li.participant_id = p.id
                  and li.status = @status
            )
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "status".to_string(),
                sql_names: vec!["@status".to_string()],
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn deduplicates_named_parameters_reused_in_order_by_case() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table payments (
                id integer primary key,
                created_at integer not null,
                deposited_on integer
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("payments");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(&module_dir, "list_payments.sql",
            "
            select id, created_at, deposited_on
            from payments
            where (@by_date = 'created_at' and created_at >= @from_ts)
               or (@by_date = 'deposited_on' and deposited_on is not null and deposited_on >= @from_ts)
            order by case when @by_date = 'deposited_on' then deposited_on end desc, created_at desc
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [
                Parameter {
                    name: "by_date".to_string(),
                    sql_names: vec!["@by_date".to_string()],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "from_ts".to_string(),
                    sql_names: vec!["@from_ts".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn infers_case_result_parameter_from_compared_column() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table orders (
                id integer primary key,
                status_rank integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("orders");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "ranked_orders.sql",
            "
            select id
            from orders
            where case
                when @rank = 0 then status_rank
                else @rank
            end = status_rank
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "rank".to_string(),
                sql_names: vec!["@rank".to_string()],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn delete_returning_uses_where_params_and_returned_column_metadata() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table users (id integer primary key, name text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "delete_user.sql",
            "delete from users where id = ? returning id, name",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "id".to_string(),
                    field_name: "id".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "name".to_string(),
                    field_name: "name".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
        assert_eq!(
            project.queries[0].parameters,
            [Parameter {
                name: "param".to_string(),
                sql_names: vec![],
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn returning_star_expands_table_columns() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table users (
                id integer primary key autoincrement,
                name text not null,
                email text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "insert_user.sql",
            "insert into users (name, email) values (?, ?) returning *",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [
                Column {
                    name: "id".to_string(),
                    field_name: "id".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Column {
                    name: "name".to_string(),
                    field_name: "name".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
                Column {
                    name: "email".to_string(),
                    field_name: "email".to_string(),
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
        assert_eq!(
            project.queries[0].parameters,
            [
                Parameter {
                    name: "param".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "param_2".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
            ]
        );
    }

    #[test]
    fn coalesce_max_plus_literal_returns_i64_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table items (
                id integer primary key,
                org_id integer not null,
                item_type text not null,
                season integer not null,
                position integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("items");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "next_position.sql",
            "
            select coalesce(max(position), 0) + 1 as next_position
            from items
            where org_id = @org_id
              and item_type = @item_type
              and season is @season
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "next_position".to_string(),
                field_name: "next_position".to_string(),
                column_type: ValueType::I64,
                nullable: false,
            }]
        );

        let params = project.queries[0]
            .parameters
            .iter()
            .map(|param| {
                (
                    param.name.as_str(),
                    param.column_type.clone(),
                    param.nullable,
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            params,
            [
                ("org_id", ValueType::I64, false),
                ("item_type", ValueType::String, false),
                ("season", ValueType::I64, false),
            ]
        );
    }

    #[test]
    fn alias_bang_forces_result_column_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table users (id integer primary key, name text);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_users.sql",
            "select name as name! from users",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "name".to_string(),
                field_name: "name".to_string(),
                column_type: ValueType::String,
                nullable: false,
            }]
        );
        assert_eq!(project.queries[0].sql, "select name as name from users");
    }

    #[test]
    fn alias_question_forces_result_column_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table users (id integer primary key, name text not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("users");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_users.sql",
            "select name as name? from users",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "name".to_string(),
                field_name: "name".to_string(),
                column_type: ValueType::String,
                nullable: true,
            }]
        );
        assert_eq!(project.queries[0].sql, "select name as name from users");
    }

    #[test]
    fn case_with_int_literals_returns_i64_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key, active boolean not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select case when active then 1 else 0 end as registered from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "registered".to_string(),
                field_name: "registered".to_string(),
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn case_with_float_literals_returns_f64_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key, active boolean not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select case when active then 1.5 else 2.5 end as score from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "score".to_string(),
                field_name: "score".to_string(),
                column_type: ValueType::F64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn case_with_only_null_branches_falls_back_to_nullable_string() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key, active boolean not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select case when active then null else null end as unknown from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "unknown".to_string(),
                field_name: "unknown".to_string(),
                column_type: ValueType::String,
                nullable: true,
            }]
        );
    }

    #[test]
    fn case_with_exists_condition_returns_i64_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table seasons (
                id integer primary key,
                name text not null
            );
            create table events (
                id integer primary key,
                season_id integer not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("seasons");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_seasons.sql",
            "
            select
              case
                when exists(select 1 from events where events.season_id = seasons.id)
                then 1
                else 0
              end as registered
            from seasons
            ",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "registered".to_string(),
                field_name: "registered".to_string(),
                column_type: ValueType::I64,
                nullable: false,
            }]
        );
    }

    #[test]
    fn case_with_string_literals_returns_string_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key, active boolean not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select case when active then 'yes' else 'no' end as label from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "label".to_string(),
                field_name: "label".to_string(),
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn case_with_string_literals_containing_end_returns_string_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key, active boolean not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select case when active then 'THE END' else 'no END here' end as label from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "label".to_string(),
                field_name: "label".to_string(),
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn case_without_else_returns_nullable_branch_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key, active boolean not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select case when active then 1 end as maybe_val from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "maybe_val".to_string(),
                field_name: "maybe_val".to_string(),
                column_type: ValueType::I64,
                nullable: true,
            }]
        );
    }

    #[test]
    fn case_with_null_branch_returns_nullable_branch_type() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key, active boolean not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select case when active then 1 else null end as maybe_val from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "maybe_val".to_string(),
                field_name: "maybe_val".to_string(),
                column_type: ValueType::I64,
                nullable: true,
            }]
        );
    }

    #[test]
    fn case_with_mixed_branch_types_falls_back_to_nullable_string() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key, active boolean not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select case when active then 1 else 'a' end as mixed from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "mixed".to_string(),
                field_name: "mixed".to_string(),
                column_type: ValueType::String,
                nullable: true,
            }]
        );
    }

    #[test]
    fn nested_case_falls_back_to_nullable_string() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table t (
                id integer primary key,
                a boolean not null,
                b boolean not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select case when a then case when b then 1 else 0 end else 2 end as val from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "val".to_string(),
                field_name: "val".to_string(),
                column_type: ValueType::String,
                nullable: true,
            }]
        );
    }

    #[test]
    fn simple_case_with_string_literals_returns_string_non_nullable() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("create table t (id integer primary key, status integer not null);")
            .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select case status when 1 then 'active' when 2 then 'inactive' else 'unknown' end as label from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "label".to_string(),
                field_name: "label".to_string(),
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }

    #[test]
    fn case_with_column_branches_uses_schema_type_and_nullability() {
        let dir = tempdir().unwrap();
        let database = dir.path().join("app.sqlite3");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "
            create table t (
                id integer primary key,
                a text not null,
                b text not null
            );
            ",
        )
        .unwrap();
        drop(conn);

        let source_root = dir.path().join("src");
        let module_dir = source_root.join("things");
        fs::create_dir_all(&module_dir).unwrap();
        write_sql_file(
            &module_dir,
            "list_things.sql",
            "select case when id > 0 then a else b end as val from t",
        );

        let project = analyze_project(&Config {
            database,
            source_root,
            output: dir.path().join("generated"),
            target: Target::Rust,
            check: false,
            temporal: Default::default(),
        })
        .unwrap();

        assert_eq!(
            project.queries[0].columns,
            [Column {
                name: "val".to_string(),
                field_name: "val".to_string(),
                column_type: ValueType::String,
                nullable: false,
            }]
        );
    }
}
