//! The TypeScript emitter ([ADR 0011](../../docs/adr/0011-typescript-output-target.md)).
//! It renders `NAME.generated.ts` beside each `NAME.sql`, plus the shared
//! `marmot.ts`, `value_sets.ts` and `temporal.ts`. Generated code is already
//! formatted: two-space indent, double quotes, semicolons and trailing commas.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};

use heck::{ToLowerCamelCase, ToPascalCase};

use super::rust::{lower_sql_parameters, project_uses_temporal, sql_file_name, statement_label};
use crate::config::Config;
use crate::error::{Error, Result};
use crate::model::{
    Column, ConnectionAccess, Parameter, Project, Query, ReturnType, ScalarCardinality, ValueType,
    clean_identifier, is_rust_reserved_word,
};

const LINE_WIDTH: usize = 100;
const MARMOT_TS: &str = include_str!("typescript/marmot.ts");
const TEMPORAL_TS: &str = include_str!("typescript/temporal.ts");

/// A TypeScript string literal. Double quotes, unless the text holds more
/// double quotes than single ones, which is the formatter's choice too.
fn string_literal(value: &str) -> String {
    let doubles = value.matches('"').count();
    let singles = value.matches('\'').count();
    let quote = if doubles > singles { '\'' } else { '"' };
    let mut literal = String::from(quote);
    for c in value.chars() {
        match c {
            '\\' => literal.push_str("\\\\"),
            '\n' => literal.push_str("\\n"),
            '\r' => literal.push_str("\\r"),
            '\t' => literal.push_str("\\t"),
            c if c == quote => {
                literal.push('\\');
                literal.push(c);
            }
            c if c.is_control() => literal.push_str(&format!("\\u{{{:x}}}", c as u32)),
            c => literal.push(c),
        }
    }
    literal.push(quote);
    literal
}

/// `head item, item tail` on one line when it fits, otherwise one item per
/// line with a trailing comma. The result ends with a newline.
fn list(indent: &str, head: &str, items: &[String], tail: &str) -> String {
    let single = format!("{indent}{head}{}{tail}", items.join(", "));
    if items.is_empty() || single.len() <= LINE_WIDTH {
        return single + "\n";
    }
    let mut output = format!("{indent}{head}\n");
    for item in items {
        output.push_str(&format!("{indent}  {item},\n"));
    }
    output.push_str(&format!("{indent}{tail}\n"));
    output
}

fn call_statement(indent: &str, callee: &str, args: &[String]) -> String {
    list(indent, &format!("{callee}("), args, ");")
}

/// `prefix "a" | "b";`, or one `| "x"` per line when it does not fit.
fn union_declaration(prefix: &str, members: &[String]) -> String {
    let single = format!("{prefix} {};", members.join(" | "));
    if single.len() <= LINE_WIDTH {
        return single + "\n";
    }
    let mut output = format!("{prefix}\n");
    for (index, member) in members.iter().enumerate() {
        let end = if index + 1 == members.len() { ";" } else { "" };
        output.push_str(&format!("  | {member}{end}\n"));
    }
    output
}

/// `prefix["a", "b"];` where `prefix` ends with `= `.
fn array_declaration(prefix: &str, members: &[String]) -> String {
    list("", &format!("{prefix}["), members, "];")
}

fn ts_string_body(sql: &str) -> String {
    if sql.contains('\n') {
        let escaped = sql
            .replace('\\', "\\\\")
            .replace('`', "\\`")
            .replace('\r', "\\r")
            .replace("${", "\\${");
        format!("`{escaped}`")
    } else {
        string_literal(sql)
    }
}

/// ECMAScript reserved words, strict-mode reserved words and names a module
/// cannot rebind.
fn is_js_reserved_word(name: &str) -> bool {
    matches!(
        name,
        "break"
            | "case"
            | "catch"
            | "class"
            | "const"
            | "continue"
            | "debugger"
            | "default"
            | "delete"
            | "do"
            | "else"
            | "enum"
            | "export"
            | "extends"
            | "false"
            | "finally"
            | "for"
            | "function"
            | "if"
            | "import"
            | "in"
            | "instanceof"
            | "new"
            | "null"
            | "return"
            | "super"
            | "switch"
            | "this"
            | "throw"
            | "true"
            | "try"
            | "typeof"
            | "var"
            | "void"
            | "while"
            | "with"
            | "implements"
            | "interface"
            | "let"
            | "package"
            | "private"
            | "protected"
            | "public"
            | "static"
            | "yield"
            | "await"
            | "arguments"
            | "eval"
            | "undefined"
            | "NaN"
            | "Infinity"
    )
}

/// The camelCase function name for a SQL function name.
fn function_name(sql_name: &str) -> String {
    sql_name.to_lower_camel_case()
}

fn constant(name: &str, value: &str) -> String {
    let single = format!("const {name} = {value};");
    if value.starts_with('`') || single.len() <= LINE_WIDTH {
        single + "\n"
    } else {
        format!("const {name} =\n  {value};\n")
    }
}

fn adjacent_binding_path(query: &Query) -> PathBuf {
    query.source_path.with_extension("generated.ts")
}

fn normalize(path: &Path) -> PathBuf {
    let path = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let mut parts: Vec<Component<'_>> = Vec::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir if matches!(parts.last(), Some(Component::Normal(_))) => {
                parts.pop();
            }
            other => parts.push(other),
        }
    }
    parts.iter().collect()
}

/// The import path of `target` from a file in `from_dir`.
fn relative_import(from_dir: &Path, target: &Path) -> String {
    let from = normalize(from_dir);
    let target = normalize(target);
    let from_parts = from.components().collect::<Vec<_>>();
    let target_parts = target.components().collect::<Vec<_>>();
    let common = from_parts
        .iter()
        .zip(&target_parts)
        .take_while(|(a, b)| a == b)
        .count();
    let mut parts = vec!["..".to_string(); from_parts.len() - common];
    parts.extend(
        target_parts[common..]
            .iter()
            .map(|part| part.as_os_str().to_string_lossy().into_owned()),
    );
    let joined = parts.join("/");
    if joined.starts_with("..") {
        joined
    } else {
        format!("./{joined}")
    }
}

pub fn output_paths(config: &Config, project: &Project) -> BTreeSet<PathBuf> {
    let mut paths = project
        .queries
        .iter()
        .map(adjacent_binding_path)
        .collect::<BTreeSet<_>>();
    let has_value_sets = crate::value_sets::load_for(&config.source_root, config.target)
        .is_ok_and(|registry| !registry.owned.is_empty());
    let uses_temporal = project_uses_temporal(project) || config.temporal.emit_without_queries;
    if !project.queries.is_empty() || has_value_sets || uses_temporal {
        paths.insert(config.output.join("marmot.ts"));
    }
    if has_value_sets {
        paths.insert(config.output.join("value_sets.ts"));
    }
    if uses_temporal {
        paths.insert(config.output.join("temporal.ts"));
    }
    paths
}

pub(super) fn render_project(
    config: &Config,
    project: &Project,
    statement_labels: bool,
) -> Result<BTreeMap<PathBuf, String>> {
    let unsupported = |directive: &str, query: &Query| Error::UnsupportedForTypeScript {
        directive: directive.to_string(),
        query: query.name.clone(),
        path: query.source_path.clone(),
    };
    if let Some(definition) = project.scoped_ids.first() {
        return Err(Error::UnsupportedForTypeScript {
            directive: "scoped IDs (`-- produces:` and `-- consumes:`)".to_string(),
            query: definition
                .gates
                .first()
                .map(|gate| gate.query.name.clone())
                .unwrap_or_default(),
            path: definition
                .gates
                .first()
                .map(|gate| gate.query.source_path.clone())
                .unwrap_or_default(),
        });
    }
    for query in &project.queries {
        if query.emit_batch {
            return Err(unsupported("`-- batch`", query));
        }
        if query.column_substitution.is_some() {
            return Err(unsupported("`-- columns:`", query));
        }
        if query
            .parameters
            .iter()
            .any(|parameter| matches!(parameter.column_type, ValueType::ScopedId(_)))
        {
            return Err(unsupported("`-- consumes:`", query));
        }
        if query
            .columns
            .iter()
            .any(|column| matches!(column.column_type, ValueType::ScopedId(_)))
        {
            return Err(unsupported("`-- produces:`", query));
        }
        let mut names = vec![query.name.clone()];
        if is_scalar(query)
            && matches!(
                query.scalar_cardinality,
                ScalarCardinality::One | ScalarCardinality::Both
            )
        {
            names.push(format!("{}_one", query.name));
        }
        for name in names {
            let function = function_name(&name);
            if is_js_reserved_word(&function) {
                return Err(Error::InvalidTypeScript {
                    reason: format!(
                        "query {} in {} would generate the function `{function}`, a reserved word in JavaScript; rename the query",
                        query.name,
                        query.source_path.display()
                    ),
                });
            }
        }
        if query.return_type == ReturnType::Execute
            && query.connection_access == ConnectionAccess::Read
        {
            return Err(Error::InvalidTypeScript {
                reason: format!(
                    "query {} in {} is read-only but returns no rows; a statement without result columns needs a mutation connection",
                    query.name,
                    query.source_path.display()
                ),
            });
        }
    }

    let value_sets = crate::value_sets::load_for(&config.source_root, config.target)?;
    let mut by_module: BTreeMap<&str, Vec<&Query>> = BTreeMap::new();
    for query in &project.queries {
        by_module.entry(&query.module_name).or_default().push(query);
    }
    let mut desired = BTreeMap::new();
    for queries in by_module.into_values() {
        let path = adjacent_binding_path(queries[0]);
        let content = render_module(config, &value_sets, &queries, statement_labels)?;
        desired.insert(path, content);
    }
    let uses_temporal = project_uses_temporal(project) || config.temporal.emit_without_queries;
    if !project.queries.is_empty() || !value_sets.owned.is_empty() || uses_temporal {
        desired.insert(config.output.join("marmot.ts"), MARMOT_TS.to_string());
    }
    if !value_sets.owned.is_empty() {
        desired.insert(
            config.output.join("value_sets.ts"),
            render_value_sets(&value_sets)?,
        );
    }
    if uses_temporal {
        desired.insert(config.output.join("temporal.ts"), TEMPORAL_TS.to_string());
    }
    Ok(desired)
}

/// What one binding file imports, gathered while its queries render.
#[derive(Default)]
struct Imports {
    marmot: BTreeSet<(String, bool)>,
    temporal: BTreeSet<(String, bool)>,
    value_sets: BTreeSet<(String, bool)>,
    /// Module specifier to `(name, is_type)`.
    column_types: BTreeMap<String, BTreeSet<(String, bool)>>,
}

impl Imports {
    fn marmot(&mut self, name: &str) {
        self.marmot.insert((name.to_string(), false));
    }

    fn marmot_type(&mut self, name: &str) {
        self.marmot.insert((name.to_string(), true));
    }
}

/// Everything a binding file declares or imports at the top level, to catch two
/// things sharing a name.
#[derive(Default)]
struct Names {
    used: BTreeMap<String, String>,
    clashes: Vec<String>,
}

impl Names {
    fn claim(&mut self, name: &str, owner: impl Into<String>) {
        let owner = owner.into();
        if let Some(first) = self.used.get(name) {
            if *first != owner {
                self.clashes.push(format!("{name} ({first} and {owner})"));
            }
        } else {
            self.used.insert(name.to_string(), owner);
        }
    }
}

fn is_scalar(query: &Query) -> bool {
    query.return_type == ReturnType::Rows && query.columns.len() == 1
}

fn render_module(
    config: &Config,
    value_sets: &crate::value_sets::Registry,
    queries: &[&Query],
    statement_labels: bool,
) -> Result<String> {
    let file = normalize(&queries[0].source_path.with_extension("generated.ts"));
    let file_dir = file.parent().unwrap_or(&file).to_path_buf();
    let mut imports = Imports::default();
    let mut names = Names::default();
    let mut body = String::new();
    let mut column_decoders = BTreeMap::new();

    for query in queries {
        for column in &query.columns {
            match &column.column_type {
                ValueType::ValueSet(set)
                    if !value_sets.owned.iter().any(|owned| {
                        owned.name == set.name && owned.declaration_path == set.declaration_path
                    }) =>
                {
                    return Err(Error::InvalidTypeScript {
                        reason: format!(
                            "query {} uses value set {} from {}, which is imported; the TypeScript target needs the set declared in this owner's own value_sets.toml",
                            query.name,
                            set.name,
                            set.declaration_path.display()
                        ),
                    });
                }
                ValueType::ColumnType(column_type) => {
                    column_decoders.insert(column_type.name.clone(), column_type.clone());
                }
                _ => {}
            }
        }
        for parameter in &query.parameters {
            if let ValueType::ValueSet(set) = &parameter.column_type
                && !value_sets.owned.iter().any(|owned| {
                    owned.name == set.name && owned.declaration_path == set.declaration_path
                })
            {
                return Err(Error::InvalidTypeScript {
                    reason: format!(
                        "query {} uses value set {} from {}, which is imported; the TypeScript target needs the set declared in this owner's own value_sets.toml",
                        query.name,
                        set.name,
                        set.declaration_path.display()
                    ),
                });
            }
        }
    }

    // Local decoders for column types, declared before the queries that use them.
    for column_type in column_decoders.values() {
        let storage = decoder_name(&column_type.storage, &mut imports);
        let decoder = format!("decode{}", column_type.name);
        names.claim(&decoder, format!("column type {}", column_type.name));
        imports
            .column_types
            .entry(column_type.module.clone())
            .or_default()
            .insert((column_type.parse.clone(), false));
        imports.marmot("parsed");
        body.push_str(&format!(
            "const {decoder} = parsed({storage}, {});\n\n",
            column_type.parse
        ));
    }

    for query in queries {
        body.push_str(&render_query(
            query,
            &mut imports,
            &mut names,
            statement_labels,
        ));
        body.push('\n');
    }

    let connections = [
        (ConnectionAccess::Read, "ReadConnection"),
        (ConnectionAccess::Mutation, "MutationConnection"),
    ];
    for (access, name) in connections {
        if queries
            .iter()
            .any(|query| query.connection_access == access)
        {
            imports.marmot_type(name);
        }
    }

    for (module, items) in [
        ("marmot.ts", &imports.marmot),
        ("temporal.ts", &imports.temporal),
        ("value_sets.ts", &imports.value_sets),
    ] {
        for (name, _) in items {
            names.claim(name, format!("import from {module}"));
        }
    }
    for (module, items) in &imports.column_types {
        for (name, _) in items {
            names.claim(name, format!("import from {module}"));
        }
    }
    if !names.clashes.is_empty() {
        return Err(Error::InvalidTypeScript {
            reason: format!(
                "{}: generated names collide: {}",
                queries[0].source_path.display(),
                names.clashes.join(", ")
            ),
        });
    }

    let sql_file = sql_file_name(queries[0]);
    let mut output = format!("// @generated by Marmot from {sql_file}. Do not edit by hand.\n");
    let mut statements = Vec::new();
    statements.push(import_statement(
        &imports.marmot,
        &relative_import(&file_dir, &config.output.join("marmot.ts")),
    ));
    if !imports.temporal.is_empty() {
        statements.push(import_statement(
            &imports.temporal,
            &relative_import(&file_dir, &config.output.join("temporal.ts")),
        ));
    }
    if !imports.value_sets.is_empty() {
        statements.push(import_statement(
            &imports.value_sets,
            &relative_import(&file_dir, &config.output.join("value_sets.ts")),
        ));
    }
    for (module, items) in &imports.column_types {
        statements.push(import_statement(items, module));
    }
    for statement in statements {
        output.push_str(&statement);
    }
    output.push('\n');
    output.push_str(&body);
    // One blank line separates declarations; the file ends after the last one.
    while output.ends_with("\n\n") {
        output.pop();
    }
    Ok(output)
}

fn import_statement(items: &BTreeSet<(String, bool)>, specifier: &str) -> String {
    let mut sorted = items.iter().collect::<Vec<_>>();
    sorted.sort_by_key(|(name, _)| name.to_ascii_lowercase());
    let specifiers = sorted
        .into_iter()
        .map(|(name, is_type)| {
            if *is_type {
                format!("type {name}")
            } else {
                name.clone()
            }
        })
        .collect::<Vec<_>>();
    list(
        "",
        "import { ",
        &specifiers,
        &format!(" }} from {};", string_literal(specifier)),
    )
    .replacen("import { \n", "import {\n", 1)
    .replace("\n } from", "\n} from")
}

/// The decoder expression's function name for a storage or result type.
fn decoder_name(value_type: &ValueType, imports: &mut Imports) -> String {
    let helper = |imports: &mut Imports, name: &str| {
        imports.marmot(name);
        name.to_string()
    };
    match value_type {
        ValueType::I64 | ValueType::ScopedId(_) => helper(imports, "decodeInteger"),
        ValueType::F64 => helper(imports, "decodeReal"),
        ValueType::Bool => helper(imports, "decodeBoolean"),
        ValueType::String => helper(imports, "decodeText"),
        ValueType::Bytes => helper(imports, "decodeBlob"),
        ValueType::Value => helper(imports, "decodeValue"),
        ValueType::DbDate => {
            imports.temporal.insert(("decodeDbDate".to_string(), false));
            "decodeDbDate".to_string()
        }
        ValueType::DbDateTime => {
            imports
                .temporal
                .insert(("decodeDbDateTime".to_string(), false));
            "decodeDbDateTime".to_string()
        }
        ValueType::ValueSet(set) => {
            let name = format!("decode{}", set.name);
            imports.value_sets.insert((name.clone(), false));
            name
        }
        ValueType::ColumnType(column_type) => format!("decode{}", column_type.name),
    }
}

/// The TypeScript type of a value, without nullability.
fn ts_type(value_type: &ValueType, imports: &mut Imports) -> String {
    match value_type {
        ValueType::I64 | ValueType::F64 | ValueType::ScopedId(_) => "number".to_string(),
        ValueType::Bool => "boolean".to_string(),
        ValueType::String => "string".to_string(),
        ValueType::Bytes => "Uint8Array".to_string(),
        ValueType::Value => {
            imports.marmot_type("SqlValue");
            "SqlValue".to_string()
        }
        ValueType::DbDate => {
            imports.temporal.insert(("DbDate".to_string(), true));
            "DbDate".to_string()
        }
        ValueType::DbDateTime => {
            imports.temporal.insert(("DbDateTime".to_string(), true));
            "DbDateTime".to_string()
        }
        ValueType::ValueSet(set) => {
            imports.value_sets.insert((set.name.clone(), true));
            set.name.clone()
        }
        ValueType::ColumnType(column_type) => {
            imports
                .column_types
                .entry(column_type.module.clone())
                .or_default()
                .insert((column_type.name.clone(), true));
            column_type.name.clone()
        }
    }
}

fn with_null(type_text: String, nullable: bool) -> String {
    if nullable {
        format!("{type_text} | null")
    } else {
        type_text
    }
}

fn array_of(type_text: &str) -> String {
    if type_text.contains(' ') {
        format!("({type_text})[]")
    } else {
        format!("{type_text}[]")
    }
}

fn decode_expression(
    column: &crate::model::Column,
    query: &Query,
    index: usize,
    imports: &mut Imports,
) -> (String, Vec<String>) {
    let decoder = decoder_name(&column.column_type, imports);
    let site = [
        string_literal(&query.name),
        string_literal(&column.name),
        format!("row[{index}]"),
    ];
    if column.nullable {
        imports.marmot("decodeNullable");
        let mut args = vec![decoder];
        args.extend(site);
        ("decodeNullable".to_string(), args)
    } else {
        let mut args = Vec::new();
        args.extend(site);
        (decoder, args)
    }
}

fn decoder_signature(name: &str, return_type: &str) -> String {
    list(
        "",
        &format!("function {name}("),
        &["row: readonly unknown[]".to_string()],
        &format!("): {return_type} {{"),
    )
}

fn parameter_name(parameter: &Parameter) -> &str {
    parameter
        .name
        .strip_suffix('_')
        .filter(|name| is_rust_reserved_word(name))
        .unwrap_or(&parameter.name)
}

fn field_name(column: &Column) -> String {
    let name = clean_identifier(&column.name);
    if name.is_empty() {
        return column.field_name.clone();
    }
    // In object literals this spelling otherwise changes the prototype.
    if name == "__proto__" {
        return "[\"__proto__\"]".to_string();
    }
    name
}

fn render_query(
    query: &Query,
    imports: &mut Imports,
    names: &mut Names,
    statement_labels: bool,
) -> String {
    let lowered = lower_sql_parameters(query);
    let pascal = query.name.to_pascal_case();
    let sql_const = format!("{}_SQL", query.name.to_uppercase());
    let label = statement_label(query, statement_labels);
    let sql = ts_string_body(&format!("{label}{}", lowered.sql));
    let owner = format!("query {}", query.name);
    names.claim(&sql_const, &owner);

    let mut output = String::new();
    let has_params = !query.parameters.is_empty();
    let params_type = format!("{pascal}Params");
    if has_params {
        names.claim(&params_type, &owner);
        output.push_str(&format!("export interface {params_type} {{\n"));
        for parameter in &query.parameters {
            let type_text = ts_type(&parameter.column_type, imports);
            output.push_str(&format!(
                "  readonly {}: {};\n",
                parameter_name(parameter),
                with_null(type_text, parameter.nullable)
            ));
        }
        output.push_str("}\n\n");
    }
    output.push_str(&constant(&sql_const, &sql));
    output.push('\n');

    let bindings = lowered
        .bindings
        .iter()
        .map(|parameter: &&Parameter| format!("params.{}", parameter_name(parameter)))
        .collect::<Vec<_>>();
    let mut call_args = vec![sql_const.clone()];
    call_args.extend(bindings);

    let connection_type = match query.connection_access {
        ConnectionAccess::Read => "ReadConnection",
        ConnectionAccess::Mutation => "MutationConnection",
    };
    let mut signature_params = vec![format!("conn: {connection_type}")];
    if has_params {
        signature_params.push(format!("params: {params_type}"));
    }

    let signature = |name: &str, return_type: &str| {
        list(
            "",
            &format!("export function {name}("),
            &signature_params,
            &format!("): {return_type} {{"),
        )
    };

    if query.return_type == ReturnType::Execute {
        let name = function_name(&query.name);
        names.claim(&name, &owner);
        output.push_str(&signature(&name, "number"));
        output.push_str(&call_statement("  ", "return conn.run", &call_args));
        output.push_str("}\n");
        return output;
    }

    // Rows: a decoder, then the functions that use it.
    let decoder_fn;
    let row_type;
    if is_scalar(query) {
        let column = &query.columns[0];
        row_type = with_null(ts_type(&column.column_type, imports), column.nullable);
        decoder_fn = format!("decode{pascal}");
        names.claim(&decoder_fn, &owner);
        output.push_str(&decoder_signature(&decoder_fn, &row_type));
        let (callee, args) = decode_expression(column, query, 0, imports);
        output.push_str(&call_statement("  ", &format!("return {callee}"), &args));
        output.push_str("}\n\n");
    } else {
        let row_name = format!("{pascal}Row");
        decoder_fn = format!("decode{pascal}Row");
        names.claim(&row_name, &owner);
        names.claim(&decoder_fn, &owner);
        output.push_str(&format!("export interface {row_name} {{\n"));
        for column in &query.columns {
            let type_text = ts_type(&column.column_type, imports);
            output.push_str(&format!(
                "  readonly {}: {};\n",
                field_name(column),
                with_null(type_text, column.nullable)
            ));
        }
        output.push_str("}\n\n");
        output.push_str(&decoder_signature(&decoder_fn, &row_name));
        output.push_str("  return {\n");
        for (index, column) in query.columns.iter().enumerate() {
            let (callee, args) = decode_expression(column, query, index, imports);
            output.push_str(&list(
                "    ",
                &format!("{}: {callee}(", field_name(column)),
                &args,
                "),",
            ));
        }
        output.push_str("  };\n}\n\n");
        row_type = row_name;
    }

    let values_call = |output: &mut String| {
        output.push_str(&list("  ", "const rows = conn.values(", &call_args, ");"));
    };

    let scalar = is_scalar(query);
    let many_name = function_name(&query.name);
    if query.scalar_cardinality == ScalarCardinality::Inferred {
        names.claim(&many_name, &owner);
        names.claim("globalThis", "JavaScript global");
        output.push_str(&signature(&many_name, &format!("{row_type} | undefined")));
        values_call(&mut output);
        let error = string_literal(&format!("{}: expected at most one row", query.name));
        output.push_str(&format!(
            "  if (rows.length > 1) {{\n    throw new globalThis.Error({error});\n  }}\n  const [row] = rows;\n  return row === undefined ? undefined : {decoder_fn}(row);\n}}\n"
        ));
        return output;
    }
    if !scalar || query.scalar_cardinality != ScalarCardinality::One {
        names.claim(&many_name, &owner);
        output.push_str(&signature(&many_name, &array_of(&row_type)));
        values_call(&mut output);
        output.push_str(&format!("  return rows.map({decoder_fn});\n}}\n"));
    }
    if scalar && query.scalar_cardinality != ScalarCardinality::Many {
        let one_name = function_name(&format!("{}_one", query.name));
        names.claim(&one_name, &owner);
        if query.scalar_cardinality == ScalarCardinality::Both {
            output.push('\n');
        }
        imports.marmot("firstRow");
        output.push_str(&signature(&one_name, &row_type));
        values_call(&mut output);
        output.push_str(&format!(
            "  return {decoder_fn}(firstRow({}, rows));\n}}\n",
            string_literal(&query.name)
        ));
    }
    output
}

/// The TypeScript form of `value_sets.ts`: a literal union, its values and a
/// decoder that checks a stored value against them.
fn render_value_sets(registry: &crate::value_sets::Registry) -> Result<String> {
    let mut output = concat!(
        "// @generated by Marmot from value_sets.toml. Do not edit by hand.\n",
        "import { MarmotDecodeError } from \"./marmot.ts\";\n",
    )
    .to_string();
    // Every export a set derives must be unique across the file, imports included.
    let mut exports = BTreeMap::from([("MarmotDecodeError".to_string(), "its import".to_string())]);
    for set in &registry.owned {
        let name = &set.name;
        let lower = lower_first(name);
        for export in [
            name.clone(),
            format!("{lower}Values"),
            format!("decode{name}"),
        ] {
            if let Some(first) = exports.insert(export.clone(), format!("set {name}")) {
                return Err(crate::value_sets::invalid(format!(
                    "set {name} and {first} both generate {export} in value_sets.ts; rename one"
                )));
            }
        }
    }
    for set in &registry.owned {
        let name = &set.name;
        let literals = set
            .values
            .iter()
            .map(|value| string_literal(value))
            .collect::<Vec<_>>();
        let lower = lower_first(name);
        output.push('\n');
        output.push_str(&union_declaration(
            &format!("export type {name} ="),
            &literals,
        ));
        output.push('\n');
        output.push_str(&array_declaration(
            &format!("export const {lower}Values: readonly {name}[] = "),
            &literals,
        ));
        output.push_str(&format!(
            "\nexport function decode{name}(query: string, column: string, value: unknown): {name} {{\n  switch (value) {{\n"
        ));
        for literal in &literals {
            output.push_str(&format!("    case {literal}:\n"));
        }
        let expected = set
            .values
            .iter()
            .map(|value| string_literal(value))
            .collect::<Vec<_>>()
            .join(", ");
        output.push_str("      return value;\n    default:\n");
        output.push_str(&call_statement(
            "      ",
            "throw new MarmotDecodeError",
            &[
                "query".to_string(),
                "column".to_string(),
                "value".to_string(),
                string_literal(&format!("expected one of {expected}")),
            ],
        ));
        output.push_str("  }\n}\n");
    }
    Ok(output)
}

fn lower_first(name: &str) -> String {
    let mut chars = name.chars();
    chars
        .next()
        .map(|first| first.to_ascii_lowercase().to_string() + chars.as_str())
        .unwrap_or_default()
}
