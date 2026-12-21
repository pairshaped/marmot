use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::process::Command;

use heck::ToPascalCase;

use crate::config::Config;
use crate::error::{Error, Result};
use crate::model::{
    ConnectionAccess, Parameter, Project, Query, ReturnType, ScalarCardinality, ValueType,
};
use crate::sqlite::tokenize::{Token, tokenize_spans};

/// The shared temporal module file and the declaration file beside it.
struct TemporalOutput {
    module_file: PathBuf,
    declaration_file: PathBuf,
    name: String,
}

/// Render every Rust file this project owns: one `x.generated.rs` beside each
/// `x.sql`, plus the fixed shared temporal module and its declaration when
/// Marmot emits the temporal module. The project supplies the temporal module
/// when `[tools.marmot.temporal].output` is omitted.
pub(super) fn render_project(
    config: &Config,
    project: &Project,
    serialize_modules: &BTreeSet<String>,
    public_bindings: Option<&BTreeMap<String, BTreeSet<String>>>,
    no_debug_bindings: &BTreeMap<String, BTreeSet<String>>,
    statement_labels: bool,
) -> Result<BTreeMap<PathBuf, String>> {
    let mut by_module: BTreeMap<&str, Vec<&Query>> = BTreeMap::new();
    for query in &project.queries {
        by_module.entry(&query.module_name).or_default().push(query);
    }
    let uses_temporal = project_uses_temporal(project) || config.temporal.emit_without_queries;
    let temporal_module = config.temporal.module.as_deref();
    if let Some(module) = temporal_module {
        validate_temporal_module(module)?;
    }
    if uses_temporal && temporal_module.is_none() {
        return Err(Error::TemporalModuleNotConfigured);
    }
    let temporal_output = temporal_output(config, uses_temporal)?;

    let mut desired = BTreeMap::new();
    if !project.scoped_ids.is_empty() {
        desired.insert(
            config.output.join("scoped_ids.rs"),
            render_scoped_ids(config, project, public_bindings.is_some(), statement_labels),
        );
    }
    let value_sets = crate::value_sets::load(&config.source_root)?;
    value_sets.validate_rust_bindings(project)?;
    if !value_sets.owned.is_empty() {
        desired.insert(
            config.output.join("value_sets.rs"),
            crate::value_sets::render(&value_sets),
        );
    }
    if let Some(bindings) = public_bindings {
        for module in bindings.keys() {
            if !by_module.contains_key(module.as_str()) {
                return Err(Error::InvalidBindingVisibility {
                    reason: format!("unknown SQL module {module}"),
                });
            }
        }
    }
    for module in no_debug_bindings.keys() {
        if !by_module.contains_key(module.as_str()) {
            return Err(Error::InvalidBindingDebug {
                reason: format!("unknown SQL module {module}"),
            });
        }
    }
    for (module, queries) in by_module {
        let path = adjacent_binding_path(queries[0]);
        let mut content = render_module(
            &sql_file_name(queries[0]),
            queries,
            temporal_module,
            statement_labels,
        )?;
        if serialize_modules.contains(module) {
            content = add_serialize_to_row_structs(content);
        }
        if let Some(bindings) = no_debug_bindings.get(module) {
            omit_debug_from_structs(&mut content, bindings)?;
        }
        if let Some(bindings) = public_bindings {
            content = super::visibility::apply(
                &content,
                bindings.get(module).unwrap_or(&BTreeSet::new()),
            )?;
        }
        desired.insert(path, content);
    }
    if let Some(temporal) = temporal_output {
        let declaration = if uses_temporal {
            format!("pub mod {};\n", temporal.name)
        } else {
            String::new()
        };
        desired.insert(temporal.declaration_file, declaration);
        if uses_temporal {
            desired.insert(temporal.module_file, render_temporal_module().to_string());
        }
    }
    format_generated_files(&mut desired)?;
    Ok(desired)
}

/// The paths a project writes, for collision checks between targets.
pub fn output_paths(config: &Config, project: &Project) -> BTreeSet<PathBuf> {
    let mut paths = project
        .queries
        .iter()
        .map(adjacent_binding_path)
        .collect::<BTreeSet<_>>();
    if config.source_root.join("value_sets.toml").is_file() {
        paths.insert(config.output.join("value_sets.rs"));
    }
    if !project.scoped_ids.is_empty() {
        paths.insert(config.output.join("scoped_ids.rs"));
    }
    let uses_temporal = project_uses_temporal(project) || config.temporal.emit_without_queries;
    if let Ok(Some(temporal)) = temporal_output(config, uses_temporal) {
        paths.insert(temporal.declaration_file);
        if uses_temporal {
            paths.insert(temporal.module_file);
        }
    }
    paths
}

pub(super) fn adjacent_binding_path(query: &Query) -> PathBuf {
    query.source_path.with_extension("generated.rs")
}

fn validate_temporal_module(module: &str) -> Result<()> {
    let valid = !matches!(module.split("::").next(), Some("self" | "super"))
        && module.split("::").all(|segment| {
            let mut chars = segment.chars();
            chars
                .next()
                .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
                && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        })
        && module.split("::").count() > 1;
    if valid {
        Ok(())
    } else {
        Err(Error::InvalidTemporalConfig {
            reason: format!(
                "module `{module}` must be an absolute path such as crate::generated::sql::temporal"
            ),
        })
    }
}

/// The temporal config is shared by every target of a multi-database project,
/// but only one shared folder can hold the module. A target that doesn't use
/// temporal types and doesn't own the configured folder simply emits nothing.
fn temporal_output(config: &Config, uses_temporal: bool) -> Result<Option<TemporalOutput>> {
    let Some(file) = &config.temporal.output else {
        if config.temporal.emit_without_queries {
            return Err(Error::InvalidTemporalConfig {
                reason: "emit_without_queries requires output".to_string(),
            });
        }
        return Ok(None);
    };
    let Some(module) = config.temporal.module.as_deref() else {
        return Err(Error::InvalidTemporalConfig {
            reason: "output requires module".to_string(),
        });
    };
    let name = module.rsplit("::").next().unwrap_or_default().to_string();
    let invalid = |reason: String| Err(Error::InvalidTemporalConfig { reason });
    if file.file_stem().and_then(|stem| stem.to_str()) != Some(name.as_str())
        || file.extension().and_then(|extension| extension.to_str()) != Some("rs")
    {
        return invalid(format!(
            "output must be named {name}.rs to match module {module}"
        ));
    }
    let parent_matches = match (
        std::path::absolute(file),
        std::path::absolute(&config.output),
    ) {
        (Ok(file), Ok(output)) => file.parent() == Some(output.as_path()),
        _ => false,
    };
    if !parent_matches && !uses_temporal {
        return Ok(None);
    }
    if !parent_matches {
        return invalid(format!(
            "output {} must be directly inside the shared output folder {}",
            file.display(),
            config.output.display()
        ));
    }
    Ok(Some(TemporalOutput {
        module_file: config.output.join(format!("{name}.rs")),
        declaration_file: config.output.join("mod.rs"),
        name,
    }))
}

fn format_generated_files(desired: &mut BTreeMap<PathBuf, String>) -> Result<()> {
    if desired.is_empty() {
        return Ok(());
    }
    let staged = tempfile::tempdir().map_err(|source| Error::CreateDir {
        path: std::env::temp_dir(),
        source,
    })?;
    let mut format_paths = Vec::new();
    for (index, content) in desired.values().enumerate() {
        let staged_path = staged.path().join(format!("{index}.rs"));
        fs::write(&staged_path, content).map_err(|source| Error::WriteFile {
            path: staged_path.clone(),
            source,
        })?;
        format_paths.push(staged_path);
    }
    let formatted = Command::new("rustfmt")
        .arg("--edition")
        .arg("2024")
        .arg("--config")
        .arg("skip_children=true")
        .args(&format_paths)
        .output()
        .map_err(|error| Error::FormatGeneratedOutput {
            reason: error.to_string(),
        })?;
    if !formatted.status.success() {
        return Err(Error::FormatGeneratedOutput {
            reason: String::from_utf8_lossy(&formatted.stderr).into_owned(),
        });
    }
    for (content, staged_path) in desired.values_mut().zip(format_paths) {
        *content = fs::read_to_string(&staged_path).map_err(|source| Error::ReadFile {
            path: staged_path,
            source,
        })?;
    }
    Ok(())
}

fn add_serialize_to_row_structs(content: String) -> String {
    content.replace(
        "#[derive(Debug, Clone, PartialEq)]\npub struct ",
        "#[derive(Debug, Clone, PartialEq, serde::Serialize)]\npub struct ",
    )
}

fn omit_debug_from_structs(source: &mut String, names: &BTreeSet<String>) -> Result<()> {
    use syn::spanned::Spanned as _;

    let syntax = syn::parse_file(source).map_err(|error| Error::InvalidBindingDebug {
        reason: error.to_string(),
    })?;
    let mut line_offsets = vec![0];
    line_offsets.extend(source.match_indices('\n').map(|(index, _)| index + 1));

    let mut remaining = names.clone();
    let mut removals = Vec::new();
    for item in syntax.items {
        let syn::Item::Struct(item) = item else {
            continue;
        };
        let name = item.ident.to_string();
        if !remaining.remove(&name) {
            continue;
        }
        let attribute = item
            .attrs
            .iter()
            .find(|attr| attr.path().is_ident("derive"))
            .ok_or_else(|| Error::InvalidBindingDebug {
                reason: format!("{name} does not derive Debug"),
            })?;
        let span = attribute.span();
        let start = line_offsets[span.start().line - 1] + span.start().column;
        let end = line_offsets[span.end().line - 1] + span.end().column;
        match &source[start..end] {
            "#[derive(Debug)]" => removals.push(start..end),
            derive if derive.starts_with("#[derive(Debug, ") => {
                removals.push(start + "#[derive(".len()..start + "#[derive(Debug, ".len());
            }
            _ => {
                return Err(Error::InvalidBindingDebug {
                    reason: format!("{name} does not derive Debug"),
                });
            }
        }
    }
    if let Some(name) = remaining.first() {
        return Err(Error::InvalidBindingDebug {
            reason: format!("unknown generated struct {name}"),
        });
    }
    for range in removals.into_iter().rev() {
        source.replace_range(range, "");
    }
    Ok(())
}

fn render_temporal_module() -> &'static str {
    r#"// This file is generated by Marmot. Do not edit by hand.
#![allow(dead_code)]

use std::fmt;
use std::str::FromStr;

use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DbDate(String);

impl DbDate {
    pub fn new(value: impl Into<String>) -> Result<Self, TemporalParseError> {
        let value = value.into();
        validate_date(&value)?;
        Ok(Self(value))
    }

    pub fn from_unchecked(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<DbDate> for DbDate {
    fn as_ref(&self) -> &DbDate {
        self
    }
}

impl fmt::Display for DbDate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for DbDate {
    type Err = TemporalParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

impl FromSql for DbDate {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        let value = value.as_str()?;
        Self::new(value).map_err(FromSqlError::other)
    }
}

impl ToSql for DbDate {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::from(self.0.as_str()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DbDateTime(String);

impl DbDateTime {
    pub fn new(value: impl Into<String>) -> Result<Self, TemporalParseError> {
        let value = value.into();
        validate_datetime(&value)?;
        Ok(Self(value))
    }

    pub fn from_unchecked(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<DbDateTime> for DbDateTime {
    fn as_ref(&self) -> &DbDateTime {
        self
    }
}

impl fmt::Display for DbDateTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for DbDateTime {
    type Err = TemporalParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

impl FromSql for DbDateTime {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        let value = value.as_str()?;
        Self::new(value).map_err(FromSqlError::other)
    }
}

impl ToSql for DbDateTime {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::from(self.0.as_str()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemporalParseError {
    value: String,
    expected: &'static str,
}

impl fmt::Display for TemporalParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid temporal value {:?}; expected {}", self.value, self.expected)
    }
}

impl std::error::Error for TemporalParseError {}

#[derive(Debug)]
struct TemporalFieldError {
    field: &'static str,
    source: rusqlite::Error,
}

impl fmt::Display for TemporalFieldError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let rusqlite::Error::FromSqlConversionFailure(_, _, source) = &self.source
            && let Some(source) = source.downcast_ref::<TemporalParseError>()
        {
            return write!(
                f,
                "invalid temporal value for {}: {:?}; expected {}",
                self.field, source.value, source.expected
            );
        }
        write!(
            f,
            "could not decode temporal field {:?}: {}",
            self.field, self.source
        )
    }
}

impl std::error::Error for TemporalFieldError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

pub fn with_field<T>(
    result: rusqlite::Result<T>,
    field: &'static str,
    index: usize,
) -> rusqlite::Result<T> {
    result.map_err(|source| {
        let data_type = match &source {
            rusqlite::Error::FromSqlConversionFailure(_, data_type, _) => *data_type,
            _ => return source,
        };
        rusqlite::Error::FromSqlConversionFailure(
            index,
            data_type,
            Box::new(TemporalFieldError { field, source }),
        )
    })
}

fn validate_datetime(value: &str) -> Result<(), TemporalParseError> {
    let bytes = value.as_bytes();
    let valid_fraction = value.len() == 19
        || ((21..=29).contains(&value.len())
            && bytes.get(19) == Some(&b'.')
            && bytes[20..].iter().all(u8::is_ascii_digit));
    if !valid_fraction || bytes.get(10) != Some(&b' ') || !value.is_ascii() {
        return Err(temporal_error(value, "YYYY-MM-DD HH:MM:SS[.fraction]"));
    }
    validate_date(&value[..10]).map_err(|_| temporal_error(value, "YYYY-MM-DD HH:MM:SS"))?;
    let bytes = value.as_bytes();
    if bytes.get(13) != Some(&b':') || bytes.get(16) != Some(&b':') {
        return Err(temporal_error(value, "YYYY-MM-DD HH:MM:SS"));
    }
    let hour = parse_two_digits(value, 11, "YYYY-MM-DD HH:MM:SS")?;
    let minute = parse_two_digits(value, 14, "YYYY-MM-DD HH:MM:SS")?;
    let second = parse_two_digits(value, 17, "YYYY-MM-DD HH:MM:SS")?;
    if hour > 23 || minute > 59 || second > 59 {
        return Err(temporal_error(value, "YYYY-MM-DD HH:MM:SS"));
    }
    Ok(())
}

fn validate_date(value: &str) -> Result<(), TemporalParseError> {
    if value.len() != 10 {
        return Err(temporal_error(value, "YYYY-MM-DD"));
    }
    let bytes = value.as_bytes();
    if bytes.get(4) != Some(&b'-') || bytes.get(7) != Some(&b'-') {
        return Err(temporal_error(value, "YYYY-MM-DD"));
    }
    let year = parse_four_digits(value, 0, "YYYY-MM-DD")?;
    let month = parse_two_digits(value, 5, "YYYY-MM-DD")?;
    let day = parse_two_digits(value, 8, "YYYY-MM-DD")?;
    if month == 0 || month > 12 || day == 0 || day > days_in_month(year, month) {
        return Err(temporal_error(value, "YYYY-MM-DD"));
    }
    Ok(())
}

fn parse_four_digits(value: &str, start: usize, expected: &'static str) -> Result<u32, TemporalParseError> {
    let slice = value.get(start..start + 4).ok_or_else(|| temporal_error(value, expected))?;
    if !slice.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(temporal_error(value, expected));
    }
    Ok(slice.parse().expect("four ASCII digits should parse as u32"))
}

fn parse_two_digits(value: &str, start: usize, expected: &'static str) -> Result<u32, TemporalParseError> {
    let slice = value.get(start..start + 2).ok_or_else(|| temporal_error(value, expected))?;
    if !slice.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(temporal_error(value, expected));
    }
    Ok(slice.parse().expect("two ASCII digits should parse as u32"))
}

fn days_in_month(year: u32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

fn is_leap_year(year: u32) -> bool {
    (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400)
}

fn temporal_error(value: &str, expected: &'static str) -> TemporalParseError {
    TemporalParseError {
        value: value.to_string(),
        expected,
    }
}
"#
}

pub(super) fn sql_file_name(query: &Query) -> String {
    query
        .source_path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn render_module(
    sql_file: &str,
    queries: Vec<&Query>,
    temporal_module: Option<&str>,
    statement_labels: bool,
) -> Result<String> {
    validate_generated_names(&queries)?;
    let import_macros = render_import_macros(&queries);
    let connection_import = if queries
        .iter()
        .any(|query| query.connection_access == ConnectionAccess::Read)
    {
        "Connection, "
    } else {
        ""
    };
    let temporal_import = match temporal_module {
        Some(module) if queries.iter().any(|query| query_uses_temporal(query)) => {
            format!("use {module} as temporal;\n")
        }
        _ => String::new(),
    };
    let mutation_connection = if queries
        .iter()
        .any(|query| query.connection_access == ConnectionAccess::Mutation)
    {
        "use marmot::MutationConnection;\n\n".to_owned()
    } else {
        String::new()
    };
    let mut output = format!(
        "// @generated by Marmot from {sql_file}. Do not edit by hand.\n\
         #![allow(dead_code)]\n\
         use rusqlite::{{{import_macros}{connection_import}Result}};\n\
         {temporal_import}\n\
         {mutation_connection}",
    );
    for query in queries {
        output.push_str(&render_query(query, statement_labels));
        output.push('\n');
    }

    Ok(output)
}

pub(super) fn project_uses_temporal(project: &Project) -> bool {
    project.queries.iter().any(query_uses_temporal)
}

fn query_uses_temporal(query: &Query) -> bool {
    query
        .parameters
        .iter()
        .any(|param| value_type_is_temporal(&param.column_type))
        || query
            .columns
            .iter()
            .any(|column| value_type_is_temporal(&column.column_type))
}

fn value_type_is_temporal(value_type: &ValueType) -> bool {
    matches!(
        value_type.storage(),
        ValueType::DbDate | ValueType::DbDateTime
    )
}

fn validate_generated_names(queries: &[&Query]) -> Result<()> {
    let mut generated_function_names = BTreeSet::new();
    let mut duplicate_query_names = BTreeSet::new();
    for query in queries {
        for generated_name in generated_function_names_for(query) {
            if !generated_function_names.insert(generated_name.clone()) {
                duplicate_query_names.insert(generated_name);
            }
        }
    }
    if !duplicate_query_names.is_empty() {
        return Err(Error::DuplicateQueryNames {
            names: duplicate_query_names.into_iter().collect(),
        });
    }

    let mut emitted_row_types: BTreeSet<String> = BTreeSet::new();
    let mut duplicate_row_types = BTreeSet::new();

    for query in queries {
        let ReturnType::Rows = &query.return_type else {
            continue;
        };
        if query.columns.len() <= 1 {
            continue;
        }

        let row_type = format!("{}Row", query.name.to_pascal_case());

        if !emitted_row_types.insert(row_type.clone()) {
            duplicate_row_types.insert(row_type);
        }
    }

    if !duplicate_row_types.is_empty() {
        return Err(Error::DuplicateRowTypeNames {
            names: duplicate_row_types.into_iter().collect(),
        });
    }

    Ok(())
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

fn numbered_parameter_index(number: &str) -> usize {
    number.parse::<usize>().unwrap_or(0)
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
    index: usize,
}

impl ParameterSlots {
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
                })
            }
            Token::ParamNumbered { number } => {
                let index = numbered_parameter_index(number);
                self.next_index = self.next_index.max(index);
                Some(ParameterSlot { index })
            }
            Token::ParamAnon => {
                self.next_index += 1;
                Some(ParameterSlot {
                    index: self.next_index,
                })
            }
            _ => None,
        }
    }
}

fn generated_function_names_for(query: &Query) -> Vec<String> {
    let scalar = matches!(query.return_type, ReturnType::Rows) && query.columns.len() == 1;
    let mut names = Vec::new();
    if !scalar || query.scalar_cardinality != ScalarCardinality::One {
        names.push(query.name.clone());
    }
    if scalar
        && matches!(
            query.scalar_cardinality,
            ScalarCardinality::One | ScalarCardinality::Both
        )
    {
        names.push(format!("{}_one", query.name));
    }
    if supports_batch_helper(query) {
        names.push(format!("{}_batch", query.name));
    }
    names
}

fn supports_batch_helper(query: &Query) -> bool {
    query.emit_batch
        && matches!(query.return_type, ReturnType::Execute)
        && matches!(query.connection_access, ConnectionAccess::Mutation)
        && !query.parameters.is_empty()
        && query.column_substitution.is_none()
}

fn render_import_macros(queries: &[&Query]) -> String {
    if queries.iter().any(|query| !query.parameters.is_empty()) {
        "params, ".to_string()
    } else {
        String::new()
    }
}

fn render_query(query: &Query, statement_labels: bool) -> String {
    let const_name = format!("{}_SQL", query.name.to_uppercase());
    let lowered = lower_sql_parameters(query);

    let mut output = render_column_substitution(query);
    output.push_str(&render_parameter_struct(query));
    if let Some(id) = produced_scope(query) {
        output.push_str(&render_scoped_gate(query, &lowered, id));
        return output;
    }
    let (sql_declarations, sql_selection, sql_expression) =
        render_query_sql(query, &const_name, &lowered, statement_labels);
    output.push_str(&sql_declarations);
    match &query.return_type {
        ReturnType::Execute => output.push_str(&render_execute(
            query,
            &lowered,
            &sql_selection,
            &sql_expression,
        )),
        ReturnType::Rows if query.columns.len() == 1 => output.push_str(&render_scalar_select(
            query,
            &lowered,
            &sql_selection,
            &sql_expression,
        )),
        ReturnType::Rows => output.push_str(&render_select(
            query,
            &lowered,
            &sql_selection,
            &sql_expression,
        )),
    }
    output
}

fn render_query_sql(
    query: &Query,
    const_name: &str,
    lowered: &LoweredSqlParameters<'_>,
    statement_labels: bool,
) -> (String, String, String) {
    let label = statement_label(query, statement_labels);
    let Some(substitution) = &query.column_substitution else {
        return (
            format!(
                "const {const_name}: &str = {};\n\n",
                raw_string(&format!("{label}{}", lowered.sql))
            ),
            String::new(),
            const_name.to_string(),
        );
    };

    let enum_name = column_substitution_enum_name(query);
    let mut declarations = String::new();
    let mut arms = String::new();
    for choice in &substitution.choices {
        let choice_const = format!(
            "{}_{}_SQL",
            query.name.to_uppercase(),
            choice.name.to_uppercase()
        );
        let lowered_choice = lower_sql_parameters_for(query, &choice.sql);
        declarations.push_str(&format!(
            "const {choice_const}: &str = {};\n",
            raw_string(&format!("{label}{}", lowered_choice.sql))
        ));
        arms.push_str(&format!(
            "                 {enum_name}::{} => {choice_const},\n",
            choice.name.to_pascal_case()
        ));
    }
    declarations.push('\n');
    let selection =
        format!("let sql = match params.column {{\n{arms}             }};\n             ");
    (declarations, selection, "sql".to_string())
}

/// The comment SQLite returns from `sqlite3_sql`, so a statement names its own
/// companion file and function. The path is the SQL file's path as the Marmot
/// config sees it, and the function is the `-- func:` name.
pub(super) fn statement_label(query: &Query, enabled: bool) -> String {
    if !enabled {
        return String::new();
    }
    let path = query.source_path.to_string_lossy().replace('\\', "/");
    format!("/* marmot:{path}#{} */\n", query.name)
}

fn render_column_substitution(query: &Query) -> String {
    let Some(substitution) = &query.column_substitution else {
        return String::new();
    };
    let enum_name = column_substitution_enum_name(query);
    let variants = substitution
        .choices
        .iter()
        .map(|choice| format!("    {},\n", choice.name.to_pascal_case()))
        .collect::<String>();
    format!(
        "#[derive(Debug, Clone, Copy, PartialEq, Eq)]\n\
         pub enum {enum_name} {{\n\
         {variants}\
         }}\n\n"
    )
}

fn column_substitution_enum_name(query: &Query) -> String {
    format!("{}Column", query.name.to_pascal_case())
}

fn render_select(
    query: &Query,
    lowered: &LoweredSqlParameters<'_>,
    sql_selection: &str,
    sql_expression: &str,
) -> String {
    let ReturnType::Rows = &query.return_type else {
        unreachable!("render_select only accepts row queries")
    };
    let row_type = format!("{}Row", query.name.to_pascal_case());
    let fields = query
        .columns
        .iter()
        .map(|column| format!("    pub {}: {},\n", column.field_name, column.rust_type()))
        .collect::<String>();
    let params = render_params(query);
    let bindings = render_bindings(query, lowered);
    let row_fields = query
        .columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let get = render_row_get(column, index);
            format!("            {}: {get},\n", column.field_name)
        })
        .collect::<String>();

    let struct_definition = format!(
        "#[derive(Debug, Clone, PartialEq)]\n\
         pub struct {row_type} {{\n{fields}}}\n\n"
    );

    if query.scalar_cardinality == ScalarCardinality::Inferred {
        return format!(
            "{struct_definition}\
             pub fn {name}({connection_param}{params}) -> Result<Option<{row_type}>> {{\n\
                 let mut stmt = conn.prepare_cached({sql_expression})?;\n\
                 rusqlite::OptionalExtension::optional(stmt.query_one({bindings}, |row| {{\n\
                     Ok({row_type} {{\n{row_fields}        }})\n\
                 }}))\n\
             }}\n",
            name = query.name,
            connection_param = render_connection_param(query),
        );
    }

    format!(
        "{struct_definition}\
         pub fn {name}({connection_param}{params}) -> Result<Vec<{row_type}>> {{\n\
             {connection_binding}\
             {sql_selection}\
             let mut stmt = conn.prepare_cached({sql_expression})?;\n\
             let rows = stmt.query_map({bindings}, |row| {{\n\
                 Ok({row_type} {{\n{row_fields}        }})\n\
             }})?;\n\
             rows.collect()\n\
         }}\n",
        name = query.name,
        connection_param = render_connection_param(query),
        connection_binding = render_connection_binding(query),
    )
}

fn render_scalar_select(
    query: &Query,
    lowered: &LoweredSqlParameters<'_>,
    sql_selection: &str,
    sql_expression: &str,
) -> String {
    let rust_type = query.columns[0].rust_type();
    let row_get = render_row_get_result(&query.columns[0], 0);
    let params = render_params(query);
    let bindings = render_bindings(query, lowered);
    let connection_param = render_connection_param(query);
    let connection_binding = render_connection_binding(query);
    if query.scalar_cardinality == ScalarCardinality::Inferred {
        return format!(
            "pub fn {name}({connection_param}{params}) -> Result<Option<{rust_type}>> {{\n\
                 let mut stmt = conn.prepare_cached({sql_expression})?;\n\
                 rusqlite::OptionalExtension::optional(stmt.query_one({bindings}, |row| {row_get}))\n\
             }}\n",
            name = query.name,
        );
    }
    let mut output = String::new();
    if query.scalar_cardinality != ScalarCardinality::One {
        output.push_str(&format!(
            "pub fn {name}({connection_param}{params}) -> Result<Vec<{rust_type}>> {{\n\
             {connection_binding}\
             {sql_selection}\
             let mut stmt = conn.prepare_cached({sql_expression})?;\n\
             let rows = stmt.query_map({bindings}, |row| {row_get})?;\n\
             rows.collect()\n\
         }}\n\n",
            name = query.name,
        ));
    }
    if query.scalar_cardinality != ScalarCardinality::Many {
        output.push_str(&format!(
            "pub fn {name}_one({connection_param}{params}) -> Result<{rust_type}> {{\n\
             {connection_binding}\
             {sql_selection}\
             let mut stmt = conn.prepare_cached({sql_expression})?;\n\
             stmt.query_row({bindings}, |row| {row_get})\n\
         }}\n",
            name = query.name,
        ));
    }
    output
}

fn render_execute(
    query: &Query,
    lowered: &LoweredSqlParameters<'_>,
    sql_selection: &str,
    sql_expression: &str,
) -> String {
    let params = render_params(query);
    let bindings = render_bindings(query, lowered);
    let mut output = format!(
        "pub fn {name}({connection_param}{params}) -> Result<usize> {{\n\
             {connection_binding}\
             {sql_selection}\
             conn.execute({sql_expression}, {bindings})\n\
         }}\n",
        name = query.name,
        connection_param = render_connection_param(query),
        connection_binding = render_connection_binding(query),
    );
    if supports_batch_helper(query) {
        let params_type = parameter_struct_usage(query);
        output.push_str(&format!(
            "\n\
             pub fn {name}_batch(conn: impl MutationConnection, params: &[{params_type}]) -> Result<usize> {{\n\
                 let conn = conn.as_connection();\n\
                 let mut stmt = conn.prepare_cached({sql_expression})?;\n\
                 let mut changed = 0;\n\
                 for params in params {{\n\
                     changed += stmt.execute({bindings})?;\n\
                 }}\n\
                 Ok(changed)\n\
             }}\n",
            name = query.name,
        ));
    }
    output
}

fn render_connection_param(query: &Query) -> &'static str {
    match query.connection_access {
        ConnectionAccess::Read => "conn: &Connection",
        ConnectionAccess::Mutation => "conn: impl MutationConnection",
    }
}

fn render_connection_binding(query: &Query) -> String {
    let mut binding = match query.connection_access {
        ConnectionAccess::Read => "",
        ConnectionAccess::Mutation => "let conn = conn.as_connection();\n             ",
    }
    .to_string();
    for parameter in &query.parameters {
        if matches!(parameter.column_type, ValueType::ScopedId(_)) {
            binding.push_str(&format!(
                "params.{}.check_connection(conn)?;\n             ",
                parameter.name
            ));
        }
    }
    binding
}

fn render_row_get(column: &crate::model::Column, index: usize) -> String {
    format!("{}?", render_row_get_result(column, index))
}

fn render_row_get_result(column: &crate::model::Column, index: usize) -> String {
    if value_type_is_temporal(&column.column_type) {
        format!(
            "temporal::with_field(row.get({index}), {:?}, {index})",
            column.field_name
        )
    } else {
        format!("row.get({index})")
    }
}

fn render_params(query: &Query) -> String {
    if uses_parameter_struct(query) {
        return format!(", params: {}", parameter_struct_usage(query));
    }

    query
        .parameters
        .iter()
        .map(|param| format!(", {}: {}", param.name, param.rust_argument_type()))
        .collect()
}

fn render_parameter_struct(query: &Query) -> String {
    if !uses_parameter_struct(query) {
        return String::new();
    }

    let struct_name = parameter_struct_name(query);
    let lifetime = if parameter_struct_uses_lifetime(query) {
        "<'a>"
    } else {
        ""
    };
    let mut fields = query
        .parameters
        .iter()
        .map(|param| {
            format!(
                "    pub {}: {},\n",
                param.name,
                parameter_struct_field_type(param)
            )
        })
        .collect::<String>();
    if query.column_substitution.is_some() {
        fields.insert_str(
            0,
            &format!(
                "    pub column: {},\n",
                column_substitution_enum_name(query)
            ),
        );
    }

    format!(
        "#[derive(Debug)]\n\
         pub struct {struct_name}{lifetime} {{\n\
         {fields}\
         }}\n\n"
    )
}

fn uses_parameter_struct(query: &Query) -> bool {
    !query.parameters.is_empty() || query.column_substitution.is_some()
}

fn parameter_struct_name(query: &Query) -> String {
    format!("{}Params", query.name.to_pascal_case())
}

fn parameter_struct_usage(query: &Query) -> String {
    let struct_name = parameter_struct_name(query);
    if parameter_struct_uses_lifetime(query) {
        format!("{struct_name}<'_>")
    } else {
        struct_name
    }
}

fn parameter_struct_uses_lifetime(query: &Query) -> bool {
    query
        .parameters
        .iter()
        .any(|param| parameter_type_is_borrowed(&param.column_type))
}

fn parameter_struct_field_type(param: &Parameter) -> String {
    let rust_type = match param.column_type {
        ValueType::String => "&'a str",
        ValueType::DbDate => "&'a temporal::DbDate",
        ValueType::DbDateTime => "&'a temporal::DbDateTime",
        ValueType::Bytes => "&'a [u8]",
        _ => param.column_type.rust_type(),
    };
    if param.nullable {
        format!("Option<{rust_type}>")
    } else {
        rust_type.to_string()
    }
}

fn parameter_type_is_borrowed(value_type: &ValueType) -> bool {
    matches!(
        value_type,
        ValueType::String
            | ValueType::DbDate
            | ValueType::DbDateTime
            | ValueType::Bytes
            | ValueType::ScopedId(_)
    )
}

fn render_bindings(query: &Query, lowered: &LoweredSqlParameters<'_>) -> String {
    if lowered.bindings.is_empty() {
        return "[]".to_string();
    }

    let owner = uses_parameter_struct(query).then_some("params");
    let names = lowered
        .bindings
        .iter()
        .map(|param| param_binding_expr(param, owner))
        .collect::<Vec<_>>()
        .join(", ");
    format!("params![{names}]")
}

#[derive(Debug)]
pub(super) struct LoweredSqlParameters<'a> {
    pub(super) sql: String,
    pub(super) bindings: Vec<&'a Parameter>,
}

pub(super) fn lower_sql_parameters(query: &Query) -> LoweredSqlParameters<'_> {
    lower_sql_parameters_for(query, &query.sql)
}

fn lower_sql_parameters_for<'a>(query: &'a Query, sql: &str) -> LoweredSqlParameters<'a> {
    if query.parameters.is_empty() {
        return LoweredSqlParameters {
            sql: sql.to_string(),
            bindings: Vec::new(),
        };
    }

    let tokens = tokenize_spans(sql);
    let mut slots = ParameterSlots::default();
    let mut copied_until = 0usize;
    let mut lowered = String::with_capacity(sql.len());
    let mut slot_params: BTreeMap<usize, &Parameter> = BTreeMap::new();
    let mut dense_slots: BTreeMap<usize, usize> = BTreeMap::new();

    for spanned in tokens
        .iter()
        .filter(|token| is_parameter_token(&token.token))
    {
        let Some(slot) = slots.slot(&spanned.token) else {
            continue;
        };
        let param = parameter_for_slot(query, &spanned.token, slot.index, &slot_params);
        slot_params.entry(slot.index).or_insert(param);
        let next_dense_slot = dense_slots.len() + 1;
        let dense_slot = dense_slots.entry(slot.index).or_insert(next_dense_slot);

        lowered.push_str(&sql[copied_until..spanned.start]);
        lowered.push('?');
        lowered.push_str(&dense_slot.to_string());
        copied_until = spanned.end;
    }

    lowered.push_str(&sql[copied_until..]);

    let mut slots_by_dense_index = dense_slots
        .iter()
        .map(|(slot, dense)| (*dense, *slot))
        .collect::<Vec<_>>();
    slots_by_dense_index.sort_by_key(|(dense, _)| *dense);

    let bindings = slots_by_dense_index
        .into_iter()
        .map(|(_, slot)| slot)
        .map(|slot| {
            *slot_params
                .get(&slot)
                .expect("each rendered parameter slot should have a function parameter")
        })
        .collect();

    LoweredSqlParameters {
        sql: lowered,
        bindings,
    }
}

fn is_parameter_token(token: &Token) -> bool {
    matches!(
        token,
        Token::ParamAnon | Token::ParamNumbered { .. } | Token::ParamNamed { .. }
    )
}

fn parameter_for_slot<'a>(
    query: &'a Query,
    token: &Token,
    slot_index: usize,
    slot_params: &BTreeMap<usize, &'a Parameter>,
) -> &'a Parameter {
    if let Some(param) = slot_params.get(&slot_index) {
        return param;
    }

    match token {
        Token::ParamNamed { prefix, name } => {
            let sql_name = format!("{prefix}{name}");
            query
                .parameters
                .iter()
                .find(|param| param.sql_names.contains(&sql_name))
        }
        Token::ParamAnon => query
            .parameters
            .iter()
            .find(|param| {
                param.sql_names.is_empty()
                    && anonymous_parameter_slot(&param.name) == Some(slot_index)
            })
            .or_else(|| {
                query.parameters.iter().find(|param| {
                    param.sql_names.is_empty()
                        && !slot_params
                            .values()
                            .any(|bound_param| bound_param.name == param.name)
                })
            }),
        Token::ParamNumbered { number } => query.parameters.iter().find(|param| {
            param.sql_names.contains(&format!("?{number}"))
                || parameter_matches_positional_index(param, number)
        }),
        _ => None,
    }
    .expect("every SQL parameter should have a generated function parameter")
}

fn param_binding_expr(param: &crate::model::Parameter, owner: Option<&str>) -> String {
    let name = owner
        .map(|owner| format!("{owner}.{}", param.name))
        .unwrap_or_else(|| param.name.clone());
    if param.nullable {
        if matches!(
            param.column_type,
            crate::model::ValueType::DbDate | crate::model::ValueType::DbDateTime
        ) {
            return format!("{name}.map(|value| value.as_str())");
        }
        return name;
    }

    if owner.is_some() {
        return match param.column_type {
            crate::model::ValueType::DbDate | crate::model::ValueType::DbDateTime => {
                format!("{name}.as_str()")
            }
            _ => name,
        };
    }

    match param.column_type {
        crate::model::ValueType::String | crate::model::ValueType::Bytes => {
            format!("{name}.as_ref()")
        }
        crate::model::ValueType::DbDate | crate::model::ValueType::DbDateTime => {
            format!("{name}.as_ref().as_str()")
        }
        _ => name,
    }
}

fn raw_string(value: &str) -> String {
    for hashes in 0..8 {
        let marker = "#".repeat(hashes);
        let terminator = format!("\"{marker}");
        if !value.contains(&terminator) {
            return format!("r{marker}\"{value}\"{marker}");
        }
    }
    format!("{value:?}")
}

fn produced_scope(query: &Query) -> Option<&crate::model::ScopedIdType> {
    query.columns.iter().find_map(|column| {
        if let ValueType::ScopedId(id) = &column.column_type {
            Some(id)
        } else {
            None
        }
    })
}

fn render_scoped_gate(
    query: &Query,
    lowered: &LoweredSqlParameters<'_>,
    id: &crate::model::ScopedIdType,
) -> String {
    let row_name = format!("{}Row", query.name.to_pascal_case());
    let (declaration, result, mapped) = if query.columns.len() == 1 {
        (String::new(), id.rust_type.clone(), "scoped_id".to_string())
    } else {
        let fields = query
            .columns
            .iter()
            .map(|column| format!("pub {}: {},\n", column.field_name, column.rust_type()))
            .collect::<String>();
        let mapping = query
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                let get = if matches!(column.column_type, ValueType::ScopedId(_)) {
                    "scoped_id".to_string()
                } else {
                    render_row_get(column, index)
                };
                format!("{}: {get},\n", column.field_name)
            })
            .collect::<String>();
        (
            format!(
                "#[derive(Debug, Clone, PartialEq)]\npub struct {row_name}<'a> {{ {fields} }}\n"
            ),
            format!("{row_name}<'a>"),
            format!("{row_name} {{ {mapping} }}"),
        )
    };
    let params = render_params(query);
    let binding = render_connection_binding(query);
    let arguments = if lowered.bindings.is_empty() {
        "&[]".to_string()
    } else {
        render_bindings(query, lowered)
    };
    let row_binding = if query.columns.len() == 1 {
        "_row"
    } else {
        "row"
    };
    format!(
        "{declaration}pub fn {name}<'a>(conn: &'a Connection{params}) -> Result<Vec<{result}>> {{\n{binding}{path}::{name}(conn, {arguments}, |{row_binding}, scoped_id| Ok({mapped}))\n}}\n",
        name = query.name,
        path = id.rust_path
    )
}

fn render_scoped_ids(
    config: &Config,
    project: &Project,
    crate_local_bindings: bool,
    statement_labels: bool,
) -> String {
    let mut output="// @generated by Marmot from scoped_ids.toml and registered gate SQL. Do not edit by hand.\n".to_string();
    let source_root = crate::scoped_ids::normalize(&config.source_root);
    for definition in &project.scoped_ids {
        let name = &definition.id_type.name;
        output.push_str(&format!(r#"
#[derive(Clone, Copy)]
pub struct {name}<'a> {{ value: i64, connection: &'a rusqlite::Connection }}
impl std::fmt::Debug for {name}<'_> {{ fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {{ formatter.debug_tuple({name:?}).field(&self.value).finish() }} }}
impl PartialEq for {name}<'_> {{ fn eq(&self, other: &Self) -> bool {{ self.value == other.value && std::ptr::eq(self.connection, other.connection) }} }}
impl Eq for {name}<'_> {{}}
impl rusqlite::types::ToSql for {name}<'_> {{ fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {{ Ok(rusqlite::types::ToSqlOutput::Owned(rusqlite::types::Value::Integer(self.value))) }} }}
impl<'a> {name}<'a> {{
    pub fn get(self) -> i64 {{ self.value }}
    pub fn check_connection(&self, conn: &rusqlite::Connection) -> rusqlite::Result<()> {{ if std::ptr::eq(self.connection,conn) {{ Ok(()) }} else {{ Err(rusqlite::Error::InvalidQuery) }} }}
"#));
        for gate in &definition.gates {
            // An external companion calls this method from its own crate.
            let visibility =
                if crate_local_bindings && gate.query.source_path.starts_with(&source_root) {
                    "pub(crate)"
                } else {
                    "pub"
                };
            let lowered = lower_sql_parameters(&gate.query);
            let sql = raw_string(&format!(
                "{}{}",
                statement_label(&gate.query, statement_labels),
                lowered.sql
            ));
            output.push_str(&format!("{visibility} fn {function}<T>(conn: &'a rusqlite::Connection, parameters: &[&dyn rusqlite::ToSql], mut map: impl FnMut(&rusqlite::Row<'_>, Self) -> rusqlite::Result<T>) -> rusqlite::Result<Vec<T>> {{\nlet mut statement=conn.prepare_cached({sql})?;\nlet rows=statement.query_map(parameters,|row|map(row,Self{{value:row.get({index})?,connection:conn}}))?;\nrows.collect()\n}}\n",function=gate.query.name,index=gate.id_index));
        }
        output.push_str("}\n");
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serialize_opt_in_changes_generated_row_structs_only() {
        let content = "#[derive(Debug)]\npub struct Params {}\n\
                       #[derive(Debug, Clone, PartialEq)]\npub struct Row {}\n";

        let output = add_serialize_to_row_structs(content.to_string());

        assert!(output.contains("#[derive(Debug)]\npub struct Params"));
        assert!(
            output.contains("#[derive(Debug, Clone, PartialEq, serde::Serialize)]\npub struct Row")
        );
    }
    use crate::model::{
        Column, ColumnChoice, ColumnSubstitution, ConnectionAccess, Parameter, Query, ValueType,
    };
    use std::path::PathBuf;

    #[test]
    fn render_named_params_as_positional_slots() {
        let query = Query {
            source_path: PathBuf::from("src/posts/sql/search.sql"),
            module_name: "posts".to_string(),
            name: "search".to_string(),
            return_type: ReturnType::Execute,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Mutation,
            sql: "update posts set viewed = 1 where user_id = @user_id and created_at >= :since and title like $pattern or owner_id = :user_id".to_string(),
            parameters: vec![
                Parameter {
                    name: "user_id".to_string(),
                    sql_names: vec!["@user_id".to_string(), ":user_id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Parameter {
                    name: "since".to_string(),
                    sql_names: vec![":since".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Parameter {
                    name: "pattern".to_string(),
                    sql_names: vec!["$pattern".to_string()],
                    column_type: ValueType::String,
                    nullable: false,
                },
            ],
            column_substitution: None,
            columns: vec![],
        };

        let output = render_query(&query, false);

        assert!(output.contains("user_id = ?1"));
        assert!(output.contains("created_at >= ?2"));
        assert!(output.contains("title like ?3"));
        assert!(output.contains("owner_id = ?4"));
        assert!(
            output
                .contains("params![params.user_id, params.since, params.pattern, params.user_id]")
        );
        assert!(!output.contains("named_params!"));
    }

    #[test]
    fn renders_allowlisted_columns_as_an_enum_and_static_sql_variants() {
        let query = Query {
            source_path: PathBuf::from("src/users/update.sql"),
            module_name: "users/update".to_string(),
            name: "update_user_field".to_string(),
            return_type: ReturnType::Execute,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Mutation,
            sql: "update users set \"name\" = @value where id = @id".to_string(),
            parameters: vec![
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
            ],
            columns: vec![],
            column_substitution: Some(ColumnSubstitution {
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
            }),
        };

        let output = render_query(&query, false);

        assert!(output.contains("pub enum UpdateUserFieldColumn"));
        assert!(output.contains("Name,"));
        assert!(output.contains("Active,"));
        assert!(output.contains("pub column: UpdateUserFieldColumn"));
        assert!(output.contains("pub value: rusqlite::types::Value"));
        assert!(output.contains("const UPDATE_USER_FIELD_NAME_SQL"));
        assert!(output.contains("const UPDATE_USER_FIELD_ACTIVE_SQL"));
        assert!(output.contains("UpdateUserFieldColumn::Name => UPDATE_USER_FIELD_NAME_SQL"));
        assert!(output.contains("conn.execute(sql, params![params.value, params.id])"));
    }

    #[test]
    fn statement_labels_name_the_companion_file_and_function() {
        let query = Query {
            source_path: PathBuf::from("crates/app/src/users/find.sql"),
            module_name: "users".to_string(),
            name: "find_user".to_string(),
            return_type: ReturnType::Execute,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Mutation,
            sql: "update users set name = ?".to_string(),
            parameters: vec![],
            column_substitution: None,
            columns: vec![],
        };

        let labelled = render_query(&query, true);
        assert!(labelled.contains(
            "const FIND_USER_SQL: &str = r\"/* marmot:crates/app/src/users/find.sql#find_user */\nupdate users set name = ?\";"
        ));
        let plain = render_query(&query, false);
        assert!(!plain.contains("marmot:"));
        assert!(plain.contains("const FIND_USER_SQL: &str = r\"update users set name = ?\";"));
    }

    #[test]
    fn render_positional_params_uses_params_macro() {
        let query = Query {
            source_path: PathBuf::from("src/users/sql/find.sql"),
            module_name: "users".to_string(),
            name: "find".to_string(),
            return_type: ReturnType::Execute,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Mutation,
            sql: "update users set name = ? where id = ?".to_string(),
            parameters: vec![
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
            ],
            column_substitution: None,
            columns: vec![],
        };

        let output = render_query(&query, false);

        assert!(output.contains("params![params.param, params.param_2]"));
    }

    #[test]
    fn render_dense_numbered_params_positionally() {
        let query = Query {
            source_path: PathBuf::from("src/users/sql/find.sql"),
            module_name: "users".to_string(),
            name: "find".to_string(),
            return_type: ReturnType::Execute,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Mutation,
            sql: "update users set name = ?2 where id = ?1 or parent_id = ?1".to_string(),
            parameters: vec![
                Parameter {
                    name: "param".to_string(),
                    sql_names: vec!["?1".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Parameter {
                    name: "param_2".to_string(),
                    sql_names: vec!["?2".to_string()],
                    column_type: ValueType::String,
                    nullable: false,
                },
            ],
            column_substitution: None,
            columns: vec![],
        };

        let output = render_query(&query, false);

        assert!(output.contains("update users set name = ?1 where id = ?2 or parent_id = ?2"));
        assert!(output.contains("params![params.param_2, params.param]"));
    }

    #[test]
    fn render_sparse_numbered_params_as_dense_positional_params() {
        let query = Query {
            source_path: PathBuf::from("src/users/sql/find.sql"),
            module_name: "users".to_string(),
            name: "find".to_string(),
            return_type: ReturnType::Execute,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Mutation,
            sql: "update users set name = ?2".to_string(),
            parameters: vec![Parameter {
                name: "param_2".to_string(),
                sql_names: vec!["?2".to_string()],
                column_type: ValueType::String,
                nullable: false,
            }],
            column_substitution: None,
            columns: vec![],
        };

        let output = render_query(&query, false);

        assert!(output.contains("update users set name = ?1"));
        assert!(output.contains("params![params.param_2]"));
    }

    #[test]
    fn render_dense_mixed_numbered_and_anonymous_params_positionally() {
        let query = Query {
            source_path: PathBuf::from("src/users/sql/find.sql"),
            module_name: "users".to_string(),
            name: "find".to_string(),
            return_type: ReturnType::Execute,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Mutation,
            sql: "delete from users where id = ?1 and name = ?".to_string(),
            parameters: vec![
                Parameter {
                    name: "param".to_string(),
                    sql_names: vec!["?1".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Parameter {
                    name: "param_2".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
            ],
            column_substitution: None,
            columns: vec![],
        };

        let output = render_module("users.sql", vec![&query], None, false).unwrap();

        assert!(output.contains("params![params.param, params.param_2]"));
    }

    #[test]
    fn no_debug_bindings_preserves_other_derives_and_rejects_unknown_structs() {
        let mut source = concat!(
            "#[derive(Debug)]\npub struct PrivateParams;\n",
            "#[derive(Debug, Clone, PartialEq, serde::Serialize)]\npub struct PrivateRow;\n",
            "#[derive(Debug, Clone, PartialEq)]\npub struct PublicRow;\n",
        )
        .to_owned();
        let names = BTreeSet::from(["PrivateParams".into(), "PrivateRow".into()]);
        omit_debug_from_structs(&mut source, &names).unwrap();
        assert!(source.starts_with("\npub struct PrivateParams;"));
        assert!(
            source
                .contains("#[derive(Clone, PartialEq, serde::Serialize)]\npub struct PrivateRow;")
        );
        assert!(source.contains("#[derive(Debug, Clone, PartialEq)]\npub struct PublicRow;"));
        syn::parse_file(&source).unwrap();
        assert!(
            omit_debug_from_structs(&mut source, &BTreeSet::from(["UnknownRow".into()])).is_err()
        );
    }

    #[test]
    fn render_module_supports_anonymous_mixed_with_named_parameters() {
        let query = Query {
            source_path: PathBuf::from("src/users/sql/find.sql"),
            module_name: "users".to_string(),
            name: "find".to_string(),
            return_type: ReturnType::Execute,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Mutation,
            sql: "update users set name = ? where id = @id".to_string(),
            parameters: vec![
                Parameter {
                    name: "param".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "id".to_string(),
                    sql_names: vec!["@id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ],
            column_substitution: None,
            columns: vec![],
        };

        let output = render_module("users.sql", vec![&query], None, false).unwrap();

        assert!(output.contains("update users set name = ?1 where id = ?2"));
        assert!(output.contains("params![params.param, params.id]"));
    }

    #[test]
    fn render_module_supports_anonymous_mixed_with_numbered_parameters() {
        let query = Query {
            source_path: PathBuf::from("src/users/sql/find.sql"),
            module_name: "users".to_string(),
            name: "find".to_string(),
            return_type: ReturnType::Execute,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Mutation,
            sql: "update users set name = ? where id = ?2".to_string(),
            parameters: vec![
                Parameter {
                    name: "param".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::String,
                    nullable: false,
                },
                Parameter {
                    name: "param_2".to_string(),
                    sql_names: vec!["?2".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ],
            column_substitution: None,
            columns: vec![],
        };

        let output = render_module("users.sql", vec![&query], None, false).unwrap();

        assert!(output.contains("update users set name = ?1 where id = ?2"));
        assert!(output.contains("params![params.param, params.param_2]"));
    }

    #[test]
    fn rusqlite_accepts_numbered_parameter_names() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        let value = conn
            .query_row(
                "select ?1 + ?2",
                rusqlite::named_params! { "?1": 2_i64, "?2": 3_i64 },
                |row| row.get::<_, i64>(0),
            )
            .unwrap();

        assert_eq!(value, 5);
    }

    #[test]
    fn render_query_uses_inferred_parameter_types() {
        let query = Query {
            source_path: PathBuf::from("src/users/sql/find.sql"),
            module_name: "users".to_string(),
            name: "find".to_string(),
            return_type: ReturnType::Execute,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Mutation,
            sql: "update users set bio = @bio where id = @id".to_string(),
            parameters: vec![
                Parameter {
                    name: "bio".to_string(),
                    sql_names: vec!["@bio".to_string()],
                    column_type: ValueType::String,
                    nullable: true,
                },
                Parameter {
                    name: "id".to_string(),
                    sql_names: vec!["@id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
            ],
            column_substitution: None,
            columns: vec![],
        };

        let output = render_query(&query, false);

        assert!(output.contains("pub bio: Option<&'a str>"));
        assert!(output.contains("pub id: i64"));
        assert!(!output.contains("impl rusqlite::ToSql"));
    }

    #[test]
    fn renders_a_prepared_batch_helper_for_parameterized_mutations() {
        let mut query = Query {
            source_path: PathBuf::from("src/users/sql/insert.sql"),
            module_name: "users".to_string(),
            name: "insert_user".to_string(),
            return_type: ReturnType::Execute,
            emit_batch: true,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Mutation,
            sql: "insert into users (id, name) values (@id, @name)".to_string(),
            parameters: vec![
                Parameter {
                    name: "id".to_string(),
                    sql_names: vec!["@id".to_string()],
                    column_type: ValueType::I64,
                    nullable: false,
                },
                Parameter {
                    name: "name".to_string(),
                    sql_names: vec!["@name".to_string()],
                    column_type: ValueType::String,
                    nullable: false,
                },
            ],
            column_substitution: None,
            columns: vec![],
        };

        let output = render_query(&query, false);

        assert!(output.contains(
            "pub fn insert_user_batch(conn: impl MutationConnection, params: &[InsertUserParams<'_>])"
        ));
        assert!(output.contains("let mut stmt = conn.prepare_cached(INSERT_USER_SQL)?;"));
        assert!(output.contains("for params in params"));
        assert!(output.contains("changed += stmt.execute(params![params.id, params.name])?;"));
        assert!(output.contains("Ok(changed)"));
        query.emit_batch = false;
        let output = render_query(&query, false);
        assert!(!output.contains("insert_user_batch"));
        assert!(output.contains("pub fn insert_user("));
        let module = render_module("users.sql", vec![&query], None, false).unwrap();
        assert!(module.contains("use marmot::MutationConnection;"));
        assert!(!module.contains("Connection, Result"));
    }

    #[test]
    fn render_query_uses_common_rust_types_for_fields_and_params() {
        let row_query = Query {
            source_path: PathBuf::from("src/files/sql/list.sql"),
            module_name: "files".to_string(),
            name: "list".to_string(),
            return_type: ReturnType::Rows,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Read,
            sql: "select active, price, avatar, metadata, deleted from files".to_string(),
            parameters: vec![],
            column_substitution: None,
            columns: vec![
                Column {
                    name: "active".to_string(),
                    field_name: "active".to_string(),
                    column_type: ValueType::Bool,
                    nullable: false,
                },
                Column {
                    name: "price".to_string(),
                    field_name: "price".to_string(),
                    column_type: ValueType::F64,
                    nullable: false,
                },
                Column {
                    name: "avatar".to_string(),
                    field_name: "avatar".to_string(),
                    column_type: ValueType::Bytes,
                    nullable: false,
                },
                Column {
                    name: "metadata".to_string(),
                    field_name: "metadata".to_string(),
                    column_type: ValueType::Value,
                    nullable: false,
                },
                Column {
                    name: "deleted".to_string(),
                    field_name: "deleted".to_string(),
                    column_type: ValueType::Bool,
                    nullable: true,
                },
            ],
        };
        let execute_query = Query {
            source_path: PathBuf::from("src/files/sql/update.sql"),
            module_name: "files".to_string(),
            name: "update".to_string(),
            return_type: ReturnType::Execute,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Mutation,
            sql: "update files set active = ?, price = ?, avatar = ?, maybe_avatar = ?".to_string(),
            parameters: vec![
                Parameter {
                    name: "active".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::Bool,
                    nullable: false,
                },
                Parameter {
                    name: "price".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::F64,
                    nullable: false,
                },
                Parameter {
                    name: "avatar".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::Bytes,
                    nullable: false,
                },
                Parameter {
                    name: "maybe_avatar".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::Bytes,
                    nullable: true,
                },
            ],
            column_substitution: None,
            columns: vec![],
        };

        let row_output = render_query(&row_query, false);
        let execute_output = render_query(&execute_query, false);

        assert!(row_output.contains("pub active: bool"));
        assert!(row_output.contains("pub price: f64"));
        assert!(row_output.contains("pub avatar: Vec<u8>"));
        assert!(row_output.contains("pub metadata: rusqlite::types::Value"));
        assert!(row_output.contains("pub deleted: Option<bool>"));
        assert!(execute_output.contains("pub struct UpdateParams<'a>"));
        assert!(execute_output.contains("pub avatar: &'a [u8]"));
        assert!(execute_output.contains("pub maybe_avatar: Option<&'a [u8]>"));
        assert!(
            execute_output
                .contains("pub fn update(conn: impl MutationConnection, params: UpdateParams<'_>)")
        );
        assert!(
            execute_output.contains(
                "params![params.active, params.price, params.avatar, params.maybe_avatar]"
            )
        );
    }

    #[test]
    fn render_scalar_query_returns_the_row_result_directly() {
        let query = Query {
            source_path: PathBuf::from("src/users.sql"),
            module_name: "users".to_string(),
            name: "count_users".to_string(),
            return_type: ReturnType::Rows,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Read,
            sql: "select count(*) from users".to_string(),
            parameters: vec![],
            column_substitution: None,
            columns: vec![Column {
                name: "count(*)".to_string(),
                field_name: "count".to_string(),
                column_type: ValueType::I64,
                nullable: false,
            }],
        };

        let output = render_query(&query, false);

        assert!(output.contains("|row| row.get(0)"), "{output}");
        assert!(!output.contains("Ok(row.get(0)?)"));
    }

    #[test]
    fn render_parameterized_query_uses_a_named_parameter_struct() {
        let query = Query {
            source_path: PathBuf::from("src/users.sql"),
            module_name: "users".to_string(),
            name: "update_user".to_string(),
            return_type: ReturnType::Execute,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Mutation,
            sql: "update users set a = ?, b = ?, c = ?, d = ?, e = ?, f = ? where id = ?"
                .to_string(),
            parameters: (1..=7)
                .map(|index| Parameter {
                    name: format!("param_{index}"),
                    sql_names: vec![],
                    column_type: ValueType::I64,
                    nullable: false,
                })
                .collect(),
            column_substitution: None,
            columns: vec![],
        };

        let output = render_query(&query, false);

        assert!(output.contains("pub struct UpdateUserParams {"), "{output}");
        assert!(output.contains("pub param_7: i64"), "{output}");
        assert!(
            output.contains(
                "pub fn update_user(conn: impl MutationConnection, params: UpdateUserParams)"
            ),
            "{output}"
        );
        assert!(
            output.contains("params![params.param_1, params.param_2"),
            "{output}"
        );
    }

    #[test]
    fn render_temporal_support_uses_clippy_clean_control_flow() {
        let output = render_temporal_module();

        assert!(output.contains("&& let Some(source) = source.downcast_ref"));
        assert!(output.contains("year.is_multiple_of(4)"));
        assert!(output.contains("pub fn with_field<T>("));
        assert!(!output.contains("year % 4 == 0"));
    }

    #[test]
    fn render_query_preserves_sql_quotes_and_raw_string_terminators() {
        let query = Query {
            source_path: PathBuf::from("src/users/sql/find.sql"),
            module_name: "users".to_string(),
            name: "find".to_string(),
            return_type: ReturnType::Execute,
            emit_batch: false,
            scalar_cardinality: crate::model::ScalarCardinality::Many,
            connection_access: ConnectionAccess::Read,
            sql: "select 'it''s fine', \"quoted\", r#\"raw\"#".to_string(),
            parameters: vec![],
            column_substitution: None,
            columns: vec![],
        };

        let output = render_query(&query, false);

        assert!(output.contains("r##\"select 'it''s fine', \"quoted\", r#\"raw\"#\"##"));
    }

    #[test]
    fn render_module_rejects_duplicate_query_names() {
        let queries = [
            Query {
                source_path: PathBuf::from("src/users/sql/find-user.sql"),
                module_name: "users".to_string(),
                name: "find_user".to_string(),
                return_type: ReturnType::Rows,
                emit_batch: false,
                scalar_cardinality: crate::model::ScalarCardinality::Both,
                connection_access: ConnectionAccess::Read,
                sql: "select 1 as value".to_string(),
                parameters: vec![],
                column_substitution: None,
                columns: vec![Column {
                    name: "value".to_string(),
                    field_name: "value".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                }],
            },
            Query {
                source_path: PathBuf::from("src/users/sql/find_user.sql"),
                module_name: "users".to_string(),
                name: "find_user".to_string(),
                return_type: ReturnType::Rows,
                emit_batch: false,
                scalar_cardinality: crate::model::ScalarCardinality::Both,
                connection_access: ConnectionAccess::Read,
                sql: "select 2 as value".to_string(),
                parameters: vec![],
                column_substitution: None,
                columns: vec![Column {
                    name: "value".to_string(),
                    field_name: "value".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                }],
            },
        ];
        let query_refs = queries.iter().collect::<Vec<_>>();

        assert!(matches!(
            render_module("users.sql", query_refs, None, false),
            Err(Error::DuplicateQueryNames { names }) if names == ["find_user", "find_user_one"]
        ));
    }

    #[test]
    fn scalar_cardinality_emits_only_the_requested_functions() {
        let mut query = Query {
            source_path: PathBuf::from("src/items.sql"),
            module_name: "items".into(),
            name: "find".into(),
            return_type: ReturnType::Rows,
            emit_batch: false,
            scalar_cardinality: ScalarCardinality::Many,
            connection_access: ConnectionAccess::Read,
            sql: "select 1".into(),
            parameters: vec![],
            column_substitution: None,
            columns: vec![Column {
                name: "value".into(),
                field_name: "value".into(),
                column_type: ValueType::I64,
                nullable: false,
            }],
        };
        for (mode, many, one) in [
            (ScalarCardinality::Many, true, false),
            (ScalarCardinality::One, false, true),
            (ScalarCardinality::Both, true, true),
        ] {
            query.scalar_cardinality = mode;
            let output = render_query(&query, false);
            assert_eq!(output.contains("pub fn find("), many);
            assert_eq!(output.contains("pub fn find_one("), one);
            let expected = [(many, "find"), (one, "find_one")]
                .into_iter()
                .filter_map(|(include, name)| include.then_some(name))
                .collect::<Vec<_>>();
            assert_eq!(generated_function_names_for(&query), expected);
        }
    }

    #[test]
    fn render_module_rejects_scalar_helper_name_collisions() {
        let mut queries = [
            Query {
                source_path: PathBuf::from("src/users/sql/find.sql"),
                module_name: "users".to_string(),
                name: "find".to_string(),
                return_type: ReturnType::Rows,
                emit_batch: false,
                scalar_cardinality: crate::model::ScalarCardinality::Both,
                connection_access: ConnectionAccess::Read,
                sql: "select 1 as value".to_string(),
                parameters: vec![],
                column_substitution: None,
                columns: vec![Column {
                    name: "value".to_string(),
                    field_name: "value".to_string(),
                    column_type: ValueType::I64,
                    nullable: false,
                }],
            },
            Query {
                source_path: PathBuf::from("src/users/sql/find_one.sql"),
                module_name: "users".to_string(),
                name: "find_one".to_string(),
                return_type: ReturnType::Execute,
                emit_batch: false,
                scalar_cardinality: crate::model::ScalarCardinality::Many,
                connection_access: ConnectionAccess::Mutation,
                sql: "delete from users where id = ?".to_string(),
                parameters: vec![Parameter {
                    name: "id".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::I64,
                    nullable: false,
                }],
                column_substitution: None,
                columns: vec![],
            },
        ];
        let query_refs = queries.iter().collect::<Vec<_>>();

        assert!(matches!(
            render_module("users.sql", query_refs, None, false),
            Err(Error::DuplicateQueryNames { names }) if names == ["find_one"]
        ));
        queries[0].scalar_cardinality = ScalarCardinality::Many;
        assert!(render_module("users.sql", queries.iter().collect(), None, false).is_ok());
    }

    #[test]
    fn render_module_rejects_duplicate_row_type_names() {
        let columns = vec![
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
        ];
        let queries = [
            Query {
                source_path: PathBuf::from("src/orgs/orgs.sql"),
                module_name: "orgs".to_string(),
                name: "list_orgs".to_string(),
                return_type: ReturnType::Rows,
                emit_batch: false,
                scalar_cardinality: crate::model::ScalarCardinality::Many,
                connection_access: ConnectionAccess::Read,
                sql: "select id, name from orgs".to_string(),
                parameters: vec![],
                column_substitution: None,
                columns: columns.clone(),
            },
            Query {
                source_path: PathBuf::from("src/orgs/orgs.sql"),
                module_name: "orgs".to_string(),
                name: "list__orgs".to_string(),
                return_type: ReturnType::Rows,
                emit_batch: false,
                scalar_cardinality: crate::model::ScalarCardinality::Many,
                connection_access: ConnectionAccess::Read,
                sql: "select id, name from orgs where id = ?".to_string(),
                parameters: vec![Parameter {
                    name: "id".to_string(),
                    sql_names: vec![],
                    column_type: ValueType::I64,
                    nullable: false,
                }],
                column_substitution: None,
                columns,
            },
        ];
        let query_refs = queries.iter().collect::<Vec<_>>();

        assert!(matches!(
            render_module("users.sql", query_refs, None, false),
            Err(Error::DuplicateRowTypeNames { names }) if names == ["ListOrgsRow"]
        ));
    }
}
