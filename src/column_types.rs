//! Application types for columns, declared in `column_types.toml`. The
//! TypeScript target uses them to give columns branded types the schema cannot
//! state, such as ids and money. Declarations follow the value-set rules: they
//! name exact table columns, and unknown or duplicate bindings fail generation.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::error::{Error, Result};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnType {
    pub name: String,
    pub module: String,
    pub parse: String,
    pub columns: Vec<(String, String)>,
    pub declaration_path: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Declaration {
    #[serde(default)]
    types: BTreeMap<String, Entry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    module: String,
    parse: String,
    columns: Vec<String>,
}

#[derive(Default)]
pub(crate) struct Registry {
    pub types: Vec<ColumnType>,
}

pub(crate) fn invalid(reason: impl Into<String>) -> Error {
    Error::InvalidColumnType {
        reason: reason.into(),
    }
}

pub fn input_paths(source_root: &Path) -> BTreeSet<PathBuf> {
    BTreeSet::from([source_root.join("column_types.toml")])
}

/// Read `column_types.toml` from an owner's source root. A missing file means
/// no declarations.
pub(crate) fn load(source_root: &Path) -> Result<Registry> {
    let path = source_root.join("column_types.toml");
    let source = match fs::read_to_string(&path) {
        Ok(source) => source,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Registry::default());
        }
        Err(source) => return Err(Error::ReadFile { path, source }),
    };
    let declaration: Declaration =
        toml::from_str(&source).map_err(|error| invalid(format!("{}: {error}", path.display())))?;
    let fail = |reason: String| invalid(format!("{}: {reason}", path.display()));
    let type_names = declaration.types.keys().cloned().collect::<BTreeSet<_>>();
    let mut bound = BTreeMap::new();
    let mut registry = Registry::default();
    for (name, entry) in declaration.types {
        if !is_identifier(&name) {
            return Err(fail(format!(
                "{name:?} is not a valid TypeScript type name"
            )));
        }
        if !is_identifier(&entry.parse) {
            return Err(fail(format!(
                "{name}: parse {:?} is not a valid TypeScript function name",
                entry.parse
            )));
        }
        if type_names.contains(&entry.parse) {
            return Err(fail(format!(
                "{name}: parse {:?} is also a type name; a type and a function cannot share a name",
                entry.parse
            )));
        }
        if entry.module.trim().is_empty() {
            return Err(fail(format!("{name}: module must not be empty")));
        }
        if entry.columns.is_empty() {
            return Err(fail(format!("{name} requires nonempty columns")));
        }
        let mut columns = Vec::new();
        for column in &entry.columns {
            let parts = column.split('.').collect::<Vec<_>>();
            if parts.len() != 2 || parts.iter().any(|part| part.is_empty()) {
                return Err(fail(format!(
                    "{name}: expected table.column, got {column:?}"
                )));
            }
            let pair = (parts[0].to_ascii_lowercase(), parts[1].to_ascii_lowercase());
            if let Some(first) = bound.insert(pair.clone(), name.clone()) {
                return Err(fail(format!(
                    "duplicate binding for {}.{}: already bound to {first}",
                    pair.0, pair.1
                )));
            }
            columns.push(pair);
        }
        registry.types.push(ColumnType {
            name,
            module: entry.module,
            parse: entry.parse,
            columns,
            declaration_path: path.clone(),
        });
    }
    Ok(registry)
}

/// An ASCII TypeScript identifier that is not a reserved word.
pub(crate) fn is_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_' || first == '$')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
        && !is_reserved_word(name)
}

fn is_reserved_word(name: &str) -> bool {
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
            | "yield"
            | "let"
            | "static"
            | "implements"
            | "interface"
            | "package"
            | "private"
            | "protected"
            | "public"
            | "await"
            | "async"
            | "of"
            | "type"
            | "undefined"
            | "string"
            | "number"
            | "boolean"
            | "unknown"
            | "bigint"
            | "symbol"
            | "object"
            | "never"
            | "any"
    )
}
