//! Audit companion SQL plans with explicit, source-bound exceptions.
use crate::query_plans::{PlanInspector, StatementPlan, digest, normalized_tokens};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

// Parent positions, rather than SQLite instruction IDs, keep physical topology
// stable when SQLite inserts a foreign-key child lookup.
pub type PlanShapes = Vec<(Option<String>, Vec<(Option<usize>, String)>)>;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BaselineEntry {
    pub statement: String,
    pub fingerprint: String,
    pub plan_hash: String,
    pub findings: BTreeMap<String, usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_shapes: Option<PlanShapes>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub foreign_key_searches: BTreeSet<String>,
}

impl BaselineEntry {
    fn permits(&self, current: &Self) -> bool {
        if self.statement != current.statement {
            return false;
        }
        // A source edit can retain exactly the same physical work.
        if self.plan_hash == current.plan_hash && self.findings == current.findings {
            return true;
        }
        if self.findings == current.findings
            && self.sql_fingerprint.is_some()
            && self.sql_fingerprint == current.sql_fingerprint
            && let (Some(before), Some(after)) = (&self.plan_shapes, &current.plan_shapes)
            && added_indexed_searches_only(before, after, &current.foreign_key_searches)
        {
            return true;
        }
        if self.sql_fingerprint.is_some()
            && self.sql_fingerprint == current.sql_fingerprint
            && let (Some(before), Some(after)) = (&self.plan_shapes, &current.plan_shapes)
        {
            if self.findings == current.findings && automatic_index_replacement_only(before, after)
            {
                return true;
            }
            if strict_scan_reduction_with_stable_sorts(self, current, before, after) {
                return true;
            }
        }
        let no_new = current
            .findings
            .iter()
            .all(|(finding, count)| self.findings.get(finding).is_some_and(|old| count <= old));
        let reduced = no_new
            && current.findings.values().sum::<usize>() < self.findings.values().sum::<usize>();
        if let (Some(before), Some(after)) = (&self.plan_shapes, &current.plan_shapes) {
            if removed_whole_subtrees_only(before, after) {
                return reduced;
            }
            if !retains_read_paths(before, after) {
                return false;
            }
        }
        reduced
    }
}

// Count occurrences as well as aliases: one removed scan cannot fund a new
// independent probe, even when the finding keys are otherwise unchanged.
fn retains_read_paths(before: &PlanShapes, after: &PlanShapes) -> bool {
    if before.len() != after.len() {
        return false;
    }
    before
        .iter()
        .zip(after)
        .all(|((column, old), (new_column, new))| {
            if column != new_column {
                return false;
            }
            let mut budget = BTreeMap::new();
            for (parent, detail) in old {
                if let Some(alias) = detail
                    .strip_prefix("SCAN ")
                    .or_else(|| detail.strip_prefix("SEARCH "))
                    .and_then(|read| read.split_whitespace().next())
                {
                    *budget.entry((*parent, alias)).or_insert(0usize) += 1;
                }
            }
            for (parent, detail) in new {
                if let Some(alias) = detail
                    .strip_prefix("SCAN ")
                    .or_else(|| detail.strip_prefix("SEARCH "))
                    .and_then(|read| read.split_whitespace().next())
                {
                    let Some(count) = budget.get_mut(&(*parent, alias)) else {
                        return false;
                    };
                    if *count == 0 {
                        return false;
                    }
                    *count -= 1;
                }
            }
            true
        })
}

// A change that only removes whole top-level plan subtrees reads nothing new:
// every surviving subtree matches a distinct baseline subtree exactly, once
// SQLite's renumbering of positions and subqueries is ignored. This is checked
// before the positional read budget, which renumbering would otherwise defeat.
// EXPLAIN QUERY PLAN cannot tell such a plan from one where a read moved between
// identical-looking subtrees; the gate owner accepts that, because the surviving
// work is identical and the findings must still shrink.
fn removed_whole_subtrees_only(before: &PlanShapes, after: &PlanShapes) -> bool {
    if before.len() != after.len() {
        return false;
    }
    before
        .iter()
        .zip(after)
        .all(|((column, old), (new_column, new))| {
            if column != new_column {
                return false;
            }
            let (Some(old_subtrees), Some(new_subtrees)) =
                (top_level_subtrees(old), top_level_subtrees(new))
            else {
                return false;
            };
            let mut available = BTreeMap::new();
            for subtree in old_subtrees {
                *available.entry(subtree).or_insert(0usize) += 1;
            }
            new_subtrees
                .into_iter()
                .all(|subtree| match available.get_mut(&subtree) {
                    Some(count) if *count > 0 => {
                        *count -= 1;
                        true
                    }
                    _ => false,
                })
        })
}

// Each top-level step with its descendants, as (depth, normalized detail) in plan
// order. None for a parent outside the plan or a cycle.
fn top_level_subtrees(steps: &[(Option<usize>, String)]) -> Option<Vec<Vec<(usize, String)>>> {
    let mut placed = Vec::with_capacity(steps.len());
    for (index, (parent, _)) in steps.iter().enumerate() {
        let (mut root, mut depth, mut parent) = (index, 0usize, *parent);
        while let Some(position) = parent {
            if depth >= steps.len() {
                return None;
            }
            root = position;
            depth += 1;
            parent = steps.get(position)?.0;
        }
        placed.push((root, depth));
    }
    let mut subtrees: BTreeMap<usize, Vec<(usize, String)>> = BTreeMap::new();
    for (index, (root, depth)) in placed.into_iter().enumerate() {
        subtrees
            .entry(root)
            .or_default()
            .push((depth, without_subquery_numbers(&steps[index].1)));
    }
    Some(subtrees.into_values().collect())
}

// SQLite numbers subqueries in plan order ("CORRELATED SCALAR SUBQUERY 6",
// "MATERIALIZE (subquery-3)"), so removing an earlier one renumbers the later
// ones without changing them.
fn without_subquery_numbers(detail: &str) -> String {
    let mut words = Vec::new();
    let mut after_subquery = false;
    for word in detail.split_whitespace() {
        if after_subquery && word.bytes().all(|byte| byte.is_ascii_digit()) {
            after_subquery = false;
            continue;
        }
        after_subquery = word == "SUBQUERY";
        match word
            .strip_prefix("(subquery-")
            .and_then(|rest| rest.strip_suffix(')'))
        {
            Some(number)
                if !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit()) =>
            {
                words.push("(subquery)")
            }
            _ => words.push(word),
        }
    }
    words.join(" ")
}

// SQL identity fixes alias bindings. Preserve topology and predicates while
// allowing SQLite's transient equality index to become a persistent index.
fn automatic_index_replacement_only(before: &PlanShapes, after: &PlanShapes) -> bool {
    let mut replaced = false;
    if before.len() != after.len() {
        return false;
    }
    for ((column, old), (new_column, new)) in before.iter().zip(after) {
        if column != new_column || old.len() != new.len() {
            return false;
        }
        for ((parent, detail), (new_parent, new_detail)) in old.iter().zip(new) {
            if parent != new_parent {
                return false;
            }
            if detail == new_detail {
                continue;
            }
            let Some((source, index)) = detail.split_once(" USING AUTOMATIC ") else {
                return false;
            };
            if !source.starts_with("SEARCH ") {
                return false;
            }
            let Some(predicate) = index
                .strip_prefix("COVERING INDEX ")
                .or_else(|| index.strip_prefix("PARTIAL COVERING INDEX "))
            else {
                return false;
            };
            if !predicate.starts_with('(')
                || !predicate.ends_with(')')
                || !predicate[1..predicate.len() - 1]
                    .split(" AND ")
                    .all(|term| {
                        term.strip_suffix("=?").is_some_and(|column| {
                            !column.is_empty()
                                && column
                                    .bytes()
                                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                        })
                    })
            {
                return false;
            }
            let Some(index) = new_detail.strip_prefix(&format!("{source} USING ")) else {
                return false;
            };
            let Some(index) = index
                .strip_prefix("INDEX ")
                .or_else(|| index.strip_prefix("COVERING INDEX "))
            else {
                return false;
            };
            let Some((name, new_predicate)) = index.split_once(' ') else {
                return false;
            };
            if name.is_empty() || new_predicate != predicate {
                return false;
            }
            replaced = true;
        }
    }
    replaced
}

fn strict_scan_reduction_with_stable_sorts(
    old: &BaselineEntry,
    new: &BaselineEntry,
    before: &PlanShapes,
    after: &PlanShapes,
) -> bool {
    // Only sort ownership may change, and only while scans strictly decrease.
    let non_sorts = |entry: &BaselineEntry| {
        entry
            .findings
            .iter()
            .filter(|(key, _)| !key.starts_with("sort:"))
            .map(|(key, count)| (key.clone(), *count))
            .collect::<BTreeMap<_, _>>()
    };
    let old_reads = non_sorts(old);
    let new_reads = non_sorts(new);
    if !new_reads
        .iter()
        .all(|(key, count)| old_reads.get(key).is_some_and(|old| count <= old))
        || new_reads.values().sum::<usize>() >= old_reads.values().sum::<usize>()
        || before.len() != after.len()
    {
        return false;
    }
    let sorts = |entry: &BaselineEntry| {
        let mut result = BTreeMap::new();
        for (key, count) in &entry.findings {
            if key.starts_with("sort:") {
                let (_, detail) = key.split_once("}:")?;
                *result.entry(detail.to_owned()).or_insert(0usize) += count;
            }
        }
        Some(result)
    };
    if sorts(old).is_none() || sorts(old) != sorts(new) {
        return false;
    }
    for key in new.findings.keys().filter(|key| key.starts_with("sort:")) {
        let Some((tables, detail)) = key
            .strip_prefix("sort:")
            .and_then(|key| key.split_once("}:"))
        else {
            return false;
        };
        let tables = tables
            .trim_start_matches('{')
            .split(", ")
            .collect::<BTreeSet<_>>();
        if !old
            .findings
            .keys()
            .filter(|key| key.starts_with("sort:"))
            .any(|key| {
                key.strip_prefix("sort:")
                    .and_then(|key| key.split_once("}:"))
                    .is_some_and(|(old_tables, old_detail)| {
                        old_detail == detail
                            && old_tables
                                .trim_start_matches('{')
                                .split(", ")
                                .all(|table| tables.contains(table))
                    })
            })
        {
            return false;
        }
    }
    for ((column, old), (new_column, new)) in before.iter().zip(after) {
        if column != new_column {
            return false;
        }
        // A removed scan cannot pay for an added read elsewhere in the plan.
        let accesses = |steps: &Vec<(Option<usize>, String)>| {
            let mut reads = steps
                .iter()
                .filter_map(|(parent, detail)| {
                    detail
                        .strip_prefix("SCAN ")
                        .or_else(|| detail.strip_prefix("SEARCH "))
                        .and_then(|read| read.split_whitespace().next())
                        .map(|alias| (*parent, alias.to_owned()))
                })
                .collect::<Vec<_>>();
            reads.sort();
            reads
        };
        if accesses(old) != accesses(new) {
            return false;
        }
        // Each sort must retain its parent scope and the same input aliases.
        let scope = |steps: &Vec<(Option<usize>, String)>| {
            steps
                .iter()
                .filter(|(_, detail)| detail.contains("TEMP B-TREE"))
                .map(|(parent, detail)| {
                    let reads = steps
                        .iter()
                        .filter(|(p, _)| p == parent)
                        .filter_map(|(_, read)| {
                            read.strip_prefix("SCAN ")
                                .or_else(|| read.strip_prefix("SEARCH "))
                        })
                        .filter_map(|read| read.split_whitespace().next())
                        .map(str::to_owned)
                        .collect::<BTreeSet<_>>();
                    (*parent, detail.clone(), reads)
                })
                .collect::<Vec<_>>()
        };
        if scope(old) != scope(new) {
            return false;
        }
    }
    true
}

type ForeignKeyIndexes = BTreeMap<String, BTreeSet<(String, String)>>;

fn foreign_key_indexes(connection: &rusqlite::Connection) -> rusqlite::Result<ForeignKeyIndexes> {
    let mut query = connection.prepare(
        "select distinct lower(fk.\"table\"), child.name, idx.name
         from sqlite_schema child, pragma_foreign_key_list(child.name) fk, pragma_index_list(child.name) idx
         where child.type='table' and idx.partial=0 and not exists (
           select 1 from pragma_foreign_key_list(child.name) part
           where part.id=fk.id and not exists (
             select 1 from pragma_index_info(idx.name) col
             where col.seqno=part.seq and col.name=part.\"from\" collate nocase
           )
         )")?;
    let mut indexes = ForeignKeyIndexes::new();
    for row in query.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
        ))
    })? {
        let (parent, child, index) = row?;
        indexes.entry(parent).or_default().insert((child, index));
    }
    // A child whose only foreign key column is its INTEGER PRIMARY KEY has no index of its own:
    // SQLite finds its rows by rowid. The empty index name marks that lookup.
    let mut rowid_children = connection.prepare(
        "select distinct lower(fk.\"table\"), child.name
         from sqlite_schema child, pragma_foreign_key_list(child.name) fk
         where child.type='table'
           and (select count(*) from pragma_foreign_key_list(child.name) same where same.id=fk.id) = 1
           and (select count(*) from pragma_table_info(child.name) where pk>0) = 1
           and exists (
             select 1 from pragma_table_info(child.name) col
             where col.pk=1 and col.name=fk.\"from\" collate nocase and col.type='INTEGER' collate nocase
           )",
    )?;
    for row in rowid_children.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })? {
        let (parent, child) = row?;
        indexes
            .entry(parent)
            .or_default()
            .insert((child, String::new()));
    }
    Ok(indexes)
}

fn foreign_key_searches(
    sql: &str,
    variants: &[Variant],
    indexes: &ForeignKeyIndexes,
) -> BTreeSet<String> {
    use crate::sqlite::{
        parse::{Statement, parse_statement},
        tokenize::tokenize,
    };
    let parent = match parse_statement(&tokenize(sql)) {
        Statement::Insert(statement) => statement.target.table,
        Statement::Update(statement) => statement.target.table,
        Statement::Delete(statement) => statement.target.table,
        _ => return BTreeSet::new(),
    };
    if parent
        .schema
        .as_deref()
        .is_some_and(|schema| !schema.eq_ignore_ascii_case("main"))
    {
        return BTreeSet::new();
    }
    let Some(children) = indexes.get(&parent.name.to_lowercase()) else {
        return BTreeSet::new();
    };
    variants
        .iter()
        .flat_map(|variant| &variant.plan.steps)
        .filter(|step| {
            children.iter().any(|(child, index)| {
                if index.is_empty() {
                    return step
                        .detail
                        .starts_with(&format!("SEARCH {child} USING INTEGER PRIMARY KEY ("));
                }
                ["INDEX", "COVERING INDEX"].iter().any(|kind| {
                    step.detail
                        .starts_with(&format!("SEARCH {child} USING {kind} {index} ("))
                })
            })
        })
        .map(|step| step.detail.clone())
        .collect()
}

fn plan_shapes(variants: &[Variant]) -> PlanShapes {
    variants
        .iter()
        .map(|variant| {
            let positions = variant
                .plan
                .steps
                .iter()
                .enumerate()
                .map(|(position, step)| (step.id, position))
                .collect::<BTreeMap<_, _>>();
            (
                variant.column.clone(),
                variant
                    .plan
                    .steps
                    .iter()
                    .map(|step| (positions.get(&step.parent).copied(), step.detail.clone()))
                    .collect(),
            )
        })
        .collect()
}

fn added_indexed_searches_only(
    before: &PlanShapes,
    after: &PlanShapes,
    foreign_key_searches: &BTreeSet<String>,
) -> bool {
    if before.len() != after.len() {
        return false;
    }
    let mut added = false;
    for ((old_column, old), (new_column, new)) in before.iter().zip(after) {
        if old_column != new_column {
            return false;
        }
        let mut matched = 0;
        let mut positions = BTreeMap::new();
        for (position, (parent, detail)) in new.iter().enumerate() {
            let mapped_parent = match parent {
                None => None,
                Some(parent) => match positions.get(parent) {
                    Some(parent) => Some(*parent),
                    None => return false,
                },
            };
            if old
                .get(matched)
                .is_some_and(|step| step == &(mapped_parent, detail.clone()))
            {
                positions.insert(position, matched);
                matched += 1;
            } else {
                // Additional work must be an indexed leaf lookup. A new scan,
                // sort or subtree still needs review. A primary-key probe counts only as a foreign key
                // child's rowid lookup, which `foreign_key_searches` names.
                let indexed = detail.starts_with("SEARCH ")
                    && (detail.contains(" USING INDEX ")
                        || detail.contains(" USING COVERING INDEX ")
                        || detail.contains(" USING INTEGER PRIMARY KEY "));
                if !indexed
                    || !foreign_key_searches.contains(detail)
                    || new.iter().any(|(parent, _)| *parent == Some(position))
                {
                    return false;
                }
                added = true;
            }
        }
        if matched != old.len() {
            return false;
        }
    }
    added
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Baseline {
    pub version: u32,
    pub entries: Vec<BaselineEntry>,
}

impl Default for Baseline {
    fn default() -> Self {
        Self {
            version: 1,
            entries: Vec::new(),
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub version: u32,
    pub fixed_tables: BTreeMap<String, String>,
    pub exceptions: Vec<Exception>,
    #[serde(skip)]
    pub baseline: Baseline,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Exception {
    pub statement: String,
    pub source_hash: String,
    pub plan_hash: String,
    pub owner: String,
    pub reason: String,
    pub follow_up: String,
    pub findings: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_plan_shapes: Option<PlanShapes>,
}

impl Policy {
    pub fn validate(&self) -> Result<(), String> {
        if self.version != 1 {
            return Err("expected policy version 1".into());
        }
        for (table, reason) in &self.fixed_tables {
            if table.trim().is_empty() || reason.trim().is_empty() {
                return Err("fixed tables require a name and reason".into());
            }
        }
        let mut statements = BTreeSet::new();
        for exception in &self.exceptions {
            if !statements.insert(&exception.statement) {
                return Err(format!("duplicate exception for {}", exception.statement));
            }
            if [
                &exception.statement,
                &exception.owner,
                &exception.reason,
                &exception.follow_up,
            ]
            .iter()
            .any(|value| value.trim().is_empty())
                || exception.findings.is_empty()
            {
                return Err(
                    "exceptions require statement, owner, reason, follow_up and findings".into(),
                );
            }
            for hash in [&exception.source_hash, &exception.plan_hash] {
                if hash.len() != 64
                    || !hash
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                {
                    return Err(
                        "exceptions require lowercase SHA-256 source and plan hashes".into(),
                    );
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Serialize)]
pub struct Variant {
    pub column: Option<String>,
    pub plan: StatementPlan,
}

#[derive(Debug, Serialize)]
pub struct StatementReport {
    pub statement: String,
    pub source_hash: String,
    pub sql_fingerprint: String,
    pub foreign_key_searches: BTreeSet<String>,
    pub plan_hash: String,
    pub variants: Vec<Variant>,
    pub findings: BTreeSet<String>,
    pub finding_counts: BTreeMap<String, usize>,
    pub excepted: bool,
    pub failure: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub schema_fingerprint: String,
    pub sqlite_version: String,
    pub statements: Vec<StatementReport>,
    pub unused_exceptions: Vec<String>,
    pub next_baseline: Baseline,
}

impl StatementReport {
    pub fn baseline_entry(&self) -> BaselineEntry {
        BaselineEntry {
            statement: self.statement.clone(),
            fingerprint: self.source_hash.clone(),
            plan_hash: self.plan_hash.clone(),
            findings: self.finding_counts.clone(),
            plan_shapes: Some(plan_shapes(&self.variants)),
            sql_fingerprint: Some(self.sql_fingerprint.clone()),
            foreign_key_searches: self.foreign_key_searches.clone(),
        }
    }
}

impl Baseline {
    pub fn validate(&self) -> Result<(), String> {
        if self.version != 1 {
            return Err("expected baseline version 1".into());
        }
        let mut seen = BTreeSet::new();
        for entry in &self.entries {
            if entry.sql_fingerprint.as_ref().is_some_and(|hash| {
                hash.len() != 64
                    || !hash
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            }) {
                return Err("baseline SQL fingerprint must be SHA-256".into());
            }
            if !entry.foreign_key_searches.is_empty()
                && (entry.sql_fingerprint.is_none()
                    || !entry.plan_shapes.as_ref().is_some_and(|shapes| {
                        entry.foreign_key_searches.iter().all(|search| {
                            shapes
                                .iter()
                                .any(|(_, steps)| steps.iter().any(|(_, detail)| detail == search))
                        })
                    }))
            {
                return Err(
                    "baseline FK searches require SQL identity and matching physical steps".into(),
                );
            }
            if let Some(shapes) = &entry.plan_shapes
                && digest(&serde_json::to_vec(shapes).expect("serialize query plans"))
                    != entry.plan_hash
            {
                return Err("baseline physical plan does not match its hash".into());
            }
            for hash in [&entry.fingerprint, &entry.plan_hash] {
                if hash.len() != 64
                    || !hash
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                {
                    return Err("baseline requires SHA-256 source and plan fingerprints".into());
                }
            }
            if !seen.insert(&entry.statement)
                || entry.findings.is_empty()
                || entry.findings.values().any(|count| *count == 0)
                || entry
                    .findings
                    .keys()
                    .any(|finding| finding.starts_with("unresolved:"))
            {
                return Err(
                    "baseline entries must be unique statements with resolved, nonzero findings"
                        .into(),
                );
            }
        }
        Ok(())
    }
    pub fn is_reduction_of(&self, previous: &Self) -> bool {
        if self.validate().is_err() || previous.validate().is_err() {
            return false;
        }
        let old = previous
            .entries
            .iter()
            .map(|entry| (&entry.statement, entry))
            .collect::<BTreeMap<_, _>>();
        self.entries.iter().all(|entry| {
            old.get(&entry.statement)
                .is_some_and(|previous| previous.permits(entry))
        })
    }
}

impl Report {
    pub fn passed(&self) -> bool {
        self.unused_exceptions.is_empty()
            && self
                .statements
                .iter()
                .all(|statement| statement.failure.is_none())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid query-plan policy: {0}")]
    Policy(String),
    #[error(transparent)]
    Source(#[from] crate::Error),
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
}

pub fn write_baseline(path: &Path, baseline: &Baseline) -> Result<(), Error> {
    use std::io::Write;
    baseline.validate().map_err(Error::Policy)?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut temporary =
        tempfile::NamedTempFile::new_in(parent).map_err(|source| crate::Error::WriteFile {
            path: path.to_owned(),
            source,
        })?;
    let mut bytes = serde_json::to_vec_pretty(baseline).expect("serialize baseline");
    bytes.push(b'\n');
    temporary
        .write_all(&bytes)
        .and_then(|()| temporary.as_file().sync_all())
        .map_err(|source| crate::Error::WriteFile {
            path: path.to_owned(),
            source,
        })?;
    temporary
        .persist(path)
        .map_err(|error| crate::Error::WriteFile {
            path: path.to_owned(),
            source: error.error,
        })?;
    Ok(())
}

pub fn check_schema(
    schema: &Path,
    source_roots: &[PathBuf],
    init_sql: Option<&Path>,
    label_root: &Path,
    policy: &Policy,
) -> Result<Report, Error> {
    let connection = rusqlite::Connection::open_in_memory()?;
    connection.pragma_update(None, "foreign_keys", true)?;
    // Plans need function names/flags, not the type-analysis TEMP view shadows.
    if let Some(path) = init_sql {
        let sql = std::fs::read_to_string(path).map_err(|source| crate::Error::ReadInitSql {
            path: path.to_path_buf(),
            source,
        })?;
        crate::analyzer::register_analysis_functions(&connection, path, &sql)?;
    }
    let sql = std::fs::read_to_string(schema).map_err(|source| crate::Error::ReadFile {
        path: schema.to_path_buf(),
        source,
    })?;
    connection.execute_batch(&sql)?;
    check_sources(&connection, source_roots, label_root, policy)
}

pub fn check_sources(
    connection: &rusqlite::Connection,
    source_roots: &[PathBuf],
    label_root: &Path,
    policy: &Policy,
) -> Result<Report, Error> {
    policy.validate().map_err(Error::Policy)?;
    policy.baseline.validate().map_err(Error::Policy)?;
    let old_baseline = policy
        .baseline
        .entries
        .iter()
        .map(|entry| (entry.statement.as_str(), entry))
        .collect::<BTreeMap<_, _>>();
    let mut next_entries = Vec::new();
    for table in policy.fixed_tables.keys() {
        let exists: bool = connection.query_row(
            "select exists(select 1 from sqlite_schema where type='table' and name=?1)",
            [table],
            |row| row.get(0),
        )?;
        if !exists {
            return Err(Error::Policy(format!("fixed table {table} does not exist")));
        }
    }
    let fixed = policy.fixed_tables.keys().cloned().collect::<BTreeSet<_>>();
    let inspector = PlanInspector::new(connection)?;
    let foreign_key_indexes = foreign_key_indexes(connection)?;
    let exceptions = policy
        .exceptions
        .iter()
        .map(|exception| (exception.statement.as_str(), exception))
        .collect::<BTreeMap<_, _>>();
    let mut statements = Vec::new();
    let mut seen = BTreeSet::new();
    let mut seen_files = BTreeSet::new();
    for root in source_roots {
        for file in crate::discover_sql_files(root)? {
            if !seen_files.insert(file.path.clone()) {
                continue;
            }
            let source =
                std::fs::read_to_string(&file.path).map_err(|source| crate::Error::ReadFile {
                    path: file.path.clone(),
                    source,
                })?;
            let blocks =
                crate::sqlite::blocks::parse_sql_blocks_for_checks(&source).map_err(|reason| {
                    crate::Error::InvalidSqlBlock {
                        path: file.path.clone(),
                        reason,
                    }
                })?;
            for block in blocks {
                let label = format!(
                    "{}#{}",
                    file.path
                        .strip_prefix(label_root)
                        .unwrap_or(&file.path)
                        .to_string_lossy()
                        .replace('\\', "/"),
                    block.function_name
                );
                seen.insert(label.clone());
                let choices = block
                    .column_substitution
                    .as_ref()
                    .map(|columns| {
                        columns
                            .choices
                            .iter()
                            .map(|column| Some(column.clone()))
                            .collect()
                    })
                    .unwrap_or_else(|| vec![None]);
                let mut variants = Vec::new();
                let mut findings = BTreeSet::new();
                let mut finding_counts: BTreeMap<String, usize> = BTreeMap::new();
                for column in choices {
                    let sql = column
                        .as_ref()
                        .map(|column| block.sql.replace("{{column}}", &format!("\"{column}\"")))
                        .unwrap_or_else(|| block.sql.clone());
                    let sql = crate::sql_text::validate_sql(&sql).map_err(|reason| {
                        crate::Error::InvalidSql {
                            path: file.path.clone(),
                            reason,
                        }
                    })?;
                    let plan = inspector.explain(&sql, &fixed).map_err(|source| {
                        crate::Error::PrepareSql {
                            path: PathBuf::from(&label),
                            source,
                        }
                    })?;
                    for (finding, count) in &plan.finding_counts {
                        let key = match &column {
                            Some(column) => format!("column:{column}:{finding}"),
                            None => finding.clone(),
                        };
                        finding_counts.insert(key, *count);
                    }
                    findings.extend(
                        plan.growing_scans
                            .iter()
                            .map(|table| format!("scan:{table}")),
                    );
                    findings.extend(
                        plan.temporary_sorts
                            .iter()
                            .map(|sort| format!("sort:{sort}")),
                    );
                    findings.extend(
                        plan.unresolved_reads
                            .iter()
                            .map(|read| format!("unresolved:{read}")),
                    );
                    variants.push(Variant { column, plan });
                }
                let hashes = variants
                    .iter()
                    .map(|variant| (&variant.column, &variant.plan.source_hash))
                    .collect::<Vec<_>>();
                let source_hash = digest(
                    &serde_json::to_vec(&(
                        &label,
                        normalized_tokens(&crate::analyzer::strip_nullability_overrides(
                            &block.sql,
                        )),
                        hashes,
                    ))
                    .expect("serialize source hash"),
                );
                let sql_fingerprint = digest(
                    &serde_json::to_vec(&normalized_tokens(
                        &crate::analyzer::strip_nullability_overrides(&block.sql),
                    ))
                    .expect("serialize SQL"),
                );
                let foreign_key_searches =
                    foreign_key_searches(&block.sql, &variants, &foreign_key_indexes);
                let shapes = plan_shapes(&variants);
                let plan_hash =
                    digest(&serde_json::to_vec(&shapes).expect("serialize query plans"));
                let current = BaselineEntry {
                    statement: label.clone(),
                    fingerprint: source_hash.clone(),
                    plan_hash: plan_hash.clone(),
                    findings: finding_counts.clone(),
                    plan_shapes: Some(shapes),
                    sql_fingerprint: Some(sql_fingerprint.clone()),
                    foreign_key_searches: foreign_key_searches.clone(),
                };
                let mut excepted = false;
                let failure = if let Some(exception) = exceptions.get(label.as_str()) {
                    if findings.is_empty() {
                        Some("remove stale exception for a clean statement".into())
                    } else if exception.source_hash != source_hash {
                        Some("exception source changed; review it".into())
                    } else if exception.plan_hash != plan_hash {
                        Some("exception plan changed; review it".into())
                    } else if exception.findings.iter().cloned().collect::<BTreeSet<_>>()
                        != findings
                    {
                        Some("exception findings changed; review it".into())
                    } else {
                        excepted = true;
                        None
                    }
                } else if findings.is_empty() {
                    None
                } else if findings
                    .iter()
                    .any(|finding| finding.starts_with("unresolved:"))
                {
                    Some("unresolved plan input; fix the resolver before baselining".into())
                } else if old_baseline
                    .get(label.as_str())
                    .is_some_and(|previous| previous.permits(&current))
                {
                    next_entries.push(current);
                    None
                } else {
                    Some("new or worse query-plan findings".into())
                };
                statements.push(StatementReport {
                    statement: label,
                    source_hash,
                    sql_fingerprint,
                    foreign_key_searches,
                    plan_hash,
                    variants,
                    findings,
                    finding_counts,
                    excepted,
                    failure,
                });
            }
        }
    }
    statements.sort_by(|left, right| left.statement.cmp(&right.statement));
    next_entries.sort_by(|left, right| left.statement.cmp(&right.statement));
    let unused_exceptions = exceptions
        .keys()
        .filter(|statement| !seen.contains(**statement))
        .map(|statement| statement.to_string())
        .collect();
    Ok(Report {
        schema_fingerprint: crate::schema::fingerprint(connection)?,
        sqlite_version: rusqlite::version().to_owned(),
        statements,
        unused_exceptions,
        next_baseline: Baseline {
            version: 1,
            entries: next_entries,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn query_plan_gate_index_improvements_and_negative_paths() {
        let shape = |details: &[&str]| {
            vec![(
                None,
                details
                    .iter()
                    .map(|detail| (None, (*detail).into()))
                    .collect(),
            )]
        };
        let entry = |shapes: PlanShapes, findings: &[(&str, usize)]| BaselineEntry {
            statement: "same.sql#read".into(),
            fingerprint: "source".into(),
            plan_hash: digest(&serde_json::to_vec(&shapes).unwrap()),
            plan_shapes: Some(shapes),
            sql_fingerprint: Some("sql".into()),
            foreign_key_searches: BTreeSet::new(),
            findings: findings
                .iter()
                .map(|(key, count)| ((*key).into(), *count))
                .collect(),
        };
        let old = entry(
            shape(&[
                "SCAN c",
                "SEARCH a USING AUTOMATIC COVERING INDEX (command_id=?)",
            ]),
            &[("scan:c", 1)],
        );
        let new = entry(
            shape(&[
                "SCAN c",
                "SEARCH a USING INDEX attempts_command (command_id=?)",
            ]),
            &[("scan:c", 1)],
        );
        assert!(old.permits(&new));
        assert!(!new.permits(&old), "explicit to automatic");
        for detail in [
            "SEARCH a USING INDEX attempts_command (other_id=?)",
            "SEARCH b USING INDEX attempts_command (command_id=?)",
            "SEARCH a USING INDEX attempts_command (command_id>?)",
        ] {
            let changed = entry(shape(&["SCAN c", detail]), &[("scan:c", 1)]);
            assert!(!old.permits(&changed), "{detail}");
        }
        for detail in [
            "SCAN b",
            "USE TEMP B-TREE FOR ORDER BY",
            "SEARCH b USING INDEX b_key (id=?)",
        ] {
            let changed = entry(
                shape(&[
                    "SCAN c",
                    "SEARCH a USING INDEX attempts_command (command_id=?)",
                    detail,
                ]),
                &[("scan:c", 1)],
            );
            assert!(!old.permits(&changed), "added {detail}");
        }
        let old = entry(
            shape(&[
                "SCAN a",
                "SEARCH cmd USING INDEX command_id (id=?)",
                "USE TEMP B-TREE FOR ORDER BY",
            ]),
            &[
                ("scan:a", 1),
                ("sort:{\"attempts\"}:USE TEMP B-TREE FOR ORDER BY", 1),
            ],
        );
        let mut new = entry(
            shape(&[
                "SEARCH cmd USING INDEX conversation_id (conversation_id=?)",
                "SEARCH a USING INDEX attempts_command (command_id=?)",
                "USE TEMP B-TREE FOR ORDER BY",
            ]),
            &[(
                "sort:{\"attempts\", \"commands\"}:USE TEMP B-TREE FOR ORDER BY",
                1,
            )],
        );
        assert!(old.permits(&new));
        let mut same_sort_reduction = new.clone();
        same_sort_reduction.findings = old
            .findings
            .iter()
            .filter(|(key, _)| key.starts_with("sort:"))
            .map(|(key, count)| (key.clone(), *count))
            .collect();
        assert!(old.permits(&same_sort_reduction));
        for alias in ["independent", "a"] {
            let mut bypass = same_sort_reduction.clone();
            let steps = &mut bypass.plan_shapes.as_mut().unwrap()[0].1;
            let parent = steps.len();
            steps.push((None, "SCALAR SUBQUERY 1".into()));
            steps.push((
                Some(parent),
                format!("SEARCH {alias} USING INDEX independent_key (id=?)"),
            ));
            assert!(
                !old.permits(&bypass),
                "unchanged sort key cannot hide independent {alias} lookup"
            );
        }
        let mut duplicate = same_sort_reduction.clone();
        duplicate.plan_shapes.as_mut().unwrap()[0].1.push((
            None,
            "SEARCH a USING INDEX attempts_command (command_id=?)".into(),
        ));
        assert!(!old.permits(&duplicate), "duplicate read occurrence");
        let mut extra_access = new.clone();
        extra_access.plan_shapes.as_mut().unwrap()[0]
            .1
            .push((None, "SEARCH b USING INDEX b_key (id=?)".into()));
        assert!(
            !old.permits(&extra_access),
            "scan reduction cannot pay for new access path"
        );
        new.findings = BTreeMap::from([(
            "sort:{\"unrelated\"}:USE TEMP B-TREE FOR ORDER BY".into(),
            1,
        )]);
        assert!(!old.permits(&new));
        new.findings = BTreeMap::from([(
            "sort:{\"attempts\", \"commands\"}:USE TEMP B-TREE FOR ORDER BY".into(),
            2,
        )]);
        assert!(!old.permits(&new));
        new.findings.insert("scan:b".into(), 1);
        assert!(!old.permits(&new));
    }

    #[test]
    fn query_plan_policy_requires_a_reviewable_exception() {
        let policy = Policy {
            version: 1,
            fixed_tables: BTreeMap::new(),
            baseline: Baseline::default(),
            exceptions: vec![Exception {
                statement: "src/people.sql#list".into(),
                source_hash: "0".repeat(64),
                plan_hash: "0".repeat(64),
                owner: "".into(),
                reason: "".into(),
                follow_up: "".into(),
                findings: vec!["scan:participants".into()],
                previous_plan_shapes: None,
            }],
        };
        assert!(policy.validate().is_err());
    }
    fn fixture(sql: &str) -> (tempfile::TempDir, rusqlite::Connection, Vec<PathBuf>) {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("src");
        std::fs::create_dir(&source).unwrap();
        std::fs::write(source.join("people.rs"), "").unwrap();
        std::fs::write(source.join("people.sql"), sql).unwrap();
        let connection = rusqlite::Connection::open_in_memory().unwrap();
        connection.execute_batch("create table participants(id integer primary key,name text,org_id integer); insert into participants values(1,'Test',1);").unwrap();
        (directory, connection, vec![source])
    }

    #[test]
    fn query_plan_policy_binds_exceptions_to_the_actual_sql_and_plan() {
        let (directory, connection, roots) =
            fixture("-- func: list\nselect p.id from participants p where name=@name");
        let mut policy = Policy {
            version: 1,
            fixed_tables: BTreeMap::new(),
            baseline: Baseline::default(),
            exceptions: Vec::new(),
        };
        let report = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        assert!(!report.passed());
        let row = &report.statements[0];
        policy.exceptions.push(Exception {
            statement: row.statement.clone(),
            source_hash: row.source_hash.clone(),
            plan_hash: row.plan_hash.clone(),
            owner: "SQL Optimization".into(),
            reason: "Existing name scan needs an index".into(),
            follow_up: "sports-21ba".into(),
            findings: row.findings.iter().cloned().collect(),
            previous_plan_shapes: None,
        });
        assert!(
            check_sources(&connection, &roots, directory.path(), &policy)
                .unwrap()
                .passed()
        );
        std::fs::write(
            roots[0].join("people.sql"),
            "-- func: list\nselect p.id from participants p where name=@name and org_id=@org_id",
        )
        .unwrap();
        assert!(
            !check_sources(&connection, &roots, directory.path(), &policy)
                .unwrap()
                .passed()
        );
        std::fs::write(
            roots[0].join("people.sql"),
            "-- func: list\nselect p.id from participants p where id=@id",
        )
        .unwrap();
        assert!(
            !check_sources(&connection, &roots, directory.path(), &policy)
                .unwrap()
                .passed()
        );
    }

    #[test]
    fn query_plan_policy_checks_every_column_variant_without_generated_bindings() {
        let (directory, connection, roots) = fixture(
            "-- func: update\n-- columns: name, org_id\nupdate participants set {{column}}=@value where name=@name",
        );
        let policy = Policy {
            version: 1,
            fixed_tables: BTreeMap::new(),
            baseline: Baseline::default(),
            exceptions: Vec::new(),
        };
        let report = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        assert_eq!(report.statements[0].variants.len(), 2);
        assert!(!report.passed());
        assert_eq!(
            connection
                .query_row("select name from participants where id=1", [], |row| row
                    .get::<_, String>(
                    0
                ))
                .unwrap(),
            "Test"
        );
    }

    #[test]
    fn retiring_inferred_cardinality_preserves_statement_and_plan_identity() {
        let sql = "-- func: find\nselect id from participants where id = @id";
        let old = sql.replacen('\n', "\n-- cardinality: inferred\n", 1);
        let (directory, connection, roots) = fixture(&old);
        let policy = Policy {
            version: 1,
            fixed_tables: BTreeMap::new(),
            baseline: Baseline::default(),
            exceptions: Vec::new(),
        };
        let before = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        std::fs::write(roots[0].join("people.sql"), sql).unwrap();
        let after = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        assert_eq!(
            before.statements[0].source_hash,
            after.statements[0].source_hash
        );
        assert_eq!(
            before.statements[0].plan_hash,
            after.statements[0].plan_hash
        );
    }

    #[test]
    fn query_plan_policy_fingerprints_referenced_views() {
        let (directory, connection, roots) = fixture("-- func: list\nselect id from visible");
        connection
            .execute_batch("create view visible as select id,name from participants")
            .unwrap();
        let policy = Policy {
            version: 1,
            fixed_tables: BTreeMap::new(),
            baseline: Baseline::default(),
            exceptions: Vec::new(),
        };
        let before = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        connection.execute_batch("drop view visible; create view visible as select id,name from participants where name is not null").unwrap();
        let after = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        assert_ne!(
            before.statements[0].source_hash,
            after.statements[0].source_hash
        );
    }
    #[test]
    fn query_plan_baseline_accepts_only_the_same_or_smaller_finding_budget() {
        let previous = BaselineEntry {
            statement: "src/people.sql#list".into(),
            fingerprint: "old-source".into(),
            plan_hash: "old-plan".into(),
            findings: BTreeMap::from([("scan:participants".into(), 2)]),
            plan_shapes: None,
            sql_fingerprint: None,
            foreign_key_searches: BTreeSet::new(),
        };
        assert!(previous.permits(&previous));
        let mut improved = previous.clone();
        improved.fingerprint = "new-source".into();
        improved.plan_hash = "new-plan".into();
        improved.findings.insert("scan:participants".into(), 1);
        assert!(previous.permits(&improved));
        let mut worse = previous.clone();
        worse.findings.insert("scan:participants".into(), 3);
        assert!(!previous.permits(&worse));
        let mut changed = previous.clone();
        changed.plan_hash = "unreviewed-plan".into();
        assert!(!previous.permits(&changed));
        improved.findings.insert("sort:new".into(), 1);
        assert!(!previous.permits(&improved));
    }
    #[test]
    fn query_plan_baseline_accepts_whole_subtree_removals_despite_renumbering() {
        let entry = |steps: Vec<(Option<usize>, &str)>, findings: &[(&str, usize)]| BaselineEntry {
            statement: "src/people.sql#detail".into(),
            fingerprint: "source".into(),
            plan_hash: format!("{steps:?}"),
            findings: findings.iter().map(|(k, v)| ((*k).into(), *v)).collect(),
            plan_shapes: Some(vec![(
                None,
                steps
                    .into_iter()
                    .map(|(parent, detail)| (parent, detail.into()))
                    .collect(),
            )]),
            sql_fingerprint: None,
            foreign_key_searches: BTreeSet::new(),
        };
        let person = "SEARCH participants USING INTEGER PRIMARY KEY (rowid=?)";
        let previous = entry(
            vec![
                (None, "SCAN op"),
                (Some(0), "SEARCH evidence USING INDEX evidence_op (op_id=?)"),
                (None, person),
                (Some(2), "CORRELATED SCALAR SUBQUERY 6"),
                (Some(3), "SCAN answer LEFT-JOIN"),
            ],
            &[("scan:op", 1), ("scan:answer", 1)],
        );
        // The leading steps are gone, so the surviving reads move down two
        // positions and SQLite renumbers the surviving subquery.
        let removed = entry(
            vec![
                (None, person),
                (Some(0), "CORRELATED SCALAR SUBQUERY 3"),
                (Some(1), "SCAN answer LEFT-JOIN"),
            ],
            &[("scan:answer", 1)],
        );
        assert!(
            previous.permits(&removed),
            "a strict removal keeps the surviving reads' budget"
        );
        let moved = entry(
            vec![(None, person), (Some(0), "SCAN answer LEFT-JOIN")],
            &[("scan:answer", 1)],
        );
        assert!(
            !previous.permits(&moved),
            "a read under a different ancestor needs its own budget"
        );
        let added = entry(
            vec![
                (None, person),
                (Some(0), "CORRELATED SCALAR SUBQUERY 3"),
                (Some(1), "SCAN answer LEFT-JOIN"),
                (
                    Some(1),
                    "SEARCH notes USING INDEX notes_person (person_id=?)",
                ),
            ],
            &[("scan:answer", 1)],
        );
        assert!(
            !previous.permits(&added),
            "a removed scan cannot fund a new probe"
        );
        let siblings = entry(
            vec![
                (None, "CORRELATED SCALAR SUBQUERY 1"),
                (Some(0), "SCAN answer"),
                (None, "CORRELATED SCALAR SUBQUERY 2"),
                (Some(2), "SCAN op"),
            ],
            &[("scan:answer", 1), ("scan:op", 1)],
        );
        // The read joins a sibling that keeps its own scan: a new probe there.
        let moved_to_sibling = entry(
            vec![
                (None, "CORRELATED SCALAR SUBQUERY 1"),
                (None, "CORRELATED SCALAR SUBQUERY 2"),
                (Some(1), "SCAN op"),
                (Some(1), "SCAN answer"),
            ],
            &[("scan:answer", 1)],
        );
        assert!(
            !siblings.permits(&moved_to_sibling),
            "a read moved to a same-kind sibling needs its own budget"
        );
        let derived = entry(
            vec![
                (None, "CO-ROUTINE (subquery-1)"),
                (Some(0), "SCAN op"),
                (None, "MATERIALIZE (subquery-3)"),
                (Some(2), "SCAN answer"),
                (None, "SCAN (subquery-3)"),
            ],
            &[("scan:op", 1), ("scan:answer", 1)],
        );
        let derived_removed = entry(
            vec![
                (None, "MATERIALIZE (subquery-1)"),
                (Some(0), "SCAN answer"),
                (None, "SCAN (subquery-1)"),
            ],
            &[("scan:answer", 1)],
        );
        assert!(
            derived.permits(&derived_removed),
            "renumbered derived tables keep their reads' budget"
        );
        // Removing a whole same-kind sibling (the reported case) keeps the
        // survivor's budget: its subtree content is unchanged.
        let same_kind = entry(
            vec![
                (None, "MATERIALIZE (subquery-1)"),
                (Some(0), "SCAN op"),
                (None, "MATERIALIZE (subquery-3)"),
                (Some(2), "SCAN answer"),
                (None, "SCAN (subquery-3)"),
            ],
            &[("scan:op", 1), ("scan:answer", 1)],
        );
        assert!(same_kind.permits(&derived_removed));
        let out_of_range = entry(
            vec![(None, person), (Some(9), "SCAN answer LEFT-JOIN")],
            &[("scan:answer", 1)],
        );
        assert!(
            !previous.permits(&out_of_range),
            "a parent outside the plan earns no budget"
        );
        // An incremental access fix inside a surviving subtree still uses the
        // positional budget: one scan becomes a search while another remains.
        let two_scans = entry(
            vec![(None, "SCAN participants"), (None, "SCAN op")],
            &[("scan:participants", 1), ("scan:op", 1)],
        );
        let one_fixed = entry(
            vec![
                (
                    None,
                    "SEARCH participants USING INTEGER PRIMARY KEY (rowid=?)",
                ),
                (None, "SCAN op"),
            ],
            &[("scan:op", 1)],
        );
        assert!(two_scans.permits(&one_fixed));
        let cyclic = entry(
            vec![(Some(0), "SCAN answer LEFT-JOIN")],
            &[("scan:answer", 1)],
        );
        assert!(
            !previous.permits(&cyclic),
            "a malformed parent earns no budget"
        );
    }
    #[test]
    fn query_plan_baseline_ratchets_source_fixes_and_rejects_duplicate_scan_regressions() {
        let (directory, connection, roots) =
            fixture("-- func: list\nselect id from participants where name=@name");
        let mut policy = Policy {
            version: 1,
            fixed_tables: BTreeMap::new(),
            exceptions: Vec::new(),
            baseline: Baseline::default(),
        };
        let first = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        policy
            .baseline
            .entries
            .push(first.statements[0].baseline_entry());
        assert!(
            check_sources(&connection, &roots, directory.path(), &policy)
                .unwrap()
                .passed()
        );
        std::fs::write(roots[0].join("people.sql"),"-- func: list\nselect id from participants where name=@name union all select id from participants where name=@name").unwrap();
        assert!(
            !check_sources(&connection, &roots, directory.path(), &policy)
                .unwrap()
                .passed()
        );
        std::fs::write(
            roots[0].join("people.sql"),
            "-- func: list\nselect id from participants where id=@id",
        )
        .unwrap();
        let fixed = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        assert!(fixed.passed());
        assert!(fixed.next_baseline.entries.is_empty());
        assert!(fixed.next_baseline.is_reduction_of(&policy.baseline));
        assert!(!policy.baseline.is_reduction_of(&fixed.next_baseline));
    }
    #[test]
    fn query_plan_baseline_rejects_a_worse_scan_even_if_a_sort_disappears() {
        let (directory, connection, roots) = fixture(
            "-- func: list\nselect name from participants indexed by participant_name order by id",
        );
        connection
            .execute_batch("create index participant_name on participants(name)")
            .unwrap();
        let mut policy = Policy {
            version: 1,
            fixed_tables: BTreeMap::new(),
            exceptions: Vec::new(),
            baseline: Baseline::default(),
        };
        let old = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        policy
            .baseline
            .entries
            .push(old.statements[0].baseline_entry());
        std::fs::write(
            roots[0].join("people.sql"),
            "-- func: list\nselect name from participants not indexed",
        )
        .unwrap();
        let worse = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        assert!(
            !worse.passed(),
            "dropping an unrelated sort cannot excuse a worse scan: {worse:?}"
        );
    }
    #[test]
    fn query_plan_baseline_accepts_an_added_indexed_foreign_key_check() {
        let (directory, connection, roots) =
            fixture("-- func: remove\ndelete from participants where id=@id");
        connection.execute_batch("pragma foreign_keys=on; create table retained_child(participant_id integer references participants(id));").unwrap();
        let mut policy = Policy {
            version: 1,
            fixed_tables: BTreeMap::new(),
            exceptions: Vec::new(),
            baseline: Baseline::default(),
        };
        let before = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        policy
            .baseline
            .entries
            .push(before.statements[0].baseline_entry());
        connection.execute_batch("create table indexed_child(participant_id integer references participants(id)); create index indexed_child_parent on indexed_child(participant_id);").unwrap();
        let after = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        assert_eq!(
            before.statements[0].finding_counts,
            after.statements[0].finding_counts
        );
        assert_ne!(
            before.statements[0].plan_hash,
            after.statements[0].plan_hash
        );
        assert!(
            after.passed(),
            "an added indexed FK lookup preserves existing findings: {after:?}"
        );
        assert!(after.next_baseline.is_reduction_of(&policy.baseline));
    }
    #[test]
    fn query_plan_baseline_accepts_an_added_rowid_keyed_foreign_key_check() {
        let (directory, connection, roots) =
            fixture("-- func: remove\ndelete from participants where id=@id");
        connection.execute_batch("pragma foreign_keys=on; create table retained_child(participant_id integer references participants(id));").unwrap();
        let mut policy = Policy {
            version: 1,
            fixed_tables: BTreeMap::new(),
            exceptions: Vec::new(),
            baseline: Baseline::default(),
        };
        let before = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        policy
            .baseline
            .entries
            .push(before.statements[0].baseline_entry());
        // The child's primary key is the foreign key, so SQLite finds its row by rowid.
        connection.execute_batch("create table keyed_child(participant_id integer primary key references participants(id) on delete cascade);").unwrap();
        let after = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        assert_ne!(
            before.statements[0].plan_hash,
            after.statements[0].plan_hash
        );
        assert!(
            after.passed(),
            "an added rowid FK lookup preserves existing findings: {after:?}"
        );
    }
    #[test]
    fn query_plan_baseline_limits_additions_to_indexed_leaf_searches() {
        let old_shapes = vec![(None, vec![(None, "SCAN retained".to_string())])];
        let old = BaselineEntry {
            statement: "src/people.sql#list".into(),
            fingerprint: "0".repeat(64),
            plan_hash: digest(&serde_json::to_vec(&old_shapes).unwrap()),
            findings: BTreeMap::from([("scan:retained".into(), 1)]),
            plan_shapes: Some(old_shapes.clone()),
            sql_fingerprint: Some("0".repeat(64)),
            foreign_key_searches: BTreeSet::new(),
        };
        let baseline = Baseline {
            version: 1,
            entries: vec![old.clone()],
        };
        for detail in [
            "SEARCH child USING INDEX child_parent (parent_id=?)",
            "SEARCH child USING COVERING INDEX child_parent (parent_id=?)",
        ] {
            let shapes = vec![(
                None,
                vec![(None, detail.to_string()), (None, "SCAN retained".into())],
            )];
            let entry = BaselineEntry {
                plan_hash: digest(&serde_json::to_vec(&shapes).unwrap()),
                plan_shapes: Some(shapes),
                foreign_key_searches: BTreeSet::from([detail.to_string()]),
                ..old.clone()
            };
            assert!(
                Baseline {
                    version: 1,
                    entries: vec![entry]
                }
                .is_reduction_of(&baseline),
                "{detail}"
            );
        }
        for steps in [
            vec![
                (None, "SCAN child".to_string()),
                (None, "SCAN retained".into()),
            ],
            vec![
                (None, "USE TEMP B-TREE FOR ORDER BY".into()),
                (None, "SCAN retained".into()),
            ],
            vec![
                (
                    None,
                    "SEARCH child USING INTEGER PRIMARY KEY (rowid=?)".into(),
                ),
                (None, "SCAN retained".into()),
            ],
            vec![
                (
                    None,
                    "SEARCH child USING INDEX child_parent (parent_id=?)".into(),
                ),
                (Some(0), "SCAN retained".into()),
            ],
            vec![(
                None,
                "SEARCH child USING INDEX child_parent (parent_id=?)".into(),
            )],
            vec![(None, "SCAN changed".into())],
        ] {
            let shapes = vec![(None, steps)];
            let entry = BaselineEntry {
                plan_hash: digest(&serde_json::to_vec(&shapes).unwrap()),
                plan_shapes: Some(shapes),
                ..old.clone()
            };
            assert!(
                !Baseline {
                    version: 1,
                    entries: vec![entry]
                }
                .is_reduction_of(&baseline)
            );
        }
        let mut forged = old.clone();
        forged.plan_shapes.as_mut().unwrap()[0].1.push((
            None,
            "SEARCH child USING INDEX child_parent (parent_id=?)".into(),
        ));
        assert!(
            Baseline {
                version: 1,
                entries: vec![forged]
            }
            .validate()
            .is_err()
        );
        let mut legacy = old.clone();
        legacy.plan_shapes = None;
        assert!(
            baseline.is_reduction_of(&Baseline {
                version: 1,
                entries: vec![legacy]
            }),
            "old exact hashes can acquire matching physical evidence"
        );
    }
    #[test]
    fn query_plan_baseline_rejects_a_new_indexed_read_in_changed_sql() {
        let (directory, connection, roots) =
            fixture("-- func: list\nselect p.id from participants p");
        connection.execute_batch("create table lookup(parent_id integer); create index lookup_parent on lookup(parent_id);").unwrap();
        let mut policy = Policy {
            version: 1,
            fixed_tables: BTreeMap::new(),
            exceptions: Vec::new(),
            baseline: Baseline::default(),
        };
        let before = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        policy
            .baseline
            .entries
            .push(before.statements[0].baseline_entry());
        std::fs::write(roots[0].join("people.sql"),"-- func: list\nselect p.id from participants p cross join lookup l indexed by lookup_parent where l.parent_id=p.id").unwrap();
        let after = check_sources(&connection, &roots, directory.path(), &policy).unwrap();
        assert_eq!(
            before.statements[0].finding_counts,
            after.statements[0].finding_counts
        );
        assert!(
            !after.passed(),
            "a newly written indexed read is not a mechanical FK plan change: {after:?}"
        );
    }
}
