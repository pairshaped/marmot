use std::collections::BTreeSet;

use rusqlite::Connection;

use crate::sqlite::parse::{CardinalityEvidence, TableRef, cardinality_evidence};

pub(super) fn proves_at_most_one(conn: &Connection, sql: &str) -> rusqlite::Result<bool> {
    match cardinality_evidence(sql) {
        Some(CardinalityEvidence::LimitOne) => Ok(true),
        Some(CardinalityEvidence::KeyEqualities { table, columns }) => {
            has_compatible_key(conn, &table, &columns)
        }
        None => Ok(false),
    }
}

fn has_compatible_key(
    conn: &Connection,
    table: &TableRef,
    constrained: &BTreeSet<String>,
) -> rusqlite::Result<bool> {
    if table
        .schema
        .as_deref()
        .is_some_and(|schema| schema != "main")
    {
        return Ok(false);
    }
    let name = table.name.as_str();
    if table.schema.is_none() {
        let mut shadowed = false;
        conn.pragma(Some("temp"), "table_list", name, |_| {
            shadowed = true;
            Ok(())
        })?;
        if shadowed {
            return Ok(false);
        }
    }

    let mut without_rowid = None;
    conn.pragma(Some("main"), "table_list", name, |row| {
        if row.get_ref(2)?.as_str()? == "table" {
            without_rowid = Some(row.get::<_, bool>(4)?);
        }
        Ok(())
    })?;
    let Some(without_rowid) = without_rowid else {
        return Ok(false);
    };

    let mut primary_index = false;
    let mut indexes = Vec::new();
    conn.pragma(Some("main"), "index_list", name, |row| {
        primary_index |= row.get_ref(3)?.as_str()? == "pk";
        if row.get::<_, bool>(2)? && !row.get::<_, bool>(4)? {
            indexes.push(row.get::<_, String>(1)?);
        }
        Ok(())
    })?;

    // A true INTEGER PRIMARY KEY aliases the rowid and has no separate index.
    // In particular, the separately indexed `INTEGER PRIMARY KEY DESC` is
    // evaluated by the index rule, including its collation.
    if !without_rowid && !primary_index {
        let mut integer_primary_key = false;
        conn.pragma(Some("main"), "table_xinfo", name, |row| {
            integer_primary_key |= row.get::<_, i64>(5)? == 1
                && row.get_ref(2)?.as_str()?.eq_ignore_ascii_case("INTEGER")
                && constrained.contains(&row.get_ref(1)?.as_str()?.to_ascii_lowercase());
            Ok(())
        })?;
        if integer_primary_key {
            return Ok(true);
        }
    }

    for index in indexes {
        let mut key_columns = 0;
        let mut covers_key = true;
        conn.pragma(Some("main"), "index_xinfo", index.as_str(), |row| {
            if row.get::<_, bool>(5)? {
                key_columns += 1;
                covers_key &= row.get::<_, i64>(1)? >= 0
                    && index_column_matches(conn, name, constrained, row)?;
            }
            Ok(())
        })?;
        if key_columns > 0 && covers_key {
            return Ok(true);
        }
    }
    Ok(false)
}

fn index_column_matches(
    conn: &Connection,
    table: &str,
    constrained: &BTreeSet<String>,
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<bool> {
    let column = row.get_ref(2)?.as_str()?;
    if !constrained.contains(&column.to_ascii_lowercase()) {
        return Ok(false);
    }
    let (_, collation, _, _, _) = conn.column_metadata(Some("main"), table, column)?;
    let index_collation = row.get_ref(4)?.as_str()?;
    Ok(collation.is_some_and(|collation| {
        collation
            .to_bytes()
            .eq_ignore_ascii_case(index_collation.as_bytes())
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_outer_literal_limit_bounds_the_result() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE items (id INTEGER, label TEXT);")
            .unwrap();
        for (sql, proven) in [
            ("SELECT id FROM items ORDER BY id LIMIT 1", true),
            (
                "SELECT id FROM items UNION ALL SELECT id FROM items LIMIT 1",
                true,
            ),
            (
                "WITH x AS (SELECT * FROM items) SELECT * FROM x LIMIT 1",
                true,
            ),
            (
                "SELECT a.id FROM items AS a CROSS JOIN items AS b LIMIT 1",
                true,
            ),
            (
                "SELECT id FROM items WHERE id = (SELECT id FROM items LIMIT 1)",
                false,
            ),
            (
                "SELECT (SELECT id FROM items LIMIT 1) AS id FROM items",
                false,
            ),
            ("SELECT id FROM items LIMIT 1, 2", false),
            ("SELECT id FROM items LIMIT 1 + 1", false),
            ("SELECT id FROM items LIMIT @limit", false),
            ("SELECT id FROM items LIMIT 1_0", false),
            ("SELECT id FROM items LIMIT '1'", false),
            ("SELECT 'LIMIT 1' FROM items /* LIMIT 1 */", false),
            ("SELECT id FROM items WHERE label = $text(fake)", false),
        ] {
            conn.prepare(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert_eq!(proves_at_most_one(&conn, sql).unwrap(), proven, "{sql}");
        }
    }

    #[test]
    fn only_complete_keys_with_compatible_comparisons_bound_the_result() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, active INTEGER);
             CREATE UNIQUE INDEX active_label ON items(label) WHERE active = 1;
             CREATE UNIQUE INDEX lower_label ON items(lower(label));
             CREATE VIEW item_view AS SELECT * FROM items;
             CREATE TABLE links (org INTEGER, code TEXT COLLATE NOCASE, PRIMARY KEY (org, code)) WITHOUT ROWID;
             CREATE TABLE slots (org INTEGER, code TEXT, UNIQUE (org, code));
             CREATE TABLE words (word TEXT COLLATE NOCASE);
             CREATE UNIQUE INDEX words_binary ON words(word COLLATE BINARY);
             CREATE TABLE numbers (word TEXT PRIMARY KEY);
             CREATE TABLE items\u{a0}alias (id INTEGER);
             CREATE TEMP TABLE items (id INTEGER, label TEXT);
             CREATE TEMP VIEW links AS SELECT org, code FROM main.links UNION ALL SELECT org, code FROM main.links;",
        ).unwrap();
        for (sql, proven) in [
            ("SELECT id FROM main.items WHERE id = @id", true),
            ("SELECT i.id FROM main.items AS i WHERE (@id = i.id)", true),
            (
                "SELECT code FROM main.links AS l WHERE (l.org == ?2 AND (l.code = @code))",
                true,
            ),
            (
                "SELECT code FROM slots WHERE org = -1 AND code = @code",
                true,
            ),
            ("SELECT id FROM main.items WHERE id = NULL", true),
            ("SELECT id FROM items WHERE id = @id", false),
            ("SELECT id FROM items\u{a0}alias WHERE id = @id", false),
            ("SELECT code FROM links WHERE org = 1 AND code = 'a'", false),
            ("SELECT id FROM item_view WHERE id = @id", false),
            (
                "WITH items AS (SELECT id FROM main.items UNION ALL SELECT id FROM main.items) SELECT id FROM items WHERE id = @id",
                false,
            ),
            ("SELECT code FROM main.links WHERE org = 1", false),
            (
                "SELECT code FROM slots WHERE org = 1 AND code IS NULL",
                false,
            ),
            (
                "SELECT id FROM main.items WHERE label = @label AND active = 1",
                false,
            ),
            (
                "SELECT id FROM main.items WHERE lower(label) = @label",
                false,
            ),
            ("SELECT word FROM words WHERE word = @word", false),
            (
                "SELECT word FROM numbers WHERE word COLLATE NOCASE = @word",
                false,
            ),
            (
                "SELECT word FROM numbers WHERE word = CAST(@word AS INTEGER)",
                false,
            ),
            ("SELECT id FROM main.items WHERE id = active", false),
            ("SELECT id FROM main.items WHERE id = random()", false),
            ("SELECT id FROM main.items WHERE id IN (@id)", false),
            ("SELECT id FROM main.items WHERE +id = @id", false),
            (
                "SELECT id FROM main.items WHERE id = @id OR active = 1",
                false,
            ),
            (
                "SELECT id FROM main.items WHERE (id = @id OR label = 'x') AND active = 1",
                false,
            ),
            (
                "SELECT id FROM main.items WHERE active BETWEEN 0 AND id = @id",
                false,
            ),
            (
                "SELECT id FROM main.items WHERE CASE WHEN active THEN 1 ELSE id = @id END",
                false,
            ),
            (
                "SELECT i.id FROM main.items i CROSS JOIN items j WHERE i.id = @id",
                false,
            ),
            (
                "SELECT i.id FROM main.items i, items j WHERE i.id = @id",
                false,
            ),
            (
                "SELECT i.id FROM main.items i JOIN (SELECT 1 UNION ALL SELECT 2) j WHERE i.id = @id",
                false,
            ),
            (
                "SELECT id FROM main.items WHERE id = @id UNION ALL SELECT id FROM items WHERE id = @id",
                false,
            ),
        ] {
            conn.prepare(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert_eq!(proves_at_most_one(&conn, sql).unwrap(), proven, "{sql}");
        }
    }
}
