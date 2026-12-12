//! Hand-written rusqlite calls, ported from the reference runner. This is the
//! baseline `marmot_rust` is compared against.

use marmot_bench::{
    BenchResult, measure_sync, open_connection, print_header, remove_sqlite_files,
    row_count_from_args, seed_app_request_data,
};
use rusqlite::Connection;

const DB_PATH: &str = "rusqlite_benchmark.sqlite3";

fn main() -> BenchResult<()> {
    let rows = row_count_from_args();
    remove_sqlite_files(DB_PATH)?;

    print_header();

    measure_sync("rusqlite/app_request/seed_dummy_data", 1, || {
        seed_app_request_data(DB_PATH)
    })?;
    measure_sync("rusqlite/app_request/admin_item_edit", rows, || {
        admin_item_edit_requests(rows)
    })?;
    measure_sync("rusqlite/app_request/admin_item_update", rows, || {
        admin_item_update_requests(rows)
    })?;

    Ok(())
}

fn one(conn: &Connection, sql: &str, params: &[&dyn rusqlite::ToSql]) -> rusqlite::Result<i64> {
    conn.prepare_cached(sql)?
        .query_row(params, |row| row.get(0))
}

fn admin_item_edit_requests(rows: i64) -> BenchResult<i64> {
    let conn = open_connection(DB_PATH)?;
    let mut check = 0;
    for i in 1..=rows {
        let event_id = ((i - 1) % 100) + 1;
        check += admin_item_edit_request(&conn, event_id)?;
    }
    Ok(check)
}

fn admin_item_edit_request(conn: &Connection, event_id: i64) -> BenchResult<i64> {
    let mut check = 0;
    check += one(conn, "select id from app_users where id = ?", &[&1_i64])?;
    check += one(
        conn,
        "select id from app_clubs where subdomain = ?",
        &[&"demo"],
    )?;
    check += one(
        conn,
        "select id from app_events where club_id = ? and id = ?",
        &[&418_i64, &event_id],
    )?;
    check += one(
        conn,
        "select count(*) from app_sponsors where club_id = ?",
        &[&418_i64],
    )?;
    check += one(
        conn,
        "select count(*) from app_tags where club_id = ?",
        &[&418_i64],
    )?;
    check += one(
        conn,
        "select count(*) from app_taxes where province = ?",
        &[&"ON"],
    )?;
    check += one(
        conn,
        "with recursive parents(id, parent_id) as (
            select id, parent_id from app_clubs where id = ?
            union all
            select c.id, c.parent_id from app_clubs c inner join parents p on p.parent_id = c.id
        ) select coalesce(sum(id), 0) from parents",
        &[&418_i64],
    )?;
    check += one(
        conn,
        "select count(*) from app_fees where club_id in (?, ?, ?) and active = ?",
        &[&418_i64, &411_i64, &403_i64, &1_i64],
    )?;
    check += one(
        conn,
        "select count(*) from app_products where club_id = ? and active = ? and product_type in (?, ?)",
        &[&418_i64, &1_i64, &"addon", &"both"],
    )?;
    check += one(
        conn,
        "select count(*) from app_addons where addonable_id = ? and addonable_type = ?",
        &[&event_id, &"Event"],
    )?;

    for (sql, id) in [
        ("select id from app_fees where id = ?", 1_i64),
        ("select id from app_clubs where id = ?", 403_i64),
        ("select id from app_clubs where id = ?", 418_i64),
        ("select id from app_products where id = ?", 1_i64),
        ("select id from app_fees where id = ?", 2_i64),
    ] {
        check += one(conn, sql, &[&id])?;
    }

    check += one(
        conn,
        "select count(*) from app_custom_fields where club_id = ?",
        &[&418_i64],
    )?;
    check += one(
        conn,
        "select count(*) from app_event_custom_fields where event_id = ?",
        &[&event_id],
    )?;
    check += one(
        conn,
        "select count(*) from app_custom_fields where club_id = ?",
        &[&418_i64],
    )?;
    check += one(
        conn,
        "select count(*) from app_discounts where club_id = ? and active = ?",
        &[&418_i64, &1_i64],
    )?;
    check += one(
        conn,
        "select count(*) from app_discount_items where item_id = ? and item_type = ?",
        &[&event_id, &"Event"],
    )?;
    check += one(
        conn,
        "select count(*) from app_discounts where club_id = ? and active = ?",
        &[&418_i64, &1_i64],
    )?;
    check += one(
        conn,
        "select id from app_branding_palettes where id = ?",
        &[&1_i64],
    )?;
    check += one(
        conn,
        "select count(*) from app_admin_alerts where (country = ? or country is null) and (club_type = ? or club_type is null)",
        &[&"Canada", &"club"],
    )?;
    check += one(
        conn,
        "select count(*) from app_config_problems where club_id = ? and ignored = ?",
        &[&418_i64, &0_i64],
    )?;
    check += one(
        conn,
        "select count(*) from app_events where club_id = ?",
        &[&418_i64],
    )?;
    check += one(
        conn,
        "select counter from app_events where id = ?",
        &[&event_id],
    )?;
    Ok(check)
}

fn admin_item_update_requests(rows: i64) -> BenchResult<i64> {
    let conn = open_connection(DB_PATH)?;
    let mut check = 0;
    for i in 1..=rows {
        let event_id = ((i - 1) % 100) + 1;
        check += admin_item_update_request(&conn, i, event_id)?;
    }
    Ok(check)
}

fn admin_item_update_request(conn: &Connection, sequence: i64, event_id: i64) -> BenchResult<i64> {
    // `Connection::transaction` sends BEGIN and COMMIT through `execute_batch`,
    // which parses them again on every request. Run them as cached statements
    // so every statement in the request comes from the cache, like the other
    // runners.
    conn.prepare_cached("begin")?.execute([])?;
    let result = (|| -> BenchResult<i64> {
        let mut check = 0;
        check += one(conn, "select id from app_users where id = ?", &[&1_i64])?;
        check += one(
            conn,
            "select id from app_clubs where subdomain = ?",
            &[&"demo"],
        )?;
        check += one(
            conn,
            "select id from app_events where club_id = ? and id = ?",
            &[&418_i64, &event_id],
        )?;
        check += one(
            conn,
            "select count(*) from app_addons where addonable_id = ? and addonable_type = ?",
            &[&event_id, &"Event"],
        )?;
        check += one(
            conn,
            "select count(*) from app_discount_items where item_id = ? and item_type = ?",
            &[&event_id, &"Event"],
        )?;
        check += one(
            conn,
            "select count(*) from app_tags where club_id = ?",
            &[&418_i64],
        )?;
        conn.prepare_cached("update app_events set counter = counter + 1, name = ? where id = ?")?
            .execute(rusqlite::params![
                format!("Updated Event {sequence}"),
                event_id
            ])?;
        Ok(check)
    })();
    match result {
        Ok(check) => {
            conn.prepare_cached("commit")?.execute([])?;
            Ok(check + event_id)
        }
        Err(error) => {
            let _ = conn.execute_batch("rollback");
            Err(error)
        }
    }
}
