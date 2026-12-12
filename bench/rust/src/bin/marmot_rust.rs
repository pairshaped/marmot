//! The same workload through the Rust code Marmot generates from
//! `bench/queries/queries.sql`.

use marmot_bench::{
    BenchResult, measure_sync, open_connection, print_header, remove_sqlite_files,
    row_count_from_args, seed_app_request_data,
};
use rusqlite::Connection;

#[path = "../../../queries/queries.rs"]
mod queries;

use queries::sql::*;

const DB_PATH: &str = "marmot_rust_benchmark.sqlite3";

fn main() -> BenchResult<()> {
    let rows = row_count_from_args();
    remove_sqlite_files(DB_PATH)?;

    print_header();

    measure_sync("marmot_rust/app_request/seed_dummy_data", 1, || {
        seed_app_request_data(DB_PATH)
    })?;
    measure_sync("marmot_rust/app_request/admin_item_edit", rows, || {
        admin_item_edit_requests(rows)
    })?;
    measure_sync("marmot_rust/app_request/admin_item_update", rows, || {
        admin_item_update_requests(rows)
    })?;

    Ok(())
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
    check += user_id_one(conn, UserIdParams { id: 1 })?;
    check += club_id_by_subdomain_one(conn, ClubIdBySubdomainParams { subdomain: "demo" })?;
    check += event_id_in_club_one(
        conn,
        EventIdInClubParams {
            club_id: 418,
            id: event_id,
        },
    )?;
    check += sponsor_count_one(conn, SponsorCountParams { club_id: 418 })?;
    check += tag_count_one(conn, TagCountParams { club_id: 418 })?;
    check += tax_count_one(conn, TaxCountParams { province: "ON" })?;
    check += club_ancestor_sum_one(conn, ClubAncestorSumParams { id: 418 })?;
    check += fee_count_in_clubs_one(
        conn,
        FeeCountInClubsParams {
            club_a: 418,
            club_b: 411,
            club_c: 403,
            active: 1,
        },
    )?;
    check += product_count_one(
        conn,
        ProductCountParams {
            club_id: 418,
            active: 1,
            type_a: "addon",
            type_b: "both",
        },
    )?;
    check += addon_count_one(
        conn,
        AddonCountParams {
            addonable_id: event_id,
            addonable_type: "Event",
        },
    )?;

    check += fee_id_one(conn, FeeIdParams { id: 1 })?;
    check += club_id_one(conn, ClubIdParams { id: 403 })?;
    check += club_id_one(conn, ClubIdParams { id: 418 })?;
    check += product_id_one(conn, ProductIdParams { id: 1 })?;
    check += fee_id_one(conn, FeeIdParams { id: 2 })?;

    check += custom_field_count_one(conn, CustomFieldCountParams { club_id: 418 })?;
    check += event_custom_field_count_one(conn, EventCustomFieldCountParams { event_id })?;
    check += custom_field_count_one(conn, CustomFieldCountParams { club_id: 418 })?;
    check += discount_count_one(
        conn,
        DiscountCountParams {
            club_id: 418,
            active: 1,
        },
    )?;
    check += discount_item_count_one(
        conn,
        DiscountItemCountParams {
            item_id: event_id,
            item_type: "Event",
        },
    )?;
    check += discount_count_one(
        conn,
        DiscountCountParams {
            club_id: 418,
            active: 1,
        },
    )?;
    check += branding_palette_id_one(conn, BrandingPaletteIdParams { id: 1 })?;
    check += admin_alert_count_one(
        conn,
        AdminAlertCountParams {
            country: "Canada",
            club_type: "club",
        },
    )?;
    check += config_problem_count_one(
        conn,
        ConfigProblemCountParams {
            club_id: 418,
            ignored: 0,
        },
    )?;
    check += event_count_one(conn, EventCountParams { club_id: 418 })?;
    check += event_counter_one(conn, EventCounterParams { id: event_id })?;
    Ok(check)
}

fn admin_item_update_requests(rows: i64) -> BenchResult<i64> {
    let mut conn = open_connection(DB_PATH)?;
    let mut check = 0;
    for i in 1..=rows {
        let event_id = ((i - 1) % 100) + 1;
        check += admin_item_update_request(&mut conn, i, event_id)?;
    }
    Ok(check)
}

fn admin_item_update_request(
    conn: &mut Connection,
    sequence: i64,
    event_id: i64,
) -> BenchResult<i64> {
    // BEGIN and COMMIT run as cached statements, as in the rusqlite runner, so
    // the cost of `Connection::transaction` stays out of the comparison. The
    // generated update takes `&mut Connection`, which is the connection form
    // Marmot accepts for writes outside a `Transaction`.
    conn.prepare_cached("begin")?.execute([])?;
    match update_body(conn, sequence, event_id) {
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

fn update_body(conn: &mut Connection, sequence: i64, event_id: i64) -> BenchResult<i64> {
    let mut check = 0;
    check += user_id_one(conn, UserIdParams { id: 1 })?;
    check += club_id_by_subdomain_one(conn, ClubIdBySubdomainParams { subdomain: "demo" })?;
    check += event_id_in_club_one(
        conn,
        EventIdInClubParams {
            club_id: 418,
            id: event_id,
        },
    )?;
    check += addon_count_one(
        conn,
        AddonCountParams {
            addonable_id: event_id,
            addonable_type: "Event",
        },
    )?;
    check += discount_item_count_one(
        conn,
        DiscountItemCountParams {
            item_id: event_id,
            item_type: "Event",
        },
    )?;
    check += tag_count_one(conn, TagCountParams { club_id: 418 })?;
    let name = format!("Updated Event {sequence}");
    bump_event(
        conn,
        BumpEventParams {
            name: &name,
            id: event_id,
        },
    )?;
    Ok(check)
}
