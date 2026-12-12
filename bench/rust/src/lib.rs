//! What both Rust runners share: the connection setup, the seed, the timing
//! and the request count. The statements live in each runner.

use rusqlite::Connection;
use std::error::Error;
use std::fs;
use std::io;
use std::time::{Duration, Instant};

pub type BenchResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

const DEFAULT_ROW_COUNT: i64 = 1_000;
// rusqlite's default statement cache holds 16 statements. The edit request
// cycles through 22, which evicts every statement before its next use.
const STATEMENT_CACHE_CAPACITY: usize = 256;
const SEED_SQL: &str = include_str!("../../seed.sql");

pub fn print_header() {
    println!("case,items,micros,us_per_item,check");
}

pub fn measure_sync<F>(name: &str, items: i64, work: F) -> BenchResult<()>
where
    F: FnOnce() -> BenchResult<i64>,
{
    let start = Instant::now();
    let check = work()?;
    let elapsed = start.elapsed().as_micros() as i64;
    let us_per_item = elapsed / items;
    println!("{name},{items},{elapsed},{us_per_item},{check}");
    Ok(())
}

pub fn row_count_from_args() -> i64 {
    std::env::args()
        .nth(1)
        .and_then(|arg| arg.parse::<i64>().ok())
        .filter(|rows| *rows > 0)
        .unwrap_or(DEFAULT_ROW_COUNT)
}

pub fn remove_sqlite_files(path: &str) -> io::Result<()> {
    for suffix in ["", "-wal", "-shm"] {
        let file_path = format!("{path}{suffix}");
        match fs::remove_file(&file_path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

pub fn open_connection(path: &str) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    // Set the busy timeout before anything that takes a lock, so connections
    // opened at the same moment wait for each other instead of failing.
    conn.busy_timeout(Duration::from_millis(5000))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
    Ok(conn)
}

/// Drops, creates and fills the dummy schema. The seed is a batch of many
/// statements, so every runner runs it as raw SQL.
pub fn seed_app_request_data(path: &str) -> BenchResult<i64> {
    let conn = open_connection(path)?;
    conn.execute_batch(SEED_SQL)?;
    Ok(100)
}
