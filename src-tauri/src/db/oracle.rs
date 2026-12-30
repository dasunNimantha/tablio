//! Oracle Database driver, built on Oracle's pure-Rust thin driver
//! ([`oracledb`](https://github.com/oracle/rust-oracledb)). No Oracle
//! Client libraries (Instant Client / ODPI-C) are needed.
//!
//! Mapping onto Tablio's tree:
//!  * a connection targets one *service* (the "database" field of the
//!    connection, or a full connect descriptor), which is listed as the
//!    only database;
//!  * schemas are database users (owners), excluding the ones Oracle
//!    maintains itself;
//!  * the `database` argument the trait passes around is therefore
//!    ignored: there is nothing to switch to.
//!
//! `oracledb` is a blocking API. The driver keeps one shared session (like
//! the SQL Server driver) and runs every round trip on tokio's blocking
//! pool: the session is taken out of its slot, moved into
//! `spawn_blocking`, and put back afterwards. A cancelled console run
//! simply never gets it back; the next call opens a fresh session.
//!
//! Oracle has no autocommit at the protocol level, so the driver commits
//! explicitly: after every console statement that changes data (unless
//! the script manages its own transaction), and at the end of a grid save
//! or import.

use anyhow::{anyhow, Result};
use async_trait::async_trait;
use oracledb::{Connection, JsonValue, Metadata, OracleTimestamp, Row, ToDbValue};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

use crate::db::cancel::{cancelled_error, unless_cancelled, CancellationToken};
use crate::db::console::{console_result, ResultSet, SESSION_RESET_NOTICE};
use crate::db::DatabaseDriver;
use crate::models::*;
use crate::util::sql::{
    exact_numeric_text_to_json, leading_words, oracle_q_quote_end, split_sql_statements_for,
    SqlDialect,
};
use crate::util::values::{f32_to_json, f64_to_json, hex_encode};

/// How long opening the TCP connection may take before giving up.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// Statements run on every new session so dates, timestamps and numbers
/// are written and parsed the same way whatever the server's NLS
/// defaults are.
const SESSION_SETUP: &[&str] = &[
    "ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'",
    "ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF'",
    "ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF TZH:TZM'",
    "ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'",
];

// ---------------------------------------------------------------------------
// Identifiers and literals
// ---------------------------------------------------------------------------

/// `"name"`, with embedded `"` doubled. Oracle stores unquoted names in
/// upper case; the catalog returns the stored name, so quoting it keeps
/// mixed-case names working.
fn qi(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn qualified(schema: &str, name: &str) -> String {
    if schema.trim().is_empty() {
        qi(name)
    } else {
        format!("{}.{}", qi(schema), qi(name))
    }
}

/// `'text'` with `'` doubled, for catalog filters and values.
fn str_lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn type_fragment_is_unsafe(s: &str) -> bool {
    s.contains(';') || s.contains("--") || s.contains("/*") || s.contains("*/") || s.contains('\'')
}

fn default_fragment_is_unsafe(s: &str) -> bool {
    s.contains(';') || s.contains("--") || s.contains("/*") || s.contains("*/")
}

fn filter_unsafe_reason(filter: &str) -> Option<&'static str> {
    crate::util::sql::filter_unsafe_reason_for(filter, SqlDialect::Oracle)
}

/// Base name of a column type, upper-cased: `TIMESTAMP(6) WITH TIME ZONE`
/// -> `TIMESTAMP`, `VARCHAR2(20 CHAR)` -> `VARCHAR2`.
fn base_type(data_type: &str) -> String {
    data_type
        .split(|c: char| c == '(' || c.is_whitespace())
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_uppercase()
}

fn is_numeric_type(data_type: &str) -> bool {
    matches!(
        base_type(data_type).as_str(),
        "NUMBER"
            | "FLOAT"
            | "BINARY_FLOAT"
            | "BINARY_DOUBLE"
            | "INTEGER"
            | "INT"
            | "SMALLINT"
            | "DECIMAL"
            | "NUMERIC"
            | "REAL"
            | "DOUBLE"
    )
}

/// Types Oracle can't compare or sort on.
fn is_lob_like(data_type: &str) -> bool {
    matches!(
        base_type(data_type).as_str(),
        "CLOB" | "NCLOB" | "BLOB" | "BFILE" | "LONG" | "XMLTYPE" | "JSON" | "VECTOR"
    ) || data_type.to_ascii_uppercase().starts_with("LONG RAW")
}

/// A date / time typed in the grid: `YYYY-MM-DD`, optionally followed
/// by ` HH:MM[:SS[.fraction]]` (or `T` instead of the space) and a zone
/// (`Z`, `+HH:MM`, `-HH:MM`).
#[derive(Debug, Clone, PartialEq)]
struct DateTimeText {
    date: String,
    time: String,
    fraction: String,
    zone: Option<String>,
}

fn parse_datetime_text(s: &str) -> Option<DateTimeText> {
    let s = s.trim();
    let b = s.as_bytes();
    if b.len() < 10
        || !b[..10].iter().enumerate().all(|(i, c)| {
            if i == 4 || i == 7 {
                *c == b'-'
            } else {
                c.is_ascii_digit()
            }
        })
    {
        return None;
    }
    let date = s[..10].to_string();
    let mut rest = &s[10..];
    let mut time = "00:00:00".to_string();
    let mut fraction = String::new();
    if let Some(r) = rest.strip_prefix(' ').or_else(|| rest.strip_prefix('T')) {
        let t_end = r
            .find(|c: char| !(c.is_ascii_digit() || c == ':'))
            .unwrap_or(r.len());
        let t = &r[..t_end];
        let parts: Vec<&str> = t.split(':').collect();
        if !(2..=3).contains(&parts.len())
            || parts
                .iter()
                .any(|p| p.len() != 2 || !p.bytes().all(|c| c.is_ascii_digit()))
        {
            return None;
        }
        time = if parts.len() == 2 {
            format!("{}:00", t)
        } else {
            t.to_string()
        };
        rest = &r[t_end..];
        if let Some(f) = rest.strip_prefix('.') {
            let f_end = f.find(|c: char| !c.is_ascii_digit()).unwrap_or(f.len());
            if f_end == 0 {
                return None;
            }
            fraction = f[..f_end].to_string();
            rest = &f[f_end..];
        }
    }
    let rest = rest.trim();
    let zone = if rest.is_empty() {
        None
    } else if rest.eq_ignore_ascii_case("Z") || rest.eq_ignore_ascii_case("UTC") {
        Some("+00:00".to_string())
    } else {
        let (sign, digits) = rest.split_at(1);
        if sign != "+" && sign != "-" {
            return None;
        }
        let d: String = digits.chars().filter(|c| *c != ':').collect();
        if d.len() != 4 || !d.bytes().all(|c| c.is_ascii_digit()) {
            return None;
        }
        Some(format!("{}{}:{}", sign, &d[..2], &d[2..]))
    };
    Some(DateTimeText {
        date,
        time,
        fraction,
        zone,
    })
}

/// SQL literal for a JSON value, without knowing the column type.
fn json_to_oracle_literal(val: &Value) -> String {
    match val {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => if *b { "1" } else { "0" }.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => str_lit(s),
        other => str_lit(&other.to_string()),
    }
}

/// SQL literal for a value written to a column of type `data_type`.
///
/// * numeric strings (big ids, exact decimals) for numeric columns are
///   written bare;
/// * date / timestamp strings go through `TO_DATE` / `TO_TIMESTAMP` /
///   `TO_TIMESTAMP_TZ` with an explicit format mask, so they don't depend
///   on the session's NLS settings;
/// * `RAW` / `BLOB` values shown as `0x00ff` become `HEXTORAW('00ff')`
///   (other text is written as its UTF-8 bytes);
/// * booleans are `TRUE` / `FALSE` for a `BOOLEAN` column (23ai) and
///   `1` / `0` otherwise.
fn typed_oracle_literal(data_type: Option<&str>, val: &Value) -> Result<String> {
    let Some(t) = data_type else {
        return Ok(json_to_oracle_literal(val));
    };
    let base = base_type(t);
    let upper = t.to_ascii_uppercase();
    match val {
        Value::Bool(b) if base == "BOOLEAN" => {
            return Ok(if *b { "TRUE" } else { "FALSE" }.to_string())
        }
        Value::String(s) => {
            if is_numeric_type(t) {
                if let Some(n) = crate::util::sql::numeric_literal(s) {
                    return Ok(n.to_string());
                }
            }
            if base == "BOOLEAN" {
                match s.trim().to_ascii_lowercase().as_str() {
                    "true" | "1" => return Ok("TRUE".into()),
                    "false" | "0" => return Ok("FALSE".into()),
                    _ => {}
                }
            }
            if matches!(base.as_str(), "RAW" | "BLOB") || upper.starts_with("LONG RAW") {
                let hex = crate::util::values::binary_value_hex(
                    s,
                    crate::util::values::HexDisplay::ZeroX,
                )
                .map_err(|e| anyhow!(e))?;
                return Ok(format!("HEXTORAW('{}')", hex));
            }
            if let Some(lit) = datetime_literal(t, s) {
                return Ok(lit);
            }
        }
        _ => {}
    }
    Ok(json_to_oracle_literal(val))
}

/// `TO_DATE` / `TO_TIMESTAMP` / `TO_TIMESTAMP_TZ` with an explicit format
/// mask, for date / time text going into a `DATE` or `TIMESTAMP` column.
/// `None` for other column types and text that isn't a date.
pub(crate) fn datetime_literal(data_type: &str, s: &str) -> Option<String> {
    let base = base_type(data_type);
    if base != "DATE" && base != "TIMESTAMP" {
        return None;
    }
    let d = parse_datetime_text(s)?;
    if base == "DATE" {
        return Some(format!(
            "TO_DATE('{} {}', 'YYYY-MM-DD HH24:MI:SS')",
            d.date, d.time
        ));
    }
    let frac = if d.fraction.is_empty() {
        "0"
    } else {
        &d.fraction
    };
    let upper = data_type.to_ascii_uppercase();
    // WITH LOCAL TIME ZONE values are shown (and so typed) in session
    // time, without a zone: plain TO_TIMESTAMP.
    if upper.contains("TIME ZONE") && !upper.contains("LOCAL TIME ZONE") {
        return Some(format!(
            "TO_TIMESTAMP_TZ('{} {}.{} {}', 'YYYY-MM-DD HH24:MI:SS.FF TZH:TZM')",
            d.date,
            d.time,
            frac,
            d.zone.as_deref().unwrap_or("+00:00")
        ));
    }
    Some(format!(
        "TO_TIMESTAMP('{} {}.{}', 'YYYY-MM-DD HH24:MI:SS.FF')",
        d.date, d.time, frac
    ))
}

/// Longest string literal Oracle SQL accepts, in bytes (ORA-01704 beyond).
const MAX_LITERAL_BYTES: usize = 4000;

/// A value too long for a SQL literal, sent as a bind variable instead.
#[derive(Debug, Clone, PartialEq)]
enum Bind {
    Text(String),
    Bytes(Vec<u8>),
}

/// A statement and the values of its `:1`, `:2`, ... placeholders.
#[derive(Debug, Clone, PartialEq)]
struct BoundSql {
    sql: String,
    binds: Vec<Bind>,
}

/// SQL for a value written to a column of type `data_type`: a literal
/// ([`typed_oracle_literal`]), or a placeholder with the value added to
/// `binds` when it is too long for one.
fn value_sql(data_type: Option<&str>, val: &Value, binds: &mut Vec<Bind>) -> Result<String> {
    let text = match val {
        Value::String(s) => s.clone(),
        Value::Array(_) | Value::Object(_) => val.to_string(),
        _ => return typed_oracle_literal(data_type, val),
    };
    let is_binary = val.is_string()
        && data_type.is_some_and(|t| {
            matches!(base_type(t).as_str(), "RAW" | "BLOB")
                || t.to_ascii_uppercase().starts_with("LONG RAW")
        });
    let bind = if is_binary {
        let hex =
            crate::util::values::binary_value_hex(&text, crate::util::values::HexDisplay::ZeroX)
                .map_err(|e| anyhow!(e))?;
        if hex.len() <= MAX_LITERAL_BYTES {
            return typed_oracle_literal(data_type, val);
        }
        let bytes = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
            .collect::<std::result::Result<Vec<u8>, _>>()?;
        Bind::Bytes(bytes)
    } else if text.len() <= MAX_LITERAL_BYTES {
        return typed_oracle_literal(data_type, val);
    } else {
        Bind::Text(text)
    };
    binds.push(bind);
    Ok(format!(":{}", binds.len()))
}

/// Rows sent per round trip by an import.
const IMPORT_BATCH_ROWS: usize = 100;
/// An import batch is also sent once its text reaches this size.
const IMPORT_BATCH_BYTES: usize = 1_000_000;

/// The statements that insert `rows` into `table` (already quoted).
///
/// Rows are grouped into PL/SQL blocks of plain `INSERT`s. `INSERT ALL`
/// won't do: it is limited to 999 columns over all its rows, and gives
/// every row the same generated identity / sequence value. (`VALUES
/// (...), (...)` needs 23ai.) A row with bound values gets a statement
/// of its own.
fn import_statements(
    table: &str,
    columns: &[String],
    col_types: &HashMap<String, String>,
    rows: &[Vec<Value>],
) -> Result<Vec<BoundSql>> {
    fn flush(block: &mut String, count: &mut usize, out: &mut Vec<BoundSql>) {
        if *count > 0 {
            out.push(BoundSql {
                sql: format!("BEGIN\n{}END;", block),
                binds: Vec::new(),
            });
            block.clear();
            *count = 0;
        }
    }

    let cols = columns.iter().map(|c| qi(c)).collect::<Vec<_>>().join(", ");
    let types: Vec<Option<&str>> = columns
        .iter()
        .map(|c| col_types.get(c).map(String::as_str))
        .collect();
    let mut out = Vec::new();
    let (mut block, mut count) = (String::new(), 0usize);
    for row in rows {
        let mut binds = Vec::new();
        let vals = row
            .iter()
            .enumerate()
            .map(|(i, v)| value_sql(types.get(i).copied().flatten(), v, &mut binds))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        let sql = format!("INSERT INTO {} ({}) VALUES ({})", table, cols, vals);
        if !binds.is_empty() {
            flush(&mut block, &mut count, &mut out);
            out.push(BoundSql { sql, binds });
            continue;
        }
        block.push_str(&sql);
        block.push_str(";\n");
        count += 1;
        if count == IMPORT_BATCH_ROWS || block.len() >= IMPORT_BATCH_BYTES {
            flush(&mut block, &mut count, &mut out);
        }
    }
    flush(&mut block, &mut count, &mut out);
    Ok(out)
}

// ---------------------------------------------------------------------------
// Reading values
// ---------------------------------------------------------------------------

/// `YYYY-MM-DD HH:MM:SS[.fraction][ +00:00]`, the shape the other drivers
/// show (and the one `typed_oracle_literal` parses back). `DATE` values
/// have no fraction.
fn timestamp_text(ts: &OracleTimestamp, with_fraction: bool) -> String {
    let mut s = format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        ts.year(),
        ts.month(),
        ts.day(),
        ts.hour(),
        ts.minute(),
        ts.second()
    );
    if with_fraction && ts.nanoseconds() != 0 {
        let frac = format!("{:09}", ts.nanoseconds());
        s.push('.');
        s.push_str(frac.trim_end_matches('0'));
    }
    if ts.is_utc() {
        s.push_str(" +00:00");
    }
    s
}

fn binary_text(bytes: &[u8]) -> Value {
    Value::String(format!("0x{}", hex_encode(bytes)))
}

fn json_value_to_serde(v: &JsonValue) -> Value {
    match v {
        JsonValue::Null => Value::Null,
        JsonValue::Boolean(b) => Value::Bool(*b),
        JsonValue::String(s) => Value::String(s.clone()),
        JsonValue::Number(n) => exact_numeric_text_to_json(&n.to_string()),
        JsonValue::BinaryDouble(f) => f64_to_json(*f),
        JsonValue::BinaryFloat(f) => f32_to_json(*f),
        JsonValue::Timestamp(ts) => Value::String(timestamp_text(ts, true)),
        JsonValue::IntervalDS(i) => Value::String(i.to_string()),
        JsonValue::IntervalYM(i) => Value::String(i.to_string()),
        JsonValue::Raw(b) | JsonValue::JsonId(b) => binary_text(b),
        JsonValue::JsonArray(items) => {
            Value::Array(items.iter().map(json_value_to_serde).collect())
        }
        JsonValue::JsonObject(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), json_value_to_serde(v)))
                .collect(),
        ),
        JsonValue::Vector(vec) => Value::String(format!("{:?}", vec)),
    }
}

/// JSON for column `idx` of `row`, chosen by the column's Oracle type.
fn cell_to_json(row: &Row, idx: usize, meta: &Metadata) -> Value {
    let decoded: std::result::Result<Value, oracledb::Error> = match meta.db_type().name() {
        "DB_TYPE_NUMBER" | "DB_TYPE_BINARY_INTEGER" => row
            .get::<Option<oracledb::OracleNumber>>(idx)
            .map(|v| v.map_or(Value::Null, |n| exact_numeric_text_to_json(&n.to_string()))),
        "DB_TYPE_BINARY_FLOAT" => row
            .get::<Option<f32>>(idx)
            .map(|v| v.map_or(Value::Null, f32_to_json)),
        "DB_TYPE_BINARY_DOUBLE" => row
            .get::<Option<f64>>(idx)
            .map(|v| v.map_or(Value::Null, f64_to_json)),
        "DB_TYPE_BOOLEAN" => row
            .get::<Option<bool>>(idx)
            .map(|v| v.map_or(Value::Null, Value::Bool)),
        "DB_TYPE_DATE" => row
            .get::<Option<OracleTimestamp>>(idx)
            .map(|v| v.map_or(Value::Null, |t| Value::String(timestamp_text(&t, false)))),
        "DB_TYPE_TIMESTAMP" | "DB_TYPE_TIMESTAMP_LTZ" | "DB_TYPE_TIMESTAMP_TZ" => row
            .get::<Option<OracleTimestamp>>(idx)
            .map(|v| v.map_or(Value::Null, |t| Value::String(timestamp_text(&t, true)))),
        "DB_TYPE_RAW" | "DB_TYPE_LONG_RAW" | "DB_TYPE_BLOB" => row
            .get::<Option<Vec<u8>>>(idx)
            .map(|v| v.map_or(Value::Null, |b| binary_text(&b))),
        "DB_TYPE_INTERVAL_DS" => row
            .get::<Option<oracledb::OracleIntervalDS>>(idx)
            .map(|v| v.map_or(Value::Null, |i| Value::String(i.to_string()))),
        "DB_TYPE_INTERVAL_YM" => row
            .get::<Option<oracledb::OracleIntervalYM>>(idx)
            .map(|v| v.map_or(Value::Null, |i| Value::String(i.to_string()))),
        "DB_TYPE_JSON" => row
            .get::<Option<JsonValue>>(idx)
            .map(|v| v.map_or(Value::Null, |j| json_value_to_serde(&j))),
        _ => row
            .get::<Option<String>>(idx)
            .map(|v| v.map_or(Value::Null, Value::String)),
    };
    match decoded {
        Ok(v) => v,
        // A type the grid can't show (an object type, a BFILE, ...):
        // try plain text, else name the type instead of failing the
        // whole result.
        Err(_) => match row.get::<Option<String>>(idx) {
            Ok(v) => v.map_or(Value::Null, Value::String),
            Err(_) => Value::String(format!("({})", meta.data_type())),
        },
    }
}

fn row_to_json(row: &Row) -> Vec<Value> {
    row.columns()
        .iter()
        .enumerate()
        .map(|(i, m)| cell_to_json(row, i, m))
        .collect()
}

fn ora_err(e: oracledb::Error) -> anyhow::Error {
    anyhow::Error::from(e)
}

type Grid = (Vec<String>, Vec<Vec<Value>>);

/// Run a query and read every row.
fn select_all(conn: &Connection, sql: &str) -> Result<Grid> {
    let cursor = conn.query(sql, &[]).map_err(ora_err)?;
    let columns: Vec<String> = cursor
        .columns()
        .iter()
        .map(|m| m.name().to_string())
        .collect();
    let mut rows = Vec::new();
    for row in cursor {
        rows.push(row_to_json(&row.map_err(ora_err)?));
    }
    Ok((columns, rows))
}

fn exec(conn: &Connection, sql: &str) -> Result<u64> {
    Ok(conn.execute(sql, &[]).map_err(ora_err)?.rows_affected())
}

fn exec_bound(conn: &Connection, stmt: &BoundSql) -> Result<u64> {
    let params: Vec<&dyn ToDbValue> = stmt
        .binds
        .iter()
        .map(|b| match b {
            Bind::Text(s) => s as &dyn ToDbValue,
            Bind::Bytes(b) => b as &dyn ToDbValue,
        })
        .collect();
    Ok(conn
        .execute(&stmt.sql, &params)
        .map_err(ora_err)?
        .rows_affected())
}

/// Name the missing grant when a `V$` view can't be read.
fn explain_missing_grant(e: anyhow::Error, what: &str, views: &str) -> anyhow::Error {
    let msg = e.to_string();
    if msg.contains("ORA-00942") || msg.contains("ORA-01031") {
        anyhow!(
            "{what} can't be read with this login. Ask a DBA to grant SELECT_CATALOG_ROLE \
             (or SELECT on {views}). ({msg})"
        )
    } else {
        e
    }
}

/// Whether the session has an open transaction.
fn transaction_open(conn: &Connection) -> Result<bool> {
    let (_, rows) = select_all(
        conn,
        "SELECT DBMS_TRANSACTION.LOCAL_TRANSACTION_ID FROM dual",
    )?;
    Ok(rows
        .first()
        .and_then(|r| r.first())
        .is_some_and(|v| !v.is_null()))
}

fn json_str(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn json_i64(v: Option<&Value>) -> Option<i64> {
    match v? {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn json_f64(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Scripts
// ---------------------------------------------------------------------------

/// Whether a statement starts a PL/SQL unit, which (unlike plain SQL)
/// keeps its `;` terminators and runs until a `/` line or the end of the
/// script.
fn starts_plsql(stmt: &str) -> bool {
    let words = leading_words(stmt, 6);
    let w: Vec<&str> = words.split(' ').collect();
    match w.first().copied().unwrap_or("") {
        "BEGIN" | "DECLARE" => true,
        "CREATE" => {
            let mut i = 1;
            if w.get(i) == Some(&"OR") && w.get(i + 1) == Some(&"REPLACE") {
                i += 2;
            }
            if matches!(w.get(i).copied(), Some("EDITIONABLE" | "NONEDITIONABLE")) {
                i += 1;
            }
            matches!(
                w.get(i).copied(),
                Some("PROCEDURE" | "FUNCTION" | "PACKAGE" | "TRIGGER" | "TYPE" | "LIBRARY")
            )
        }
        _ => false,
    }
}

/// Split an Oracle script into statements the server can run one by one.
///
/// SQL*Plus conventions: a line holding only `/` ends a PL/SQL unit
/// (`BEGIN ... END;`, `CREATE PROCEDURE ...`). Plain SQL statements are
/// split on `;`, which Oracle does not accept at the end of a SQL
/// statement, so it is dropped; a PL/SQL unit keeps its own `;`s and
/// extends to the next `/` line (or the end of the script).
pub fn oracle_statements(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    for chunk in split_on_slash_lines(sql) {
        let stmts = split_sql_statements_for(&chunk, SqlDialect::Oracle);
        let mut i = 0;
        while i < stmts.len() {
            if starts_plsql(&stmts[i]) {
                // Rebuild the rest of the chunk as one unit. The splitter
                // drops the `;` separators, which PL/SQL needs back.
                let block = stmts[i..]
                    .iter()
                    .map(|s| format!("{};", s.trim_end()))
                    .collect::<Vec<_>>()
                    .join("\n");
                out.push(block);
                break;
            }
            out.push(stmts[i].trim().to_string());
            i += 1;
        }
    }
    out.retain(|s| !s.trim().is_empty() && s.trim() != ";");
    out
}

/// Split on lines that contain only `/`, outside of quotes and comments.
fn split_on_slash_lines(sql: &str) -> Vec<String> {
    let chars: Vec<char> = sql.chars().collect();
    let find = |from: usize, pat: &[char]| {
        (from..chars.len())
            .find(|&i| chars[i..].starts_with(pat))
            .map_or(chars.len(), |i| i + pat.len())
    };
    let mut chunks = Vec::new();
    let mut start = 0;
    let mut i = 0;
    while i < chars.len() {
        if i == 0 || chars[i - 1] == '\n' {
            let end = find(i, &['\n']);
            if chars[i..end].iter().collect::<String>().trim() == "/" {
                chunks.push(chars[start..i].iter().collect::<String>());
                start = end;
                i = end;
                continue;
            }
        }
        i = match chars[i] {
            // A doubled `''` reads as two adjacent literals, which ends
            // in the same place.
            '\'' => match oracle_q_quote_end(&chars, i) {
                Some(end) => end.unwrap_or(chars.len()),
                None => find(i + 1, &['\'']),
            },
            '"' => find(i + 1, &['"']),
            // Stop on the newline, so the next line is looked at.
            '-' if chars.get(i + 1) == Some(&'-') => (i..chars.len())
                .find(|&n| chars[n] == '\n')
                .unwrap_or(chars.len()),
            '/' if chars.get(i + 1) == Some(&'*') => find(i + 2, &['*', '/']),
            _ => i + 1,
        };
    }
    chunks.push(chars[start..].iter().collect());
    chunks.retain(|c| !c.trim().is_empty());
    chunks
}

/// The script manages its own transaction: don't commit after each
/// statement.
fn has_transaction_control(stmts: &[String]) -> bool {
    stmts.iter().any(|s| {
        let w = leading_words(s, 2);
        let first = w.split(' ').next().unwrap_or("");
        matches!(first, "COMMIT" | "ROLLBACK" | "SAVEPOINT" | "LOCK") || w == "SET TRANSACTION"
    })
}

/// The script changes session state that must not leak into later work
/// on the shared session.
fn changes_session(stmts: &[String]) -> bool {
    stmts.iter().any(|s| {
        let w = leading_words(s, 2);
        w == "ALTER SESSION" || w == "SET ROLE"
    })
}

/// Run console statements on `conn`. With `autocommit`, every statement
/// that may have changed data is committed right away, like the other
/// engines' autocommit sessions.
///
/// Once `cancel` fires no further statement is started and nothing more
/// is committed; the open transaction is rolled back.
fn run_script(
    conn: &Connection,
    stmts: &[String],
    autocommit: bool,
    cancel: &CancellationToken,
) -> Result<QueryResult> {
    let start = Instant::now();
    let check_cancelled = || match cancel.is_cancelled() {
        true => Err(cancelled_error()),
        false => Ok(()),
    };
    let commit = || {
        check_cancelled()?;
        conn.commit().map_err(ora_err)
    };
    let mut sets: Vec<ResultSet> = Vec::new();
    let mut rows_affected = 0u64;
    let mut failure: Option<anyhow::Error> = None;
    for stmt in stmts {
        let r = (|| -> Result<()> {
            check_cancelled()?;
            let mut st = conn
                .statement(stmt)
                .and_then(|b| b.build())
                .map_err(ora_err)?;
            if st.is_query() {
                let cursor = st.query(&[]).map_err(ora_err)?;
                let mut set = ResultSet::new(
                    cursor
                        .columns()
                        .iter()
                        .map(|m| m.name().to_string())
                        .collect(),
                );
                for row in cursor {
                    check_cancelled()?;
                    let row = row.map_err(ora_err)?;
                    set.push_row(|| row_to_json(&row));
                }
                sets = vec![set];
            } else {
                let is_change = st.is_dml() || st.is_plsql();
                let r = st.execute(&[]).map_err(ora_err)?;
                rows_affected = r.rows_affected();
                sets.clear();
                if autocommit && is_change {
                    commit()?;
                }
            }
            Ok(())
        })();
        if let Err(e) = r {
            failure = Some(e);
            break;
        }
    }

    if autocommit {
        if let Some(e) = failure {
            let _ = conn.rollback();
            return Err(e);
        }
        // A query can open a transaction too (`SELECT ... FOR UPDATE`,
        // a database link); don't leave its locks on the shared session.
        if transaction_open(conn).unwrap_or(false) {
            if let Err(e) = commit() {
                let _ = conn.rollback();
                return Err(e);
            }
        }
    } else {
        // The script controls transactions: roll back one it left open so
        // a later grid save on this shared session can't commit it.
        let open = transaction_open(conn).unwrap_or(true);
        if open {
            conn.rollback().map_err(ora_err)?;
            if failure.is_none() {
                anyhow::bail!(
                    "The script left a transaction open; it was rolled back. \
                     Include COMMIT (or ROLLBACK) in the same run."
                );
            }
        }
        if let Some(e) = failure {
            return Err(e);
        }
    }

    let elapsed = start.elapsed().as_millis() as u64;
    Ok(console_result(
        sets,
        false,
        Vec::new(),
        rows_affected,
        elapsed,
    ))
}

// ---------------------------------------------------------------------------
// Catalog SQL
// ---------------------------------------------------------------------------

/// The column type as written in DDL, from `ALL_TAB_COLUMNS`.
fn format_column_type(
    data_type: &str,
    data_length: Option<i64>,
    char_length: Option<i64>,
    char_used: Option<&str>,
    precision: Option<i64>,
    scale: Option<i64>,
) -> String {
    let dt = data_type.trim();
    match dt {
        "VARCHAR2" | "CHAR" => {
            if char_used == Some("C") {
                format!("{}({} CHAR)", dt, char_length.unwrap_or(0))
            } else {
                format!("{}({})", dt, data_length.unwrap_or(0))
            }
        }
        "NVARCHAR2" | "NCHAR" => format!("{}({})", dt, char_length.unwrap_or(0)),
        "RAW" | "UROWID" => format!("{}({})", dt, data_length.unwrap_or(0)),
        "NUMBER" => match (precision, scale) {
            (None, None) => "NUMBER".to_string(),
            (None, Some(0)) => "INTEGER".to_string(),
            (None, Some(s)) => format!("NUMBER(*,{})", s),
            (Some(p), Some(0)) | (Some(p), None) => format!("NUMBER({})", p),
            (Some(p), Some(s)) => format!("NUMBER({},{})", p, s),
        },
        "FLOAT" => match precision {
            Some(p) => format!("FLOAT({})", p),
            None => "FLOAT".to_string(),
        },
        _ => dt.to_string(),
    }
}

fn columns_sql(schema: &str, table: Option<&str>) -> String {
    let owner = str_lit(schema);
    let table_filter = table
        .map(|t| format!(" AND c.table_name = {}", str_lit(t)))
        .unwrap_or_default();
    format!(
        "SELECT c.table_name, c.column_name, c.data_type, c.data_length, c.char_length, \
                c.char_used, c.data_precision, c.data_scale, c.nullable, c.data_default, \
                c.column_id, c.identity_column, \
                CASE WHEN pk.column_name IS NULL THEN 0 ELSE 1 END AS is_pk \
         FROM all_tab_columns c \
         LEFT JOIN (SELECT cc.table_name, cc.column_name \
                    FROM all_constraints k \
                    JOIN all_cons_columns cc \
                      ON cc.owner = k.owner AND cc.constraint_name = k.constraint_name \
                    WHERE k.owner = {owner} AND k.constraint_type = 'P') pk \
           ON pk.table_name = c.table_name AND pk.column_name = c.column_name \
         WHERE c.owner = {owner}{table_filter} \
         ORDER BY c.table_name, c.column_id"
    )
}

fn column_from_row(r: &[Value]) -> Option<(String, ColumnInfo)> {
    let table = json_str(r.first())?;
    let name = json_str(r.get(1))?;
    let raw_type = json_str(r.get(2)).unwrap_or_default();
    let data_type = format_column_type(
        &raw_type,
        json_i64(r.get(3)),
        json_i64(r.get(4)),
        json_str(r.get(5)).as_deref(),
        json_i64(r.get(6)),
        json_i64(r.get(7)),
    );
    let is_nullable = json_str(r.get(8)).as_deref() != Some("N");
    let default_value = json_str(r.get(9))
        .map(|d| d.trim().to_string())
        .filter(|d| !d.is_empty() && !d.eq_ignore_ascii_case("NULL"));
    let ordinal_position = json_i64(r.get(10)).unwrap_or(0) as i32;
    let is_identity = json_str(r.get(11)).as_deref() == Some("YES");
    let is_primary_key = json_i64(r.get(12)) == Some(1);
    Some((
        table,
        ColumnInfo {
            name,
            data_type,
            is_nullable,
            is_primary_key,
            // Identity columns show their generated default as a sequence
            // call; the grid treats them as auto-generated instead.
            default_value: if is_identity { None } else { default_value },
            ordinal_position,
            is_auto_generated: is_identity,
        },
    ))
}

fn foreign_keys_sql(schema: &str, table: Option<&str>) -> String {
    let table_filter = table
        .map(|t| format!(" AND a.table_name = {}", str_lit(t)))
        .unwrap_or_default();
    format!(
        "SELECT a.table_name, a.constraint_name, ac.column_name, r.table_name, rc.column_name, \
                a.delete_rule \
         FROM all_constraints a \
         JOIN all_cons_columns ac \
           ON ac.owner = a.owner AND ac.constraint_name = a.constraint_name \
         JOIN all_constraints r \
           ON r.owner = a.r_owner AND r.constraint_name = a.r_constraint_name \
         JOIN all_cons_columns rc \
           ON rc.owner = r.owner AND rc.constraint_name = r.constraint_name \
          AND rc.position = ac.position \
         WHERE a.constraint_type = 'R' AND a.owner = {}{} \
         ORDER BY a.table_name, a.constraint_name, ac.position",
        str_lit(schema),
        table_filter
    )
}

fn foreign_key_from_row(r: &[Value]) -> Option<(String, ForeignKeyInfo)> {
    Some((
        json_str(r.first())?,
        ForeignKeyInfo {
            name: json_str(r.get(1))?,
            column: json_str(r.get(2))?,
            referenced_table: json_str(r.get(3))?,
            referenced_column: json_str(r.get(4))?,
            on_delete: json_str(r.get(5)).unwrap_or_else(|| "NO ACTION".to_string()),
            // Oracle has no ON UPDATE action.
            on_update: "NO ACTION".to_string(),
        },
    ))
}

/// Name for a newly created table/column. Oracle folds unquoted identifiers
/// to uppercase, so a plain name typed as `teste` must be stored as `TESTE`
/// (as SQL*Plus / SQL Developer would) or it becomes case-sensitive and every
/// unquoted reference fails with ORA-00942. Names that are not simple
/// identifiers (spaces, mixed punctuation...) are kept exactly as typed.
fn new_object_name(name: &str) -> String {
    let t = name.trim();
    let mut chars = t.chars();
    let simple = matches!(chars.next(), Some(c) if c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '$' | '#'));
    if simple {
        t.to_ascii_uppercase()
    } else {
        t.to_string()
    }
}

fn column_definition_sql(col: &ColumnDefinition) -> Result<String> {
    let data_type = col.data_type.trim();
    if data_type.is_empty() {
        anyhow::bail!("Data type is required for column {}", col.name);
    }
    if type_fragment_is_unsafe(data_type) {
        anyhow::bail!("Invalid character in data type for column {}", col.name);
    }
    let mut def = format!("{} {}", qi(&new_object_name(&col.name)), data_type);
    if let Some(d) = col
        .default_value
        .as_deref()
        .filter(|d| !d.trim().is_empty())
    {
        if default_fragment_is_unsafe(d) {
            anyhow::bail!("Invalid character in default value for column {}", col.name);
        }
        def.push_str(&format!(" DEFAULT {}", d));
    }
    // Identity columns are implicitly NOT NULL; `NULL` would be rejected.
    let identity = data_type.to_ascii_uppercase().contains("IDENTITY");
    if !col.is_nullable {
        def.push_str(" NOT NULL");
    } else if !identity && !col.is_primary_key {
        def.push_str(" NULL");
    }
    Ok(def)
}

fn create_table_sql(
    schema: &str,
    table_name: &str,
    columns: &[ColumnDefinition],
) -> Result<String> {
    if columns.is_empty() {
        anyhow::bail!("At least one column is required");
    }
    let mut parts = Vec::with_capacity(columns.len() + 1);
    for col in columns {
        parts.push(column_definition_sql(col)?);
    }
    let pk: Vec<String> = columns
        .iter()
        .filter(|c| c.is_primary_key)
        .map(|c| qi(&new_object_name(&c.name)))
        .collect();
    if !pk.is_empty() {
        parts.push(format!("PRIMARY KEY ({})", pk.join(", ")));
    }
    Ok(format!(
        "CREATE TABLE {} ({})",
        qualified(schema, &new_object_name(table_name)),
        parts.join(", ")
    ))
}

/// Select list for the data grid: `*`, except `XMLTYPE` columns (which the
/// thin driver can't decode as values) are serialized to text.
fn grid_select_list(columns: &[ColumnInfo]) -> String {
    let needs_rewrite = |c: &ColumnInfo| base_type(&c.data_type) == "XMLTYPE";
    if !columns.iter().any(needs_rewrite) {
        return "t.*".to_string();
    }
    columns
        .iter()
        .map(|c| {
            let col = qi(&c.name);
            if needs_rewrite(c) {
                format!("XMLSERIALIZE(CONTENT t.{col} AS CLOB) AS {col}")
            } else {
                format!("t.{col}")
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn sort_expr(column: &str, data_type: &str) -> Result<String> {
    let col = qi(column);
    match base_type(data_type).as_str() {
        "CLOB" | "NCLOB" => Ok(format!("DBMS_LOB.SUBSTR({col}, 2000, 1)")),
        _ if is_lob_like(data_type) => anyhow::bail!(
            "Column '{column}' ({data_type}) can't be sorted: Oracle has no ordering for \
             that type."
        ),
        _ => Ok(col),
    }
}

/// Recognise a session id `sid,serial#` as shown by the activity view.
fn parse_session_id(pid: &str) -> Option<(u64, u64)> {
    let (a, b) = pid.split_once(',')?;
    Some((a.trim().parse().ok()?, b.trim().parse().ok()?))
}

// ---------------------------------------------------------------------------
// Connection settings
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct ConnParams {
    descriptor: String,
    user: String,
    password: String,
}

/// The connect descriptor for `config`. The "database" field holds the
/// service name; a full descriptor (`(DESCRIPTION=...)`) or an Easy
/// Connect string (`host:port/service`) there is used as is, except with
/// an SSH tunnel: it names its own host, so it would bypass the tunnel.
///
/// With SSL on, every address must use TCPS. The driver always verifies
/// the certificate, against the host it connects to, and has no setting to
/// change either, so options that need that are refused here rather than
/// ignored.
fn connect_descriptor(config: &ConnectionConfig) -> Result<String> {
    let target = config.database.trim();
    let tunnelled = config.ssh_enabled && !config.ssh_host.is_empty();
    if config.ssl && config.trust_server_cert {
        anyhow::bail!(
            "'Trust server certificate' isn't available for Oracle: the driver always verifies \
             the certificate. Turn that option off."
        );
    }
    if config.ssl && tunnelled {
        anyhow::bail!(
            "SSL can't be combined with an SSH tunnel for Oracle: the certificate would be checked \
             against the tunnel's local address and never match. Turn SSL off (the tunnel already \
             encrypts the connection up to the SSH server) or connect without the tunnel."
        );
    }
    if target.starts_with('(') || target.contains('/') {
        if tunnelled {
            anyhow::bail!(
                "A connect descriptor can't be used with an SSH tunnel, because it would bypass \
                 the tunnel. Enter the database host and port in their own fields and only the \
                 service name in the Service name field."
            );
        }
        return if config.ssl {
            require_tcps(target)
        } else {
            Ok(target.to_string())
        };
    }
    if target.is_empty() {
        anyhow::bail!(
            "Oracle needs a service name (for example FREEPDB1 or ORCL) in the Service name field."
        );
    }
    let host = config.host.trim();
    if host.is_empty() {
        anyhow::bail!("Host is required");
    }
    let bad = |s: &str| s.contains(['(', ')', '=']) || s.chars().any(char::is_whitespace);
    if bad(host) || bad(target) {
        anyhow::bail!("Host and service name can't contain spaces, parentheses or '='.");
    }
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let port = if config.port == 0 { 1521 } else { config.port };
    let protocol = if config.ssl { "TCPS" } else { "TCP" };
    Ok(format!(
        "(DESCRIPTION=(ADDRESS=(PROTOCOL={protocol})(HOST={host})(PORT={port}))\
         (CONNECT_DATA=(SERVICE_NAME={target})))"
    ))
}

/// `target` (a descriptor or Easy Connect string) made to use TCPS: an Easy
/// Connect string without a protocol gets `tcps://`; anything that still
/// has an address on another protocol is refused.
fn require_tcps(target: &str) -> Result<String> {
    let has_protocol = |t: &str| {
        t.split_once("://")
            .is_some_and(|(p, _)| p.chars().all(|c| c.is_alphabetic() || "-_".contains(c)))
    };
    let target = if target.starts_with('(') || has_protocol(target) {
        target.to_string()
    } else {
        format!("tcps://{}", target.trim_start_matches('/'))
    };
    // The driver's own reading of it, with every address's protocol spelled out.
    let parsed = oracledb::Config::default()
        .set_connect_string(&target)
        .map_err(|e| anyhow!("Invalid Oracle connect string: {}", e))?
        .get_connect_descriptor()
        .to_ascii_uppercase();
    let addresses = parsed.matches("(PROTOCOL=").count();
    if addresses == 0 || addresses != parsed.matches("(PROTOCOL=TCPS)").count() {
        anyhow::bail!(
            "SSL is on, but the connect string in the Service name field doesn't use TCPS. \
             Use tcps:// or (PROTOCOL=TCPS) for every address, or turn SSL off."
        );
    }
    Ok(target)
}

/// One open session plus its server-side identity (for `KILL SESSION`
/// after a cancel).
struct Session {
    conn: Connection,
    sid: Option<usize>,
    serial: Option<usize>,
}

fn open_session(p: &ConnParams) -> Result<Session> {
    let cfg = oracledb::Config::default()
        .set_credentials(&p.user, &p.password)
        .set_connect_string(&p.descriptor)
        .map_err(|e| anyhow!("Invalid Oracle connect string: {}", e))?
        .set_transport_connect_timeout(Some(CONNECT_TIMEOUT));
    let conn = oracledb::connect(cfg).map_err(|e| anyhow!("Oracle login failed: {}", e))?;
    for stmt in SESSION_SETUP {
        conn.execute(stmt, &[]).map_err(ora_err)?;
    }
    let sid = conn.session_id().ok();
    let serial = conn.serial_num().ok();
    Ok(Session { conn, sid, serial })
}

// ---------------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------------

pub struct OracleDriver {
    /// The shared session; `None` after a cancel or a broken connection
    /// (the next call reconnects).
    session: Mutex<Option<Session>>,
    /// Session for the activity dashboard and for killing sessions, which
    /// must work while a long console query holds the shared one. Opened
    /// on first use and kept, as the dashboard polls.
    monitor: Mutex<Option<Session>>,
    params: Arc<ConnParams>,
    /// Name listed as the connection's only database.
    service: String,
}

impl OracleDriver {
    pub async fn connect(config: &ConnectionConfig) -> Result<Self> {
        let params = Arc::new(ConnParams {
            descriptor: connect_descriptor(config)?,
            user: config.user.clone(),
            password: config.password.clone(),
        });
        let p = params.clone();
        let session = tokio::task::spawn_blocking(move || open_session(&p))
            .await
            .map_err(|e| anyhow!("Oracle connect task failed: {}", e))??;
        let service = session
            .conn
            .service_name()
            .ok()
            .map(str::to_string)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| config.database.trim().to_string());
        Ok(Self {
            session: Mutex::new(Some(session)),
            monitor: Mutex::new(None),
            params,
            service,
        })
    }

    async fn open(&self) -> Result<Session> {
        let p = self.params.clone();
        tokio::task::spawn_blocking(move || open_session(&p))
            .await
            .map_err(|e| anyhow!("Oracle connect task failed: {}", e))?
    }

    /// Run `f` on the shared session.
    async fn with_conn<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&Connection) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        self.with_slot(&self.session, f).await
    }

    /// Run `f` on the session in `slot`, on the blocking pool. The session
    /// is put back afterwards unless it stopped answering.
    async fn with_slot<T, F>(&self, slot: &Mutex<Option<Session>>, f: F) -> Result<T>
    where
        F: FnOnce(&Connection) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let mut slot = slot.lock().await;
        let session = match slot.take() {
            Some(s) => s,
            None => self.open().await?,
        };
        let (session, r, alive) = tokio::task::spawn_blocking(move || {
            let r = f(&session.conn);
            let alive = r.is_ok() || session.conn.ping().is_ok();
            (session, r, alive)
        })
        .await
        .map_err(|e| anyhow!("Oracle worker failed: {}", e))?;
        if alive {
            *slot = Some(session);
        }
        r
    }

    async fn run_select(&self, sql: &str) -> Result<Grid> {
        let sql = sql.to_string();
        self.with_conn(move |c| select_all(c, &sql)).await
    }

    /// [`Self::run_select`] on the monitor session.
    async fn run_monitor_select(&self, sql: &str) -> Result<Grid> {
        let sql = sql.to_string();
        self.with_slot(&self.monitor, move |c| select_all(c, &sql))
            .await
    }

    /// Run DDL (which Oracle commits itself).
    async fn run_ddl(&self, sql: &str) -> Result<()> {
        let sql = sql.to_string();
        self.with_conn(move |c| exec(c, &sql).map(|_| ())).await
    }

    /// Run statements in one transaction: commit when all succeed, roll
    /// back otherwise.
    async fn run_transaction(&self, stmts: Vec<BoundSql>) -> Result<()> {
        self.with_conn(move |c| {
            let r = (|| {
                for s in &stmts {
                    exec_bound(c, s)?;
                }
                c.commit().map_err(ora_err)
            })();
            if r.is_err() {
                let _ = c.rollback();
            }
            r
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch_rows_with(
        &self,
        schema: &str,
        table: &str,
        columns: Vec<ColumnInfo>,
        offset: u64,
        limit: u64,
        sort: Vec<SortSpec>,
        filter: Option<String>,
        count_rows: bool,
    ) -> Result<TableData> {
        if columns.is_empty() {
            anyhow::bail!("Table has no columns (or table not found)");
        }
        let fq = qualified(schema, table);
        let type_of = |name: &str| {
            columns
                .iter()
                .find(|c| c.name == name)
                .map(|c| c.data_type.clone())
                .unwrap_or_default()
        };
        let order = if !sort.is_empty() {
            sort.iter()
                .map(|s| {
                    Ok(format!(
                        "{} {}",
                        sort_expr(&s.column, &type_of(&s.column))?,
                        match s.direction {
                            SortDirection::Asc => "ASC",
                            SortDirection::Desc => "DESC",
                        }
                    ))
                })
                .collect::<Result<Vec<_>>>()?
                .join(", ")
        } else {
            let pk: Vec<String> = columns
                .iter()
                .filter(|c| c.is_primary_key)
                .map(|c| qi(&c.name))
                .collect();
            if !pk.is_empty() {
                pk.join(", ")
            } else {
                columns
                    .iter()
                    .find(|c| !is_lob_like(&c.data_type))
                    .map(|c| qi(&c.name))
                    .unwrap_or_default()
            }
        };

        let mut where_clause = String::new();
        if let Some(f) = filter {
            let t = f.trim();
            if !t.is_empty() {
                if let Some(reason) = filter_unsafe_reason(t) {
                    anyhow::bail!("Filter rejected: {}", reason);
                }
                where_clause = format!(" WHERE {}", t);
            }
        }

        let count_sql = format!("SELECT COUNT(*) FROM {} t{}", fq, where_clause);
        let order_clause = if order.is_empty() {
            String::new()
        } else {
            format!(" ORDER BY {}", order)
        };
        let data_sql = format!(
            "SELECT {} FROM {} t{}{} OFFSET {} ROWS FETCH NEXT {} ROWS ONLY",
            grid_select_list(&columns),
            fq,
            where_clause,
            order_clause,
            offset,
            limit
        );
        let (total_rows, (names, rows)) = self
            .with_conn(move |c| {
                let total = if count_rows {
                    json_i64(select_all(c, &count_sql)?.1.first().and_then(|r| r.first()))
                        .unwrap_or(0)
                } else {
                    -1
                };
                Ok((total, select_all(c, &data_sql)?))
            })
            .await?;

        let ordered: Vec<ColumnInfo> = names
            .iter()
            .filter_map(|n| columns.iter().find(|c| &c.name == n).cloned())
            .collect();
        let columns_out = if !names.is_empty() && ordered.len() == names.len() {
            ordered
        } else {
            columns
        };
        Ok(TableData {
            columns: columns_out,
            rows,
            total_rows,
            offset,
            limit,
        })
    }

    async fn column_types(&self, schema: &str, table: &str) -> HashMap<String, String> {
        self.list_columns("", schema, table)
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|c| (c.name, c.data_type))
            .collect()
    }
}

#[async_trait]
impl DatabaseDriver for OracleDriver {
    async fn list_databases(&self) -> Result<Vec<DatabaseInfo>> {
        Ok(vec![DatabaseInfo {
            name: self.service.clone(),
        }])
    }

    async fn list_schemas(&self, _database: &str) -> Result<Vec<SchemaInfo>> {
        let sql = "SELECT username FROM all_users \
                   WHERE oracle_maintained = 'N' OR username = USER \
                   ORDER BY CASE WHEN username = USER THEN 0 ELSE 1 END, username";
        let (_, rows) = self.run_select(sql).await?;
        Ok(rows
            .iter()
            .filter_map(|r| json_str(r.first()).map(|name| SchemaInfo { name }))
            .collect())
    }

    async fn list_tables(&self, _database: &str, schema: &str) -> Result<Vec<TableInfo>> {
        let owner = str_lit(schema);
        let sql = format!(
            // A materialized view's rows live in a table of the same name.
            "SELECT t.table_name, \
                    CASE WHEN m.mview_name IS NULL THEN 'BASE TABLE' \
                         ELSE 'MATERIALIZED VIEW' END AS table_type, \
                    t.num_rows \
             FROM all_tables t \
             LEFT JOIN all_mviews m ON m.owner = t.owner AND m.mview_name = t.table_name \
             WHERE t.owner = {owner} AND t.dropped = 'NO' AND t.nested = 'NO' \
               AND t.secondary = 'N' AND (t.iot_type IS NULL OR t.iot_type = 'IOT') \
             UNION ALL \
             SELECT view_name, 'VIEW', NULL FROM all_views WHERE owner = {owner} \
             ORDER BY 1"
        );
        let (_, rows) = self.run_select(&sql).await?;
        Ok(rows
            .iter()
            .filter_map(|r| {
                Some(TableInfo {
                    name: json_str(r.first())?,
                    schema: schema.to_string(),
                    table_type: json_str(r.get(1))?,
                    row_count_estimate: json_i64(r.get(2)),
                    ..Default::default()
                })
            })
            .collect())
    }

    async fn list_columns(
        &self,
        _database: &str,
        schema: &str,
        table: &str,
    ) -> Result<Vec<ColumnInfo>> {
        let (_, rows) = self.run_select(&columns_sql(schema, Some(table))).await?;
        Ok(rows
            .iter()
            .filter_map(|r| column_from_row(r).map(|(_, c)| c))
            .collect())
    }

    async fn get_schema_graph(&self, database: &str, schema: &str) -> Result<Vec<TableGraph>> {
        let tables = self.list_tables(database, schema).await?;
        let cols_sql = columns_sql(schema, None);
        let fks_sql = foreign_keys_sql(schema, None);
        let ((_, col_rows), (_, fk_rows)) = self
            .with_conn(move |c| Ok((select_all(c, &cols_sql)?, select_all(c, &fks_sql)?)))
            .await?;
        let mut columns: HashMap<String, Vec<ColumnInfo>> = HashMap::new();
        for r in &col_rows {
            if let Some((t, col)) = column_from_row(r) {
                columns.entry(t).or_default().push(col);
            }
        }
        let mut fks: HashMap<String, Vec<ForeignKeyInfo>> = HashMap::new();
        for r in &fk_rows {
            if let Some((t, fk)) = foreign_key_from_row(r) {
                fks.entry(t).or_default().push(fk);
            }
        }
        Ok(crate::db::assemble_schema_graph(tables, columns, fks))
    }

    async fn list_indexes(
        &self,
        _database: &str,
        schema: &str,
        table: &str,
    ) -> Result<Vec<IndexInfo>> {
        let sql = format!(
            "SELECT i.index_name, i.uniqueness, i.index_type, \
                    LISTAGG(c.column_name, ',') WITHIN GROUP (ORDER BY c.column_position) \
             FROM all_indexes i \
             JOIN all_ind_columns c ON c.index_owner = i.owner AND c.index_name = i.index_name \
             WHERE i.table_owner = {s} AND i.table_name = {t} \
               AND NOT EXISTS (SELECT 1 FROM all_constraints k \
                               WHERE k.owner = i.table_owner AND k.table_name = i.table_name \
                                 AND k.constraint_type = 'P' AND k.index_name = i.index_name) \
             GROUP BY i.index_name, i.uniqueness, i.index_type \
             ORDER BY i.index_name",
            s = str_lit(schema),
            t = str_lit(table),
        );
        let (_, rows) = self.run_select(&sql).await?;
        Ok(rows
            .iter()
            .filter_map(|r| {
                Some(IndexInfo {
                    name: json_str(r.first())?,
                    is_unique: json_str(r.get(1)).as_deref() == Some("UNIQUE"),
                    index_type: json_str(r.get(2)).unwrap_or_default(),
                    columns: json_str(r.get(3))
                        .map(|s| s.split(',').map(str::to_string).collect())
                        .unwrap_or_default(),
                })
            })
            .collect())
    }

    async fn list_foreign_keys(
        &self,
        _database: &str,
        schema: &str,
        table: &str,
    ) -> Result<Vec<ForeignKeyInfo>> {
        let (_, rows) = self
            .run_select(&foreign_keys_sql(schema, Some(table)))
            .await?;
        Ok(rows
            .iter()
            .filter_map(|r| foreign_key_from_row(r).map(|(_, fk)| fk))
            .collect())
    }

    async fn list_functions(&self, _database: &str, schema: &str) -> Result<Vec<FunctionInfo>> {
        let sql = format!(
            "SELECT o.object_name, o.owner, \
                    NVL((SELECT a.data_type FROM all_arguments a \
                         WHERE a.owner = o.owner AND a.object_name = o.object_name \
                           AND a.package_name IS NULL AND a.position = 0 \
                           AND ROWNUM = 1), ' ') AS ret, \
                    o.object_type \
             FROM all_objects o \
             WHERE o.owner = {} AND o.object_type IN ('FUNCTION', 'PROCEDURE', 'PACKAGE') \
             ORDER BY o.object_name",
            str_lit(schema)
        );
        let (_, rows) = self.run_select(&sql).await?;
        Ok(rows
            .iter()
            .filter_map(|r| {
                Some(FunctionInfo {
                    name: json_str(r.first())?,
                    schema: json_str(r.get(1))?,
                    return_type: json_str(r.get(2)).unwrap_or_default().trim().to_string(),
                    language: "PL/SQL".to_string(),
                    kind: json_str(r.get(3)).unwrap_or_default(),
                })
            })
            .collect())
    }

    async fn list_schema_objects(
        &self,
        _database: &str,
        schema: &str,
        object_type: &str,
    ) -> Result<Vec<String>> {
        if !matches!(object_type, "SEQUENCE" | "SYNONYM") {
            anyhow::bail!("Listing '{}' is not supported on Oracle", object_type);
        }
        // ISEQ$$_ sequences belong to identity columns and can't be
        // changed or dropped on their own.
        let sql = format!(
            "SELECT object_name FROM all_objects \
             WHERE owner = {} AND object_type = {} AND object_name NOT LIKE 'ISEQ$$%' \
             ORDER BY object_name",
            str_lit(schema),
            str_lit(object_type)
        );
        let (_, rows) = self.run_select(&sql).await?;
        Ok(rows.iter().filter_map(|r| json_str(r.first())).collect())
    }

    async fn list_triggers(
        &self,
        _database: &str,
        schema: &str,
        table: &str,
    ) -> Result<Vec<TriggerInfo>> {
        let sql = format!(
            "SELECT trigger_name, table_name, triggering_event, trigger_type \
             FROM all_triggers WHERE table_owner = {} AND table_name = {} \
             ORDER BY trigger_name",
            str_lit(schema),
            str_lit(table)
        );
        let (_, rows) = self.run_select(&sql).await?;
        Ok(rows
            .iter()
            .filter_map(|r| {
                let trigger_type = json_str(r.get(3)).unwrap_or_default();
                let timing = trigger_type
                    .split(" EACH")
                    .next()
                    .unwrap_or(&trigger_type)
                    .trim()
                    .to_string();
                Some(TriggerInfo {
                    name: json_str(r.first())?,
                    table_name: json_str(r.get(1))?,
                    event: json_str(r.get(2)).unwrap_or_default(),
                    timing,
                })
            })
            .collect())
    }

    async fn get_table_stats(
        &self,
        _database: &str,
        schema: &str,
        table: &str,
    ) -> Result<TableStats> {
        let count_sql = format!("SELECT COUNT(*) FROM {}", qualified(schema, table));
        let (s, t) = (str_lit(schema), str_lit(table));
        let index_names = format!(
            "SELECT index_name FROM all_indexes WHERE table_owner = {s} AND table_name = {t}"
        );
        // DBA_SEGMENTS needs a privilege; USER_SEGMENTS covers the
        // user's own tables.
        let dba_sql = format!(
            "SELECT NVL(SUM(CASE WHEN segment_name = {t} THEN bytes END), 0), \
                    NVL(SUM(CASE WHEN segment_name <> {t} THEN bytes END), 0) \
             FROM dba_segments WHERE owner = {s} \
               AND (segment_name = {t} OR segment_name IN ({index_names}))"
        );
        let user_sql = format!(
            "SELECT NVL(SUM(CASE WHEN segment_name = {t} THEN bytes END), 0), \
                    NVL(SUM(CASE WHEN segment_name <> {t} THEN bytes END), 0) \
             FROM user_segments WHERE USER = {s} \
               AND (segment_name = {t} OR segment_name IN ({index_names}))"
        );
        let (row_count, sizes) = self
            .with_conn(move |c| {
                let n = json_i64(select_all(c, &count_sql)?.1.first().and_then(|r| r.first()))
                    .unwrap_or(-1);
                let sizes = select_all(c, &dba_sql)
                    .or_else(|_| select_all(c, &user_sql))
                    .ok()
                    .and_then(|(_, rows)| rows.into_iter().next())
                    .map(|r| {
                        (
                            json_i64(r.first()).unwrap_or(0),
                            json_i64(r.get(1)).unwrap_or(0),
                        )
                    });
                Ok((n, sizes))
            })
            .await?;
        let kb = |b: i64| format!("{} KB", b / 1024);
        let (data, index) = sizes.unwrap_or((0, 0));
        Ok(TableStats {
            table_name: format!("{}.{}", schema, table),
            row_count,
            total_size: kb(data + index),
            data_size: kb(data),
            index_size: kb(index),
            last_vacuum: None,
            last_analyze: None,
            dead_tuples: None,
            live_tuples: None,
        })
    }

    async fn fetch_rows(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        offset: u64,
        limit: u64,
        sort: Vec<SortSpec>,
        filter: Option<String>,
    ) -> Result<TableData> {
        let columns = self.list_columns(database, schema, table).await?;
        self.fetch_rows_with(schema, table, columns, offset, limit, sort, filter, true)
            .await
    }

    async fn fetch_export_page(
        &self,
        _database: &str,
        schema: &str,
        table: &str,
        columns: &[ColumnInfo],
        offset: u64,
        limit: u64,
        sort: Vec<SortSpec>,
        filter: Option<String>,
    ) -> Result<TableData> {
        self.fetch_rows_with(
            schema,
            table,
            columns.to_vec(),
            offset,
            limit,
            sort,
            filter,
            false,
        )
        .await
    }

    async fn execute_query(&self, database: &str, sql: &str) -> Result<QueryResult> {
        self.execute_query_cancellable(database, sql, CancellationToken::new())
            .await
    }

    /// The thin driver can't interrupt a call in progress, so a cancel
    /// abandons the session: the blocking task keeps it until the server
    /// answers the statement in progress, then rolls that statement back,
    /// skips the rest of the script and closes the session. The session is
    /// additionally killed from a new connection when the login may do so.
    /// The next call opens a fresh session.
    ///
    /// Without transaction control in the script, statements that had
    /// finished before the cancel are already committed and stay so.
    async fn execute_query_cancellable(
        &self,
        _database: &str,
        sql: &str,
        cancel: CancellationToken,
    ) -> Result<QueryResult> {
        let stmts = oracle_statements(sql);
        if stmts.is_empty() {
            return Err(anyhow!("Query is empty"));
        }
        let autocommit = !has_transaction_control(&stmts);
        let reset_session = changes_session(&stmts);

        let mut slot = unless_cancelled(
            async { Ok::<_, anyhow::Error>(self.session.lock().await) },
            &cancel,
        )
        .await?;
        let session = match slot.take() {
            Some(s) => s,
            None => unless_cancelled(self.open(), &cancel).await?,
        };
        let (sid, serial) = (session.sid, session.serial);
        let token = cancel.clone();
        let mut handle = tokio::task::spawn_blocking(move || {
            let r = run_script(&session.conn, &stmts, autocommit, &token);
            let alive = r.is_ok() || session.conn.ping().is_ok();
            (session, r, alive)
        });
        tokio::select! {
            biased;
            joined = &mut handle => {
                let (session, r, alive) =
                    joined.map_err(|e| anyhow!("Oracle worker failed: {}", e))?;
                let mut r = r;
                if alive && !reset_session {
                    *slot = Some(session);
                } else if reset_session {
                    // ALTER SESSION / SET ROLE only apply to this run.
                    drop(session);
                    if let Ok(res) = r.as_mut() {
                        res.notices.push(SESSION_RESET_NOTICE.to_string());
                    }
                }
                r
            }
            _ = cancel.cancelled() => {
                drop(slot);
                if let (Some(sid), Some(serial)) = (sid, serial) {
                    let p = self.params.clone();
                    tokio::task::spawn_blocking(move || {
                        if let Ok(s) = open_session(&p) {
                            let _ = s.conn.execute(
                                &format!("ALTER SYSTEM KILL SESSION '{},{}' IMMEDIATE", sid, serial),
                                &[],
                            );
                        }
                    });
                }
                Err(cancelled_error())
            }
        }
    }

    /// One query on a session of its own, so a long export doesn't hold
    /// the shared session; whatever it might change is rolled back when
    /// the session ends.
    async fn stream_query(
        &self,
        _database: &str,
        sql: &str,
        sink: &mut crate::db::stream::RowSink,
    ) -> Result<()> {
        let stmts = oracle_statements(sql);
        if stmts.len() > 1 {
            anyhow::bail!(crate::db::stream::MULTIPLE_STATEMENTS_MESSAGE);
        }
        let stmt = crate::db::stream::single_query(
            stmts.first().map(String::as_str).unwrap_or(""),
            SqlDialect::Oracle,
            &["SELECT", "WITH"],
        )?;
        enum Msg {
            Columns(Vec<String>),
            Row(Vec<Value>),
        }
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Result<Msg>>(crate::db::stream::BATCH_ROWS);
        let p = self.params.clone();
        let producer = tokio::task::spawn_blocking(move || {
            let run = || -> Result<()> {
                // No `SET TRANSACTION READ ONLY`: its snapshot refuses
                // (ORA-01466) tables whose DDL changed moments before. Only
                // SELECT / WITH get here, and nothing is ever committed.
                let s = open_session(&p)?;
                let cursor = s.conn.query(&stmt, &[]).map_err(ora_err)?;
                let names = cursor
                    .columns()
                    .iter()
                    .map(|m| m.name().to_string())
                    .collect();
                if tx.blocking_send(Ok(Msg::Columns(names))).is_err() {
                    return Ok(());
                }
                for row in cursor {
                    let row = row.map_err(ora_err)?;
                    if tx.blocking_send(Ok(Msg::Row(row_to_json(&row)))).is_err() {
                        break;
                    }
                }
                let _ = s.conn.rollback();
                Ok(())
            };
            if let Err(e) = run() {
                let _ = tx.blocking_send(Err(e));
            }
        });
        let mut result = Ok(());
        while let Some(msg) = rx.recv().await {
            let r = match msg {
                Ok(Msg::Columns(names)) => sink.columns(names, Vec::new()).await,
                Ok(Msg::Row(row)) => sink.row(row).await,
                Err(e) => Err(e),
            };
            if let Err(e) = r {
                result = Err(e);
                break;
            }
        }
        drop(rx);
        let _ = producer.await;
        result
    }

    async fn explain_query(&self, _database: &str, sql: &str) -> Result<ExplainResult> {
        let start = Instant::now();
        let stmt = oracle_statements(sql)
            .into_iter()
            .next()
            .unwrap_or_default();
        let r = self
            .with_conn(move |c| {
                let id = "TABLIO";
                exec(
                    c,
                    &format!("DELETE FROM plan_table WHERE statement_id = '{id}'"),
                )
                .ok();
                let explained = (|| {
                    exec(
                        c,
                        &format!("EXPLAIN PLAN SET STATEMENT_ID = '{id}' FOR {stmt}"),
                    )?;
                    let (_, top) = select_all(
                        c,
                        &format!(
                            "SELECT operation, options, object_name, cost, cardinality, bytes \
                             FROM plan_table WHERE statement_id = '{id}' AND id = 0"
                        ),
                    )?;
                    let (_, lines) = select_all(
                        c,
                        &format!(
                            "SELECT plan_table_output FROM \
                             TABLE(DBMS_XPLAN.DISPLAY('PLAN_TABLE', '{id}', 'TYPICAL'))"
                        ),
                    )?;
                    Ok::<_, anyhow::Error>((top, lines))
                })();
                // PLAN_TABLE rows are this session's scratch data.
                let _ = c.rollback();
                explained
            })
            .await;
        let elapsed = start.elapsed().as_millis() as u64;
        match r {
            Ok((top, lines)) => {
                let top = top.into_iter().next().unwrap_or_default();
                let raw = lines
                    .iter()
                    .filter_map(|l| json_str(l.first()))
                    .collect::<Vec<_>>()
                    .join("\n");
                let operation = [json_str(top.first()), json_str(top.get(1))]
                    .into_iter()
                    .flatten()
                    .collect::<Vec<_>>()
                    .join(" ");
                Ok(ExplainResult {
                    plan: ExplainNode {
                        node_type: if operation.is_empty() {
                            "Oracle EXPLAIN PLAN".to_string()
                        } else {
                            operation
                        },
                        relation: json_str(top.get(2)),
                        startup_cost: 0.0,
                        total_cost: json_f64(top.get(3)).unwrap_or(0.0),
                        actual_time_ms: None,
                        rows_estimated: json_i64(top.get(4)).unwrap_or(0).max(0) as u64,
                        rows_actual: None,
                        width: json_i64(top.get(5)).unwrap_or(0).max(0) as u64,
                        filter: None,
                        children: vec![],
                    },
                    raw_text: raw,
                    execution_time_ms: elapsed,
                })
            }
            Err(e) => Ok(ExplainResult {
                plan: ExplainNode {
                    node_type: "Explain".to_string(),
                    relation: None,
                    startup_cost: 0.0,
                    total_cost: 0.0,
                    actual_time_ms: Some(elapsed as f64),
                    rows_estimated: 0,
                    rows_actual: None,
                    width: 0,
                    filter: Some(sql.to_string()),
                    children: vec![],
                },
                raw_text: format!("Could not run EXPLAIN PLAN: {}", e),
                execution_time_ms: elapsed,
            }),
        }
    }

    /// Parse-only check for single queries. Oracle runs DDL while parsing
    /// it, so nothing else is sent to the server; and a busy session (a
    /// console query running) is not waited for.
    async fn validate_query(&self, _database: &str, sql: &str) -> Result<Option<ValidationError>> {
        if sql.trim().is_empty() {
            return Ok(Some(ValidationError {
                message: "Empty query".to_string(),
                position: None,
            }));
        }
        let stmts = oracle_statements(sql);
        if stmts.len() != 1 {
            return Ok(None);
        }
        let stmt = stmts.into_iter().next().unwrap_or_default();
        if !crate::util::sql::statement_is_select_like(&stmt, &["SELECT", "WITH"]) {
            return Ok(None);
        }
        let Ok(mut slot) = self.session.try_lock() else {
            return Ok(None);
        };
        let Some(session) = slot.take() else {
            return Ok(None);
        };
        let (session, r) = tokio::task::spawn_blocking(move || {
            let r = session
                .conn
                .statement(&stmt)
                .and_then(|b| b.build())
                .and_then(|mut st| st.ensure_fully_parsed());
            (session, r)
        })
        .await
        .map_err(|e| anyhow!("Oracle worker failed: {}", e))?;
        *slot = Some(session);
        Ok(r.err().map(|e| ValidationError {
            message: e.to_string(),
            position: None,
        }))
    }

    async fn get_ddl(
        &self,
        _database: &str,
        schema: &str,
        object_name: &str,
        object_type: &str,
    ) -> Result<String> {
        let kind = match object_type.to_uppercase().as_str() {
            "TABLE" | "BASE TABLE" => "TABLE",
            "VIEW" => "VIEW",
            "INDEX" => "INDEX",
            "FUNCTION" => "FUNCTION",
            "PROCEDURE" => "PROCEDURE",
            "PACKAGE" => "PACKAGE",
            "TRIGGER" => "TRIGGER",
            "SEQUENCE" => "SEQUENCE",
            "SYNONYM" => "SYNONYM",
            "MATERIALIZED VIEW" => "MATERIALIZED_VIEW",
            other => anyhow::bail!("DDL for '{}' is not supported on Oracle", other),
        };
        let sql = format!(
            "SELECT DBMS_METADATA.GET_DDL({}, {}, {}) FROM dual",
            str_lit(kind),
            str_lit(object_name),
            str_lit(schema)
        );
        let (_, rows) = self
            .with_conn(move |c| {
                // Leave out storage / tablespace clauses and end the DDL
                // with a terminator, like the other engines' DDL views.
                let _ = exec(
                    c,
                    "BEGIN \
                       DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, 'STORAGE', FALSE); \
                       DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, 'SEGMENT_ATTRIBUTES', FALSE); \
                       DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, 'SQLTERMINATOR', TRUE); \
                     END;",
                );
                select_all(c, &sql)
            })
            .await?;
        rows.first()
            .and_then(|r| json_str(r.first()))
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("No DDL returned"))
    }

    async fn apply_changes(&self, changes: &DataChanges) -> Result<()> {
        let fq = qualified(&changes.schema, &changes.table);
        let col_types = self.column_types(&changes.schema, &changes.table).await;
        let lit = |col: &str, val: &Value, binds: &mut Vec<Bind>| -> Result<String> {
            value_sql(col_types.get(col).map(String::as_str), val, binds)
        };
        let pk_where = |pk: &[(String, Value)], binds: &mut Vec<Bind>| -> Result<String> {
            Ok(pk
                .iter()
                .map(|(col, val)| {
                    if val.is_null() {
                        Ok(format!("{} IS NULL", qi(col)))
                    } else {
                        Ok(format!("{} = {}", qi(col), lit(col, val, binds)?))
                    }
                })
                .collect::<Result<Vec<_>>>()?
                .join(" AND "))
        };

        // (sql, row that must match: action + key)
        let mut stmts: Vec<(BoundSql, Option<(&'static str, Vec<(String, Value)>)>)> = Vec::new();
        for u in &changes.updates {
            if u.primary_key_values.is_empty() {
                anyhow::bail!("Cannot update row: no primary key values provided");
            }
            let mut binds = Vec::new();
            let sql = format!(
                "UPDATE {} SET {} = {} WHERE {}",
                fq,
                qi(&u.column_name),
                lit(&u.column_name, &u.new_value, &mut binds)?,
                pk_where(&u.primary_key_values, &mut binds)?
            );
            stmts.push((
                BoundSql { sql, binds },
                Some(("update", u.primary_key_values.clone())),
            ));
        }
        for ins in &changes.inserts {
            let mut binds = Vec::new();
            let sql = if ins.values.is_empty() {
                // Oracle has no `DEFAULT VALUES`.
                let cols = self
                    .list_columns("", &changes.schema, &changes.table)
                    .await?;
                let first = cols
                    .first()
                    .ok_or_else(|| anyhow!("Table has no columns"))?;
                format!("INSERT INTO {} ({}) VALUES (DEFAULT)", fq, qi(&first.name))
            } else {
                let cols: Vec<String> = ins.values.iter().map(|(n, _)| qi(n)).collect();
                let vals: Vec<String> = ins
                    .values
                    .iter()
                    .map(|(c, v)| lit(c, v, &mut binds))
                    .collect::<Result<_>>()?;
                format!(
                    "INSERT INTO {} ({}) VALUES ({})",
                    fq,
                    cols.join(", "),
                    vals.join(", ")
                )
            };
            stmts.push((BoundSql { sql, binds }, None));
        }
        for d in &changes.deletes {
            if d.primary_key_values.is_empty() {
                anyhow::bail!("Cannot delete row: no primary key values provided");
            }
            let mut binds = Vec::new();
            let sql = format!(
                "DELETE FROM {} WHERE {}",
                fq,
                pk_where(&d.primary_key_values, &mut binds)?
            );
            stmts.push((
                BoundSql { sql, binds },
                Some(("delete", d.primary_key_values.clone())),
            ));
        }

        self.with_conn(move |c| {
            let r = (|| {
                for (stmt, must_match) in &stmts {
                    let n = exec_bound(c, stmt)?;
                    if let Some((action, pk)) = must_match {
                        crate::util::sql::ensure_row_matched(n, action, pk)?;
                    }
                }
                c.commit().map_err(ora_err)
            })();
            if r.is_err() {
                let _ = c.rollback();
            }
            r
        })
        .await
    }

    async fn create_table(
        &self,
        _database: &str,
        schema: &str,
        table_name: &str,
        columns: &[ColumnDefinition],
    ) -> Result<()> {
        let sql = create_table_sql(schema, table_name, columns)?;
        self.run_ddl(&sql).await
    }

    async fn alter_table(
        &self,
        database: &str,
        schema: &str,
        table_name: &str,
        operations: &[AlterTableOperation],
    ) -> Result<()> {
        let mut current = table_name.to_string();
        for op in operations {
            let fq = qualified(schema, &current);
            let stmt = match op {
                AlterTableOperation::AddColumn { column } => {
                    format!(
                        "ALTER TABLE {} ADD ({})",
                        fq,
                        column_definition_sql(column)?
                    )
                }
                AlterTableOperation::DropColumn { column_name } => {
                    format!("ALTER TABLE {} DROP COLUMN {}", fq, qi(column_name))
                }
                AlterTableOperation::RenameColumn { old_name, new_name } => format!(
                    "ALTER TABLE {} RENAME COLUMN {} TO {}",
                    fq,
                    qi(old_name),
                    qi(&new_object_name(new_name))
                ),
                AlterTableOperation::ChangeColumnType {
                    column_name,
                    new_type,
                } => {
                    if type_fragment_is_unsafe(new_type) || new_type.trim().is_empty() {
                        anyhow::bail!("Invalid data type for column {}", column_name);
                    }
                    format!(
                        "ALTER TABLE {} MODIFY ({} {})",
                        fq,
                        qi(column_name),
                        new_type.trim()
                    )
                }
                AlterTableOperation::RenameTable { new_name } => {
                    let new_name = new_object_name(new_name);
                    let stmt = format!("ALTER TABLE {} RENAME TO {}", fq, qi(&new_name));
                    current = new_name;
                    stmt
                }
                AlterTableOperation::SetNullable {
                    column_name,
                    nullable,
                } => {
                    // Oracle rejects MODIFY ... NULL on a column that is
                    // already nullable (and NOT NULL likewise).
                    let cols = self.list_columns(database, schema, &current).await?;
                    let col = cols
                        .iter()
                        .find(|c| c.name == *column_name)
                        .ok_or_else(|| anyhow!("Column {} not found", column_name))?;
                    if col.is_nullable == *nullable {
                        continue;
                    }
                    format!(
                        "ALTER TABLE {} MODIFY ({} {})",
                        fq,
                        qi(column_name),
                        if *nullable { "NULL" } else { "NOT NULL" }
                    )
                }
                AlterTableOperation::SetDefault {
                    column_name,
                    default_value,
                } => {
                    let d = default_value
                        .as_deref()
                        .map(str::trim)
                        .filter(|d| !d.is_empty())
                        .unwrap_or("NULL");
                    if default_fragment_is_unsafe(d) {
                        anyhow::bail!("Invalid character in default value for {}", column_name);
                    }
                    format!(
                        "ALTER TABLE {} MODIFY ({} DEFAULT {})",
                        fq,
                        qi(column_name),
                        d
                    )
                }
            };
            self.run_ddl(&stmt).await?;
        }
        Ok(())
    }

    async fn drop_object(
        &self,
        _database: &str,
        schema: &str,
        object_name: &str,
        object_type: &str,
    ) -> Result<()> {
        let fq = qualified(schema, object_name);
        let sql = match object_type.to_uppercase().as_str() {
            "TABLE" | "BASE TABLE" => format!("DROP TABLE {}", fq),
            "VIEW" => format!("DROP VIEW {}", fq),
            "MATERIALIZED VIEW" => format!("DROP MATERIALIZED VIEW {}", fq),
            "INDEX" => format!("DROP INDEX {}", fq),
            "SEQUENCE" => format!("DROP SEQUENCE {}", fq),
            "FUNCTION" => format!("DROP FUNCTION {}", fq),
            "PROCEDURE" => format!("DROP PROCEDURE {}", fq),
            "PACKAGE" => format!("DROP PACKAGE {}", fq),
            "TRIGGER" => format!("DROP TRIGGER {}", fq),
            "SYNONYM" => format!("DROP SYNONYM {}", fq),
            other => anyhow::bail!("Unsupported drop type {}", other),
        };
        self.run_ddl(&sql).await
    }

    async fn truncate_table(&self, _database: &str, schema: &str, table_name: &str) -> Result<()> {
        self.run_ddl(&format!("TRUNCATE TABLE {}", qualified(schema, table_name)))
            .await
    }

    async fn import_data(
        &self,
        _database: &str,
        schema: &str,
        table: &str,
        columns: &[String],
        rows: &[Vec<Value>],
    ) -> Result<u64> {
        if rows.is_empty() {
            return Ok(0);
        }
        let col_types = self.column_types(schema, table).await;
        let stmts = import_statements(&qualified(schema, table), columns, &col_types, rows)?;
        self.run_transaction(stmts).await?;
        Ok(rows.len() as u64)
    }

    async fn get_server_activity(&self) -> Result<Vec<ServerActivity>> {
        // Needs SELECT on V$SESSION / V$SQL (e.g. SELECT_CATALOG_ROLE).
        let sql = "SELECT s.sid || ',' || s.serial#, s.username, s.schemaname, s.status, \
                          q.sql_text, s.last_call_et * 1000, s.machine \
                   FROM v$session s \
                   LEFT JOIN v$sql q ON q.sql_id = s.sql_id AND q.child_number = s.sql_child_number \
                   WHERE s.type = 'USER' AND s.sid <> SYS_CONTEXT('USERENV', 'SID') \
                   ORDER BY s.last_call_et DESC";
        let (_, rows) = self
            .run_monitor_select(sql)
            .await
            .map_err(|e| explain_missing_grant(e, "Server activity", "V_$SESSION and V_$SQL"))?;
        Ok(rows
            .iter()
            .filter_map(|r| {
                Some(ServerActivity {
                    pid: json_str(r.first())?,
                    user: json_str(r.get(1)).unwrap_or_default(),
                    database: json_str(r.get(2)).unwrap_or_default(),
                    state: json_str(r.get(3)).unwrap_or_default(),
                    query: json_str(r.get(4)).unwrap_or_default(),
                    duration_ms: json_f64(r.get(5)),
                    client_addr: json_str(r.get(6)).unwrap_or_default(),
                })
            })
            .collect())
    }

    async fn get_database_stats(&self) -> Result<DatabaseStats> {
        Ok(DatabaseStats {
            active_connections: 0,
            idle_connections: 0,
            idle_in_transaction: 0,
            total_connections: 0,
            xact_commit: 0,
            xact_rollback: 0,
            tup_inserted: 0,
            tup_updated: 0,
            tup_deleted: 0,
            tup_fetched: 0,
            blks_read: 0,
            blks_hit: 0,
            timestamp_ms: 0.0,
        })
    }

    async fn get_locks(&self) -> Result<Vec<LockInfo>> {
        Ok(vec![])
    }

    async fn get_server_config(&self) -> Result<Vec<ServerConfigEntry>> {
        // Needs SELECT on V$PARAMETER.
        let sql = "SELECT name, value, description, issys_modifiable, isdefault, \
                          ismodified \
                   FROM v$parameter ORDER BY name";
        let (_, rows) = self
            .run_monitor_select(sql)
            .await
            .map_err(|e| explain_missing_grant(e, "Server configuration", "V_$PARAMETER"))?;
        Ok(rows
            .iter()
            .filter_map(|r| {
                Some(ServerConfigEntry {
                    name: json_str(r.first())?,
                    setting: json_str(r.get(1)).unwrap_or_default(),
                    unit: None,
                    category: "Parameters".to_string(),
                    description: json_str(r.get(2)).unwrap_or_default(),
                    context: json_str(r.get(3)).unwrap_or_default(),
                    source: if json_str(r.get(4)).as_deref() == Some("TRUE") {
                        "default".to_string()
                    } else {
                        "configured".to_string()
                    },
                    pending_restart: false,
                })
            })
            .collect())
    }

    async fn get_query_stats(&self) -> Result<QueryStatsResponse> {
        let sql = "SELECT * FROM ( \
                     SELECT sql_text, executions, elapsed_time / 1000, \
                            CASE WHEN executions > 0 THEN elapsed_time / 1000 / executions ELSE 0 END, \
                            rows_processed, buffer_gets, disk_reads \
                     FROM v$sqlstats ORDER BY elapsed_time DESC) \
                   WHERE ROWNUM <= 200";
        let rows = match self.run_monitor_select(sql).await {
            Ok((_, rows)) => rows,
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("ORA-00942") || msg.contains("ORA-01031") {
                    return Ok(QueryStatsResponse {
                        available: false,
                        kind: QueryStatsKind::EngineUnsupported,
                        message: Some(
                            "Query statistics read V$SQLSTATS, which this login can't see.\n\n\
                             Ask a DBA to grant SELECT_CATALOG_ROLE (or SELECT on V_$SQLSTATS)."
                                .to_string(),
                        ),
                        entries: vec![],
                    });
                }
                return Err(e);
            }
        };
        let entries = rows
            .iter()
            .map(|r| {
                let mean = json_f64(r.get(3)).unwrap_or(0.0);
                let gets = json_i64(r.get(5)).unwrap_or(0);
                let reads = json_i64(r.get(6)).unwrap_or(0);
                QueryStatEntry {
                    query: json_str(r.first()).unwrap_or_default(),
                    queryid: None,
                    user: String::new(),
                    calls: json_i64(r.get(1)).unwrap_or(0),
                    total_exec_time_ms: json_f64(r.get(2)).unwrap_or(0.0),
                    mean_exec_time_ms: mean,
                    min_exec_time_ms: mean,
                    max_exec_time_ms: mean,
                    rows: json_i64(r.get(4)).unwrap_or(0),
                    shared_blks_hit: (gets - reads).max(0),
                    shared_blks_read: reads,
                    cache_hit_ratio: if gets > 0 {
                        ((gets - reads).max(0) as f64) * 100.0 / gets as f64
                    } else {
                        0.0
                    },
                    total_plan_time_ms: None,
                    mean_plan_time_ms: None,
                }
            })
            .collect();
        Ok(QueryStatsResponse {
            available: true,
            kind: QueryStatsKind::Available,
            message: None,
            entries,
        })
    }

    async fn cancel_query(&self, pid: &str) -> Result<()> {
        let (sid, serial) =
            parse_session_id(pid).ok_or_else(|| anyhow!("Invalid session id '{}'", pid))?;
        let sql = format!("ALTER SYSTEM KILL SESSION '{},{}' IMMEDIATE", sid, serial);
        self.with_slot(&self.monitor, move |c| exec(c, &sql).map(|_| ()))
            .await
    }

    async fn list_roles(&self) -> Result<Vec<RoleInfo>> {
        let sql = "SELECT username, account_status FROM dba_users \
                   WHERE oracle_maintained = 'N' ORDER BY username";
        let fallback = "SELECT username, 'OPEN' FROM all_users \
                        WHERE oracle_maintained = 'N' ORDER BY username";
        let (_, rows) = match self.run_select(sql).await {
            Ok(r) => r,
            Err(_) => self.run_select(fallback).await.unwrap_or_default(),
        };
        Ok(rows
            .iter()
            .filter_map(|r| {
                Some(RoleInfo {
                    name: json_str(r.first())?,
                    is_superuser: false,
                    can_login: json_str(r.get(1)).is_none_or(|s| s.eq_ignore_ascii_case("OPEN")),
                    can_create_db: false,
                    can_create_role: false,
                    is_replication: false,
                    connection_limit: -1,
                    valid_until: None,
                    member_of: vec![],
                })
            })
            .collect())
    }

    async fn create_role(&self, _req: &CreateRoleRequest) -> Result<()> {
        Err(anyhow!(
            "Creating Oracle users from Tablio is not supported yet"
        ))
    }

    async fn drop_role(&self, _name: &str) -> Result<()> {
        Err(anyhow!(
            "Dropping Oracle users from Tablio is not supported yet"
        ))
    }

    async fn alter_role(&self, _req: &AlterRoleRequest) -> Result<()> {
        Err(anyhow!(
            "Altering Oracle users from Tablio is not supported yet"
        ))
    }

    async fn test_connection(&self) -> Result<bool> {
        self.run_select("SELECT 1 FROM dual").await?;
        Ok(true)
    }

    async fn close(&self) {
        for slot in [&self.monitor, &self.session] {
            let session = slot.lock().await.take();
            if let Some(mut s) = session {
                let _ = tokio::task::spawn_blocking(move || s.conn.close()).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn quoting() {
        assert_eq!(qi("EMP"), "\"EMP\"");
        assert_eq!(qi("we\"ird"), "\"we\"\"ird\"");
        assert_eq!(qualified("HR", "Emp"), "\"HR\".\"Emp\"");
        assert_eq!(qualified("", "T"), "\"T\"");
        assert_eq!(str_lit("O'Brien"), "'O''Brien'");
    }

    #[test]
    fn splits_plain_sql_and_drops_terminators() {
        assert_eq!(
            oracle_statements("SELECT 1 FROM dual;\nSELECT 'a;b' FROM dual;"),
            vec!["SELECT 1 FROM dual", "SELECT 'a;b' FROM dual"]
        );
        assert_eq!(oracle_statements("  ;  "), Vec::<String>::new());
    }

    #[test]
    fn keeps_plsql_blocks_whole_until_slash() {
        let script = "CREATE TABLE t (x NUMBER);\n\
                      BEGIN\n  INSERT INTO t VALUES (1);\n  INSERT INTO t VALUES (2);\nEND;\n/\n\
                      SELECT * FROM t;";
        let stmts = oracle_statements(script);
        assert_eq!(stmts.len(), 3);
        assert_eq!(stmts[0], "CREATE TABLE t (x NUMBER)");
        assert!(stmts[1].starts_with("BEGIN"));
        assert!(stmts[1].contains("INSERT INTO t VALUES (1);"));
        assert!(stmts[1].trim_end().ends_with("END;"));
        assert_eq!(stmts[2], "SELECT * FROM t");
    }

    #[test]
    fn plsql_without_slash_runs_to_the_end() {
        let stmts = oracle_statements("DECLARE x NUMBER := 1; BEGIN NULL; END;");
        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].starts_with("DECLARE"));
        assert!(stmts[0].trim_end().ends_with("END;"));
    }

    #[test]
    fn create_or_replace_units_are_plsql() {
        assert!(starts_plsql(
            "CREATE OR REPLACE PROCEDURE p AS BEGIN NULL; END"
        ));
        assert!(starts_plsql(
            "create or replace editionable package body p as"
        ));
        assert!(starts_plsql("CREATE TRIGGER trg BEFORE INSERT ON t"));
        assert!(!starts_plsql("CREATE TABLE t (x NUMBER)"));
        assert!(!starts_plsql(
            "CREATE OR REPLACE VIEW v AS SELECT 1 x FROM dual"
        ));
    }

    #[test]
    fn slash_inside_string_is_not_a_separator() {
        let stmts = oracle_statements("SELECT '\n/\n' AS s FROM dual");
        assert_eq!(stmts.len(), 1);
    }

    #[test]
    fn q_quoted_strings_are_one_literal() {
        assert_eq!(
            oracle_statements("SELECT q'[it's]' AS A FROM dual; SELECT 2 AS B FROM dual;"),
            vec!["SELECT q'[it's]' AS A FROM dual", "SELECT 2 AS B FROM dual"]
        );
        for sql in [
            "SELECT q'[it's; ok]' AS A FROM dual",
            "SELECT Q'{it's; ok}' AS A FROM dual",
            "SELECT nq'!it's; ok!' AS A FROM dual",
            "SELECT q'(it's\n/\n)' AS A FROM dual",
            "SELECT q'''; '' FROM dual",
        ] {
            assert_eq!(oracle_statements(sql), vec![sql]);
        }
        // An identifier ending in q is not a prefix; `$` is not a quote.
        assert_eq!(oracle_statements("SELECT 1 seq'[a'; SELECT 2").len(), 2);
        assert_eq!(oracle_statements("SELECT a$b$ FROM t; SELECT 2").len(), 2);
        // Comments and a `/` line after a q-quoted string still work.
        let stmts =
            oracle_statements("BEGIN p(q'[it's]'); END;\n/\n-- it's\nSELECT 1 FROM dual\n/\n");
        assert_eq!(stmts.len(), 2);
        assert!(stmts[0].contains("q'[it's]'"));

        assert!(filter_unsafe_reason("a = q'[it's; ok]'").is_none());
        assert!(filter_unsafe_reason("a = q'[']' ; DROP TABLE t --'").is_some());
        assert!(filter_unsafe_reason("a = q'[open").is_some());
    }

    #[test]
    fn transaction_control_and_session_changes() {
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert!(has_transaction_control(&s(&[
            "INSERT INTO t VALUES (1)",
            "COMMIT"
        ])));
        assert!(has_transaction_control(&s(&["SET TRANSACTION READ ONLY"])));
        assert!(!has_transaction_control(&s(&["UPDATE t SET x = 1"])));
        assert!(changes_session(&s(&[
            "ALTER SESSION SET NLS_LANGUAGE = 'GERMAN'"
        ])));
        assert!(!changes_session(&s(&["ALTER TABLE t ADD (y NUMBER)"])));
    }

    #[test]
    fn parses_datetime_text() {
        let d = parse_datetime_text("2024-02-03 04:05:06.789").unwrap();
        assert_eq!(d.date, "2024-02-03");
        assert_eq!(d.time, "04:05:06");
        assert_eq!(d.fraction, "789");
        assert_eq!(d.zone, None);
        let d = parse_datetime_text("2024-02-03T04:05Z").unwrap();
        assert_eq!(d.time, "04:05:00");
        assert_eq!(d.zone.as_deref(), Some("+00:00"));
        let d = parse_datetime_text("2024-02-03 04:05:06 -0300").unwrap();
        assert_eq!(d.zone.as_deref(), Some("-03:00"));
        assert_eq!(parse_datetime_text("2024-02-03").unwrap().time, "00:00:00");
        assert!(parse_datetime_text("03/02/2024").is_none());
        assert!(parse_datetime_text("2024-02-03 4:05").is_none());
    }

    #[test]
    fn typed_literals() {
        assert_eq!(
            typed_oracle_literal(Some("NUMBER(20)"), &json!("12345678901234567890")).unwrap(),
            "12345678901234567890"
        );
        assert_eq!(
            typed_oracle_literal(Some("VARCHAR2(10)"), &json!("12")).unwrap(),
            "'12'"
        );
        assert_eq!(
            typed_oracle_literal(Some("DATE"), &json!("2024-01-02 03:04:05")).unwrap(),
            "TO_DATE('2024-01-02 03:04:05', 'YYYY-MM-DD HH24:MI:SS')"
        );
        assert_eq!(
            typed_oracle_literal(Some("TIMESTAMP(6)"), &json!("2024-01-02 03:04:05.5")).unwrap(),
            "TO_TIMESTAMP('2024-01-02 03:04:05.5', 'YYYY-MM-DD HH24:MI:SS.FF')"
        );
        assert_eq!(
            typed_oracle_literal(
                Some("TIMESTAMP(6) WITH TIME ZONE"),
                &json!("2024-01-02 03:04:05 +00:00")
            )
            .unwrap(),
            "TO_TIMESTAMP_TZ('2024-01-02 03:04:05.0 +00:00', 'YYYY-MM-DD HH24:MI:SS.FF TZH:TZM')"
        );
        assert_eq!(
            typed_oracle_literal(
                Some("TIMESTAMP(6) WITH LOCAL TIME ZONE"),
                &json!("2024-01-02 03:04:05")
            )
            .unwrap(),
            "TO_TIMESTAMP('2024-01-02 03:04:05.0', 'YYYY-MM-DD HH24:MI:SS.FF')"
        );
        assert_eq!(
            typed_oracle_literal(Some("RAW(16)"), &json!("0x00ff")).unwrap(),
            "HEXTORAW('00ff')"
        );
        assert_eq!(
            typed_oracle_literal(Some("NUMBER(1)"), &json!(true)).unwrap(),
            "1"
        );
        assert_eq!(
            typed_oracle_literal(Some("BOOLEAN"), &json!(false)).unwrap(),
            "FALSE"
        );
        assert_eq!(
            typed_oracle_literal(Some("VARCHAR2(10)"), &json!("it's")).unwrap(),
            "'it''s'"
        );
        assert_eq!(typed_oracle_literal(None, &Value::Null).unwrap(), "NULL");
    }

    #[test]
    fn long_values_are_bound() {
        let mut binds = Vec::new();
        let max = "a".repeat(MAX_LITERAL_BYTES);
        assert_eq!(
            value_sql(Some("CLOB"), &json!(max), &mut binds).unwrap(),
            format!("'{max}'")
        );
        assert!(binds.is_empty());
        // The limit is in bytes, not characters.
        let long = "é".repeat(2001);
        assert_eq!(
            value_sql(Some("CLOB"), &json!(long), &mut binds).unwrap(),
            ":1"
        );
        let hex = "00ff".repeat(1001);
        assert_eq!(
            value_sql(Some("BLOB"), &json!(format!("0x{hex}")), &mut binds).unwrap(),
            ":2"
        );
        let object = json!({ "k": max });
        assert_eq!(value_sql(None, &object, &mut binds).unwrap(), ":3");
        assert_eq!(
            binds,
            vec![
                Bind::Text(long),
                Bind::Bytes([0x00, 0xff].repeat(1001)),
                Bind::Text(object.to_string()),
            ]
        );
        assert_eq!(
            value_sql(Some("BLOB"), &json!("0x00ff"), &mut binds).unwrap(),
            "HEXTORAW('00ff')"
        );
        assert_eq!(binds.len(), 3);
    }

    #[test]
    fn import_batches() {
        let columns = vec!["ID".to_string(), "NOTE".to_string()];
        let types = HashMap::from([
            ("ID".to_string(), "NUMBER".to_string()),
            ("NOTE".to_string(), "CLOB".to_string()),
        ]);
        let mut rows: Vec<Vec<Value>> = (0..250).map(|i| vec![json!(i), json!("x")]).collect();
        let stmts = import_statements("\"T\"", &columns, &types, &rows).unwrap();
        let inserts: Vec<usize> = stmts
            .iter()
            .map(|s| s.sql.matches("INSERT INTO").count())
            .collect();
        assert_eq!(inserts, vec![100, 100, 50]);
        assert!(stmts[0]
            .sql
            .starts_with("BEGIN\nINSERT INTO \"T\" (\"ID\", \"NOTE\") VALUES (0, 'x');\n"));
        assert!(stmts[0].sql.ends_with(";\nEND;"));

        // A row with a long value runs on its own, in its place.
        rows.truncate(3);
        rows[1][1] = json!("y".repeat(5000));
        let stmts = import_statements("\"T\"", &columns, &types, &rows).unwrap();
        assert_eq!(stmts.len(), 3);
        assert_eq!(
            stmts[1].sql,
            "INSERT INTO \"T\" (\"ID\", \"NOTE\") VALUES (1, :1)"
        );
        assert_eq!(stmts[1].binds, vec![Bind::Text("y".repeat(5000))]);
        assert!(stmts[2].sql.contains("VALUES (2, 'x')"));
    }

    #[test]
    fn missing_grants_are_named() {
        let e = explain_missing_grant(
            anyhow!("ORA-00942: table or view does not exist"),
            "Server activity",
            "V_$SESSION",
        );
        assert!(e.to_string().contains("V_$SESSION"), "{e}");
        assert!(e.to_string().contains("ORA-00942"), "{e}");
        let e = explain_missing_grant(anyhow!("ORA-03113: eof"), "Server activity", "V_$SESSION");
        assert_eq!(e.to_string(), "ORA-03113: eof");
    }

    #[test]
    fn formats_catalog_types() {
        assert_eq!(
            format_column_type("VARCHAR2", Some(80), Some(20), Some("C"), None, None),
            "VARCHAR2(20 CHAR)"
        );
        assert_eq!(
            format_column_type("VARCHAR2", Some(20), Some(20), Some("B"), None, None),
            "VARCHAR2(20)"
        );
        assert_eq!(
            format_column_type("NUMBER", Some(22), None, None, Some(10), Some(2)),
            "NUMBER(10,2)"
        );
        assert_eq!(
            format_column_type("NUMBER", Some(22), None, None, Some(9), Some(0)),
            "NUMBER(9)"
        );
        assert_eq!(
            format_column_type("NUMBER", Some(22), None, None, None, Some(0)),
            "INTEGER"
        );
        assert_eq!(
            format_column_type("NUMBER", Some(22), None, None, None, None),
            "NUMBER"
        );
        assert_eq!(
            format_column_type("TIMESTAMP(6)", Some(11), None, None, None, Some(6)),
            "TIMESTAMP(6)"
        );
    }

    #[test]
    fn create_table_ddl() {
        let cols = vec![
            ColumnDefinition {
                name: "ID".into(),
                data_type: "NUMBER GENERATED BY DEFAULT AS IDENTITY".into(),
                is_nullable: false,
                is_primary_key: true,
                default_value: None,
            },
            ColumnDefinition {
                name: "name".into(),
                data_type: "VARCHAR2(100)".into(),
                is_nullable: true,
                is_primary_key: false,
                default_value: Some("'x'".into()),
            },
        ];
        assert_eq!(
            create_table_sql("HR", "people", &cols).unwrap(),
            "CREATE TABLE \"HR\".\"PEOPLE\" (\"ID\" NUMBER GENERATED BY DEFAULT AS IDENTITY \
             NOT NULL, \"NAME\" VARCHAR2(100) DEFAULT 'x' NULL, PRIMARY KEY (\"ID\"))"
        );
        assert_eq!(new_object_name(" teste "), "TESTE");
        assert_eq!(new_object_name("a_b$1#"), "A_B$1#");
        assert_eq!(new_object_name("My Table"), "My Table");
        assert_eq!(new_object_name("1abc"), "1abc");
        assert_eq!(new_object_name("ação"), "ação");
        let bad = ColumnDefinition {
            name: "x".into(),
            data_type: "NUMBER; DROP TABLE t".into(),
            is_nullable: true,
            is_primary_key: false,
            default_value: None,
        };
        assert!(create_table_sql("HR", "t", &[bad]).is_err());
    }

    #[test]
    fn connect_descriptors() {
        let cfg = ConnectionConfig {
            host: "db.example.com".into(),
            port: 1521,
            database: "FREEPDB1".into(),
            ..Default::default()
        };
        assert_eq!(
            connect_descriptor(&cfg).unwrap(),
            "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example.com)(PORT=1521))\
             (CONNECT_DATA=(SERVICE_NAME=FREEPDB1)))"
        );
        let tls = ConnectionConfig {
            ssl: true,
            port: 2484,
            ..cfg.clone()
        };
        assert!(connect_descriptor(&tls)
            .unwrap()
            .contains("(PROTOCOL=TCPS)"));
        let ezc = ConnectionConfig {
            database: "otherhost:1522/ORCL".into(),
            ..cfg.clone()
        };
        assert_eq!(connect_descriptor(&ezc).unwrap(), "otherhost:1522/ORCL");
        // Through an SSH tunnel only a service name works.
        for database in ["otherhost:1522/ORCL", "(DESCRIPTION=(ADDRESS=...))"] {
            let tunnelled = ConnectionConfig {
                ssh_enabled: true,
                ssh_host: "bastion".into(),
                database: database.into(),
                ..cfg.clone()
            };
            let err = connect_descriptor(&tunnelled).unwrap_err().to_string();
            assert!(err.contains("SSH tunnel"), "{err}");
        }
        let tunnelled = ConnectionConfig {
            ssh_enabled: true,
            ssh_host: "bastion".into(),
            ..cfg.clone()
        };
        assert!(connect_descriptor(&tunnelled).is_ok());
        let missing = ConnectionConfig {
            database: "".into(),
            ..cfg.clone()
        };
        assert!(connect_descriptor(&missing).is_err());
        let injected = ConnectionConfig {
            database: "X)(HOST=evil".into(),
            ..cfg
        };
        assert!(connect_descriptor(&injected).is_err());
    }

    #[test]
    fn ssl_is_never_silently_dropped() {
        let ssl = |database: &str| ConnectionConfig {
            host: "db.example.com".into(),
            port: 2484,
            database: database.into(),
            ssl: true,
            ..Default::default()
        };
        for (given, used) in [
            ("h:2484/ORCL", "tcps://h:2484/ORCL"),
            ("//h:2484/ORCL", "tcps://h:2484/ORCL"),
            ("tcps://h:2484/ORCL", "tcps://h:2484/ORCL"),
        ] {
            assert_eq!(connect_descriptor(&ssl(given)).unwrap(), used);
        }
        let descriptor = |protocols: &[&str]| {
            let addresses: String = protocols
                .iter()
                .map(|p| format!("(ADDRESS={p}(HOST=h)(PORT=2484))"))
                .collect();
            format!("(DESCRIPTION={addresses}(CONNECT_DATA=(SERVICE_NAME=ORCL)))")
        };
        let tcps = descriptor(&["(PROTOCOL=tcps)", "(PROTOCOL = TCPS)"]);
        assert_eq!(connect_descriptor(&ssl(&tcps)).unwrap(), tcps);
        for plain in [
            "tcp://h:1521/ORCL".to_string(),
            descriptor(&["(PROTOCOL=TCP)"]),
            descriptor(&[""]),
            descriptor(&["(PROTOCOL=TCPS)", "(PROTOCOL=TCP)"]),
        ] {
            let err = connect_descriptor(&ssl(&plain)).unwrap_err().to_string();
            assert!(err.contains("TCPS"), "{plain}: {err}");
        }

        let trusting = ConnectionConfig {
            trust_server_cert: true,
            ..ssl("ORCL")
        };
        let err = connect_descriptor(&trusting).unwrap_err().to_string();
        assert!(err.contains("Trust server certificate"), "{err}");
        let tunnelled = ConnectionConfig {
            ssh_enabled: true,
            ssh_host: "bastion".into(),
            ..ssl("ORCL")
        };
        let err = connect_descriptor(&tunnelled).unwrap_err().to_string();
        assert!(err.contains("SSH tunnel"), "{err}");
    }

    #[test]
    fn sort_expressions() {
        assert_eq!(sort_expr("NAME", "VARCHAR2(10)").unwrap(), "\"NAME\"");
        assert_eq!(
            sort_expr("NOTES", "CLOB").unwrap(),
            "DBMS_LOB.SUBSTR(\"NOTES\", 2000, 1)"
        );
        assert!(sort_expr("IMG", "BLOB").is_err());
    }

    #[test]
    fn session_ids() {
        assert_eq!(parse_session_id("12,345"), Some((12, 345)));
        assert_eq!(parse_session_id("12"), None);
        assert_eq!(parse_session_id("1,x"), None);
    }

    #[test]
    fn column_rows() {
        let row = vec![
            json!("EMP"),
            json!("EMPNO"),
            json!("NUMBER"),
            json!(22),
            json!(0),
            Value::Null,
            json!(4),
            json!(0),
            json!("N"),
            Value::Null,
            json!(1),
            json!("NO"),
            json!(1),
        ];
        let (t, c) = column_from_row(&row).unwrap();
        assert_eq!(t, "EMP");
        assert_eq!(c.name, "EMPNO");
        assert_eq!(c.data_type, "NUMBER(4)");
        assert!(!c.is_nullable);
        assert!(c.is_primary_key);
        assert!(!c.is_auto_generated);
    }
}
