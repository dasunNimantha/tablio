use tablio_lib::db::sqlite::SqliteDriver;
use tablio_lib::db::DatabaseDriver;
use tablio_lib::models::*;

mod export_common;

async fn create_driver() -> (SqliteDriver, String) {
    let id = uuid::Uuid::new_v4().simple().to_string();
    let path = format!("/tmp/tablio_test_{}.db", &id[..8]);
    let config = ConnectionConfig {
        id: "test".into(),
        name: "test".into(),
        db_type: DbType::Sqlite,
        host: String::new(),
        port: 0,
        user: String::new(),
        password: String::new(),
        database: format!("sqlite:{}?mode=rwc", path),
        color: "#000".into(),
        ssl: false,
        trust_server_cert: true,
        group: None,
        ssh_enabled: false,
        ssh_host: String::new(),
        ssh_port: 22,
        ssh_user: String::new(),
        ssh_password: String::new(),
        ssh_key_path: String::new(),
        ssh_auth_method: SshAuthMethod::default(),
        ssh_prompt_passphrase: false,
    };
    let driver = SqliteDriver::connect(&config).await.unwrap();
    (driver, path)
}

fn unique_table(prefix: &str) -> String {
    format!(
        "{}_{}",
        prefix,
        uuid::Uuid::new_v4().simple().to_string().get(..8).unwrap()
    )
}

const DB: &str = "main";
const SCHEMA: &str = "main";

// ---------------------------------------------------------------------------
// Connection
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_test_connection() {
    let (driver, path) = create_driver().await;
    assert!(driver.test_connection().await.unwrap());
    let _ = std::fs::remove_file(&path);
}

// Regression for issue #126: the bundled SQLite was 3.46.0 which is
// missing several modern built-ins, notably `if(cond, a, b)` which
// arrived in 3.48. Failure mode looked like
// `error returned from database: no such function if`. Asserting both
// the version floor and a positive `if()` call locks in the dep bump.
#[tokio::test]
async fn sqlite_bundled_engine_is_at_least_3_48() {
    let (driver, path) = create_driver().await;
    let result = driver.execute_query(DB, "SELECT sqlite_version()").await;
    let _ = std::fs::remove_file(&path);
    let result = result.expect("sqlite_version() query failed");
    // sqlite_version() returns a single column with one row.
    let row = result
        .rows
        .first()
        .expect("sqlite_version() returned no rows");
    let version_str = row
        .first()
        .and_then(|v| v.as_str())
        .expect("sqlite_version() did not return a string");
    let mut parts = version_str.split('.');
    let major: u32 = parts
        .next()
        .and_then(|s| s.parse().ok())
        .expect("could not parse major");
    let minor: u32 = parts
        .next()
        .and_then(|s| s.parse().ok())
        .expect("could not parse minor");
    assert!(
        (major, minor) >= (3, 48),
        "bundled SQLite must be >= 3.48 (got {version_str}); see issue #126"
    );
}

#[tokio::test]
async fn sqlite_if_function_works() {
    let (driver, path) = create_driver().await;
    // `if()` is the function the user's view in issue #126 depends on.
    // Returns the second arg when the first is truthy, third otherwise.
    let result = driver
        .execute_query(DB, "SELECT if(1, 'yes', 'no') AS r")
        .await;
    let _ = std::fs::remove_file(&path);
    let result = result.expect("`if()` query failed — bundled SQLite likely < 3.48");
    let row = result.rows.first().expect("if() returned no rows");
    let value = row.first().and_then(|v| v.as_str()).unwrap_or("");
    assert_eq!(value, "yes", "if(1, 'yes', 'no') should return 'yes'");
}

// Regression for issue #468: the "end of" date modifiers arrived in
// SQLite 3.54. On older bundled engines an unknown modifier makes
// date() return NULL instead of failing.
#[tokio::test]
async fn sqlite_end_of_date_modifier_works() {
    let (driver, path) = create_driver().await;
    let result = driver
        .execute_query(DB, "SELECT date('2026-03-15', 'end of year') AS eoy")
        .await;
    let _ = std::fs::remove_file(&path);
    let result = result.expect("'end of year' query failed");
    let row = result
        .rows
        .first()
        .expect("'end of year' query returned no rows");
    let end_of_year = row.first().and_then(|v| v.as_str());
    assert_eq!(
        end_of_year,
        Some("2026-12-31"),
        "date(..., 'end of year') needs bundled SQLite >= 3.54"
    );
}

// Regression for the bug surfaced during #126 testing: multi-statement
// input like `CREATE VIEW v ...; SELECT * FROM v;` was creating the
// view (executed via the single-statement `.execute()` path which
// silently runs every statement in the batch) but discarding the
// trailing SELECT's rows because the input was routed to the exec
// path based on the FIRST keyword ("CREATE"). The fix is to split
// the input into statements and decide row-vs-affected behaviour
// from the LAST statement.
#[tokio::test]
async fn sqlite_multi_statement_create_view_then_select_returns_rows() {
    let (driver, path) = create_driver().await;
    let script = "CREATE TABLE t (x INTEGER); \
                  INSERT INTO t VALUES (1), (2), (3); \
                  CREATE VIEW v AS SELECT x, if(x % 2 = 0, 'even', 'odd') AS parity FROM t; \
                  SELECT * FROM v ORDER BY x;";
    let result = driver.execute_query(DB, script).await;
    let _ = std::fs::remove_file(&path);
    let result = result.expect("multi-statement script failed to execute");

    // The user's complaint: they got "no rows" even though the view
    // worked. After the fix we should see all 3 rows from the trailing
    // SELECT, with the parity column computed by `if()`.
    assert!(
        result.is_select,
        "is_select should be true because the LAST statement is a SELECT"
    );
    assert_eq!(
        result.rows.len(),
        3,
        "expected 3 rows from `SELECT * FROM v`"
    );
    let parities: Vec<&str> = result
        .rows
        .iter()
        .filter_map(|r| r.get(1).and_then(|v| v.as_str()))
        .collect();
    assert_eq!(parities, vec!["odd", "even", "odd"]);
}

#[tokio::test]
async fn sqlite_multi_statement_all_ddl_returns_rows_affected_zero() {
    // The other direction of the fix: a script that's only DDL
    // (no trailing SELECT) should still execute every statement
    // and report success, not erroneously try to fetch rows.
    let (driver, path) = create_driver().await;
    let script = "CREATE TABLE a (x INT); CREATE TABLE b (y INT); CREATE INDEX i ON a(x);";
    let result = driver.execute_query(DB, script).await;

    // Verify all three statements ran by inspecting sqlite_master.
    let post = driver
        .execute_query(
            DB,
            "SELECT name FROM sqlite_master WHERE type IN ('table','index') ORDER BY name",
        )
        .await;
    let _ = std::fs::remove_file(&path);

    let result = result.expect("DDL script failed");
    assert!(!result.is_select);
    assert!(result.rows.is_empty());

    let post = post.expect("post-check failed");
    let names: Vec<&str> = post
        .rows
        .iter()
        .filter_map(|r| r.first().and_then(|v| v.as_str()))
        .collect();
    assert_eq!(names, vec!["a", "b", "i"]);
}

// ---------------------------------------------------------------------------
// Catalog
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_list_databases() {
    let (driver, path) = create_driver().await;
    let dbs = driver.list_databases().await.unwrap();
    assert_eq!(dbs.len(), 1);
    assert_eq!(dbs[0].name, "main");
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_list_schemas() {
    let (driver, path) = create_driver().await;
    let schemas = driver.list_schemas(DB).await.unwrap();
    assert_eq!(schemas.len(), 1);
    assert_eq!(schemas[0].name, "main");
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_list_tables() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("lt");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY)", tbl),
        )
        .await
        .unwrap();

    let tables = driver.list_tables(DB, SCHEMA).await.unwrap();
    assert!(tables
        .iter()
        .any(|t| t.name == tbl && t.table_type == "BASE TABLE"));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Columns
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_list_columns() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("cols");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (\
                    c_int INTEGER,\
                    c_text TEXT,\
                    c_real REAL,\
                    c_blob BLOB,\
                    c_numeric NUMERIC\
                )",
                tbl
            ),
        )
        .await
        .unwrap();

    let cols = driver.list_columns(DB, SCHEMA, &tbl).await.unwrap();
    assert_eq!(cols.len(), 5);

    let by_name: std::collections::HashMap<_, _> =
        cols.iter().map(|c| (c.name.as_str(), c)).collect();

    assert_eq!(by_name["c_int"].data_type.to_uppercase(), "INTEGER");
    assert_eq!(by_name["c_text"].data_type.to_uppercase(), "TEXT");
    assert_eq!(by_name["c_real"].data_type.to_uppercase(), "REAL");
    assert_eq!(by_name["c_blob"].data_type.to_uppercase(), "BLOB");
    assert_eq!(by_name["c_numeric"].data_type.to_uppercase(), "NUMERIC");

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Indexes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_list_indexes() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("idx");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
                tbl
            ),
        )
        .await
        .unwrap();
    let index_name = format!("ix_{}", &tbl[tbl.len().saturating_sub(8)..]);
    driver
        .execute_query(
            DB,
            &format!("CREATE INDEX \"{}\" ON \"{}\" (name)", index_name, tbl),
        )
        .await
        .unwrap();

    let indexes = driver.list_indexes(DB, SCHEMA, &tbl).await.unwrap();
    let named: Vec<_> = indexes.iter().filter(|i| i.name == index_name).collect();
    assert_eq!(named.len(), 1);
    assert_eq!(named[0].columns, vec!["name"]);
    assert!(!named[0].is_unique);

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Foreign keys
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_list_foreign_keys() {
    let (driver, path) = create_driver().await;
    driver
        .execute_query(DB, "PRAGMA foreign_keys = ON")
        .await
        .unwrap();

    let parent = unique_table("par");
    let child = unique_table("chd");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY)", parent),
        )
        .await
        .unwrap();
    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, pid INTEGER NOT NULL REFERENCES \"{}\"(id))",
                child, parent
            ),
        )
        .await
        .unwrap();

    let fks = driver.list_foreign_keys(DB, SCHEMA, &child).await.unwrap();
    assert_eq!(fks.len(), 1);
    assert_eq!(fks[0].column, "pid");
    assert_eq!(fks[0].referenced_table, parent);
    assert_eq!(fks[0].referenced_column, "id");

    driver
        .drop_object(DB, SCHEMA, &child, "TABLE")
        .await
        .unwrap();
    driver
        .drop_object(DB, SCHEMA, &parent, "TABLE")
        .await
        .unwrap();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Functions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_list_functions() {
    let (driver, path) = create_driver().await;
    let funcs = driver.list_functions(DB, SCHEMA).await.unwrap();
    assert!(funcs.is_empty());
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Triggers
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_list_triggers() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("trg");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY)", tbl),
        )
        .await
        .unwrap();

    let trg_name = format!("tr_{}", &tbl[tbl.len().saturating_sub(8)..]);
    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TRIGGER \"{}\" AFTER INSERT ON \"{}\" FOR EACH ROW BEGIN SELECT 1; END",
                trg_name, tbl
            ),
        )
        .await
        .unwrap();

    let triggers = driver.list_triggers(DB, SCHEMA, &tbl).await.unwrap();
    assert_eq!(triggers.len(), 1);
    assert_eq!(triggers[0].name, trg_name);
    assert_eq!(triggers[0].table_name, tbl);
    assert_eq!(triggers[0].event, "INSERT");
    assert_eq!(triggers[0].timing, "AFTER");

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Table statistics
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_get_table_stats() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("stats");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY)", tbl),
        )
        .await
        .unwrap();
    driver
        .execute_query(DB, &format!("INSERT INTO \"{}\" VALUES (1),(2),(3)", tbl))
        .await
        .unwrap();

    let stats = driver.get_table_stats(DB, SCHEMA, &tbl).await.unwrap();
    assert_eq!(stats.table_name, tbl);
    assert_eq!(stats.row_count, 3);
    assert_eq!(stats.live_tuples, Some(3));
    assert!(!stats.total_size.is_empty());

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

// SQLite has no notion of partitioning so the partitioned-parent test
// surface from postgres_integration.rs doesn't apply. We do still pin
// that unknown tables fail loudly instead of returning zero counts.
#[tokio::test]
async fn sqlite_get_table_stats_unknown_table_errors() {
    let (driver, path) = create_driver().await;
    let bogus = unique_table("sqlite_no_such_table");
    let result = driver.get_table_stats(DB, SCHEMA, &bogus).await;
    assert!(
        result.is_err(),
        "unknown tables must error, not return zero counts"
    );
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Fetch rows
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_fetch_rows_empty_table() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("empty");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, val TEXT)",
                tbl
            ),
        )
        .await
        .unwrap();

    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 50, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(data.total_rows, 0);
    assert!(data.rows.is_empty());
    assert_eq!(data.columns.len(), 2);

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_fetch_rows_with_data() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("data");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
                tbl
            ),
        )
        .await
        .unwrap();

    let changes = DataChanges {
        connection_id: "test".into(),
        database: DB.into(),
        schema: SCHEMA.into(),
        table: tbl.clone(),
        updates: vec![],
        inserts: vec![NewRow {
            values: vec![("name".into(), serde_json::json!("Alice"))],
        }],
        deletes: vec![],
    };
    driver.apply_changes(&changes).await.unwrap();

    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 50, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(data.total_rows, 1);
    assert_eq!(data.rows[0][1], serde_json::json!("Alice"));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_fetch_rows_pagination() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("page");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY)", tbl),
        )
        .await
        .unwrap();

    let values: Vec<String> = (1..=10).map(|i| format!("({})", i)).collect();
    driver
        .execute_query(
            DB,
            &format!("INSERT INTO \"{}\" VALUES {}", tbl, values.join(", ")),
        )
        .await
        .unwrap();

    let page1 = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 5, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(page1.rows.len(), 5);
    assert_eq!(page1.total_rows, 10);

    let page2 = driver
        .fetch_rows(DB, SCHEMA, &tbl, 5, 5, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(page2.rows.len(), 5);

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_fetch_rows_sort_asc_desc() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("sort");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, name TEXT)",
                tbl
            ),
        )
        .await
        .unwrap();
    driver
        .execute_query(
            DB,
            &format!("INSERT INTO \"{}\" VALUES (1,'c'),(2,'a'),(3,'b')", tbl),
        )
        .await
        .unwrap();

    let asc = driver
        .fetch_rows(
            DB,
            SCHEMA,
            &tbl,
            0,
            10,
            vec![SortSpec {
                column: "name".into(),
                direction: SortDirection::Asc,
            }],
            None,
        )
        .await
        .unwrap();
    assert_eq!(asc.rows[0][1], serde_json::json!("a"));
    assert_eq!(asc.rows[2][1], serde_json::json!("c"));

    let desc = driver
        .fetch_rows(
            DB,
            SCHEMA,
            &tbl,
            0,
            10,
            vec![SortSpec {
                column: "name".into(),
                direction: SortDirection::Desc,
            }],
            None,
        )
        .await
        .unwrap();
    assert_eq!(desc.rows[0][1], serde_json::json!("c"));
    assert_eq!(desc.rows[2][1], serde_json::json!("a"));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

// Multi-column sort end-to-end (issue #57). Before the fix the
// driver could only accept a single SortSpec; ag-grid would
// display "1", "2" priority badges in the header but the backend
// ORDER BY only honoured the primary column.
#[tokio::test]
async fn sqlite_fetch_rows_multi_column_sort() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("multi_sort");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, dept TEXT, salary INTEGER)",
                tbl
            ),
        )
        .await
        .unwrap();
    // Deliberately interleave dept/salary so single-column sort
    // can't accidentally produce the multi-sort order. Expected
    // ORDER BY dept ASC, salary DESC:
    //   eng/200, eng/150, eng/100, sales/90, sales/70
    driver
        .execute_query(
            DB,
            &format!(
                "INSERT INTO \"{}\" VALUES \
                 (1,'eng',100),(2,'sales',90),(3,'eng',200), \
                 (4,'sales',70),(5,'eng',150)",
                tbl
            ),
        )
        .await
        .unwrap();

    let rows = driver
        .fetch_rows(
            DB,
            SCHEMA,
            &tbl,
            0,
            10,
            vec![
                SortSpec {
                    column: "dept".into(),
                    direction: SortDirection::Asc,
                },
                SortSpec {
                    column: "salary".into(),
                    direction: SortDirection::Desc,
                },
            ],
            None,
        )
        .await
        .unwrap();

    assert_eq!(rows.rows.len(), 5);
    let depts: Vec<_> = rows.rows.iter().map(|r| r[1].clone()).collect();
    let salaries: Vec<_> = rows.rows.iter().map(|r| r[2].clone()).collect();
    assert_eq!(
        depts,
        vec![
            serde_json::json!("eng"),
            serde_json::json!("eng"),
            serde_json::json!("eng"),
            serde_json::json!("sales"),
            serde_json::json!("sales"),
        ],
    );
    assert_eq!(
        salaries,
        vec![
            serde_json::json!(200),
            serde_json::json!(150),
            serde_json::json!(100),
            serde_json::json!(90),
            serde_json::json!(70),
        ],
    );

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_fetch_rows_filter() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("filt");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, val INTEGER)",
                tbl
            ),
        )
        .await
        .unwrap();
    driver
        .execute_query(
            DB,
            &format!("INSERT INTO \"{}\" VALUES (1,10),(2,20),(3,30)", tbl),
        )
        .await
        .unwrap();

    let data = driver
        .fetch_rows(
            DB,
            SCHEMA,
            &tbl,
            0,
            50,
            Vec::new(),
            Some("\"val\" > 15".into()),
        )
        .await
        .unwrap();
    assert_eq!(data.total_rows, 2);

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_fetch_rows_unsafe_filter_rejected() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("unsafe");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY)", tbl),
        )
        .await
        .unwrap();

    let result = driver
        .fetch_rows(
            DB,
            SCHEMA,
            &tbl,
            0,
            50,
            Vec::new(),
            Some("1=1; DROP TABLE x".into()),
        )
        .await;
    assert!(result.is_err());

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_fetch_rows_null_values() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("nulls");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, payload BLOB)",
                tbl
            ),
        )
        .await
        .unwrap();
    driver
        .execute_query(
            DB,
            &format!("INSERT INTO \"{}\" (id, payload) VALUES (1, NULL)", tbl),
        )
        .await
        .unwrap();

    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 10, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(data.total_rows, 1);
    let v = &data.rows[0][1];
    assert!(v.is_null(), "NULL BLOB should decode as null, got: {:?}", v);

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_fetch_rows_various_data_types() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("types");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (\
                    id INTEGER PRIMARY KEY,\
                    t TEXT,\
                    r REAL,\
                    b BLOB\
                )",
                tbl
            ),
        )
        .await
        .unwrap();
    driver
        .execute_query(
            DB,
            &format!(
                "INSERT INTO \"{}\" (t, r, b) VALUES ('hi', 3.5, X'DEADBEEF')",
                tbl
            ),
        )
        .await
        .unwrap();

    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 10, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(data.total_rows, 1);
    let row = &data.rows[0];
    assert_eq!(row[1], serde_json::json!("hi"));
    assert!(row[2].as_f64().unwrap() - 3.5 < 1e-9);
    let b = &row[3];
    assert!(
        b.is_string(),
        "BLOB with data should decode as hex string, got: {:?}",
        b
    );
    assert!(
        b.as_str().unwrap().contains("deadbeef"),
        "BLOB hex should contain deadbeef, got: {:?}",
        b
    );

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Execute query
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_execute_query_select() {
    let (driver, path) = create_driver().await;
    let result = driver
        .execute_query(DB, "SELECT 1 AS num, 'hello' AS greeting")
        .await
        .unwrap();
    assert!(result.is_select);
    assert_eq!(result.columns.len(), 2);
    assert_eq!(result.rows.len(), 1);
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_execute_query_dml() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("dml");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY)", tbl),
        )
        .await
        .unwrap();

    let result = driver
        .execute_query(DB, &format!("INSERT INTO \"{}\" VALUES (1),(2),(3)", tbl))
        .await
        .unwrap();
    assert!(!result.is_select);
    assert_eq!(result.rows_affected, 3);

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_execute_query_invalid_sql() {
    let (driver, path) = create_driver().await;
    let err = driver.execute_query(DB, "SELECT FROM WHERE").await;
    assert!(err.is_err());
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Explain
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_explain_query() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("expl");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY)", tbl),
        )
        .await
        .unwrap();

    let ex = driver
        .explain_query(DB, &format!("SELECT * FROM \"{}\"", tbl))
        .await
        .unwrap();
    assert!(!ex.raw_text.is_empty());
    assert!(!ex.plan.node_type.is_empty());

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// DDL
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_get_ddl() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("ddl");

    let ddl_expected_fragment = format!("CREATE TABLE \"{}\"", tbl);
    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, x TEXT)", tbl),
        )
        .await
        .unwrap();

    let ddl = driver.get_ddl(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    assert!(
        ddl.to_uppercase()
            .contains(&ddl_expected_fragment.to_uppercase())
            || ddl.to_uppercase().contains("CREATE TABLE")
    );
    assert!(ddl.contains("id"));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Apply changes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_apply_changes_insert() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("ains");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, v TEXT)", tbl),
        )
        .await
        .unwrap();

    let changes = DataChanges {
        connection_id: "test".into(),
        database: DB.into(),
        schema: SCHEMA.into(),
        table: tbl.clone(),
        updates: vec![],
        inserts: vec![NewRow {
            values: vec![("v".into(), serde_json::json!("row"))],
        }],
        deletes: vec![],
    };
    driver.apply_changes(&changes).await.unwrap();

    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 10, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(data.total_rows, 1);
    assert_eq!(data.rows[0][1], serde_json::json!("row"));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_apply_changes_update() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("aupd");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, val TEXT)",
                tbl
            ),
        )
        .await
        .unwrap();
    driver
        .execute_query(DB, &format!("INSERT INTO \"{}\" VALUES (1, 'old')", tbl))
        .await
        .unwrap();

    let changes = DataChanges {
        connection_id: "test".into(),
        database: DB.into(),
        schema: SCHEMA.into(),
        table: tbl.clone(),
        updates: vec![CellChange {
            row_index: 0,
            column_name: "val".into(),
            old_value: serde_json::json!("old"),
            new_value: serde_json::json!("new"),
            primary_key_values: vec![("id".into(), serde_json::json!(1))],
        }],
        inserts: vec![],
        deletes: vec![],
    };
    driver.apply_changes(&changes).await.unwrap();

    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 50, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(data.rows[0][1], serde_json::json!("new"));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_apply_changes_delete() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("adel");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, val TEXT)",
                tbl
            ),
        )
        .await
        .unwrap();
    driver
        .execute_query(
            DB,
            &format!("INSERT INTO \"{}\" VALUES (1,'a'),(2,'b')", tbl),
        )
        .await
        .unwrap();

    let changes = DataChanges {
        connection_id: "test".into(),
        database: DB.into(),
        schema: SCHEMA.into(),
        table: tbl.clone(),
        updates: vec![],
        inserts: vec![],
        deletes: vec![DeleteRow {
            primary_key_values: vec![("id".into(), serde_json::json!(1))],
        }],
    };
    driver.apply_changes(&changes).await.unwrap();

    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 50, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(data.total_rows, 1);
    assert_eq!(data.rows[0][0], serde_json::json!(2));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_apply_changes_batch() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("abch");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, val TEXT)",
                tbl
            ),
        )
        .await
        .unwrap();
    driver
        .execute_query(
            DB,
            &format!("INSERT INTO \"{}\" VALUES (1,'a'),(2,'b')", tbl),
        )
        .await
        .unwrap();

    let changes = DataChanges {
        connection_id: "test".into(),
        database: DB.into(),
        schema: SCHEMA.into(),
        table: tbl.clone(),
        updates: vec![CellChange {
            row_index: 0,
            column_name: "val".into(),
            old_value: serde_json::json!("a"),
            new_value: serde_json::json!("z"),
            primary_key_values: vec![("id".into(), serde_json::json!(1))],
        }],
        inserts: vec![NewRow {
            values: vec![
                ("id".into(), serde_json::json!(3)),
                ("val".into(), serde_json::json!("c")),
            ],
        }],
        deletes: vec![DeleteRow {
            primary_key_values: vec![("id".into(), serde_json::json!(2))],
        }],
    };
    driver.apply_changes(&changes).await.unwrap();

    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 50, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(data.total_rows, 2);
    let ids: std::collections::HashSet<_> = data.rows.iter().map(|r| r[0].clone()).collect();
    assert!(ids.contains(&serde_json::json!(1)));
    assert!(ids.contains(&serde_json::json!(3)));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Create table
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_create_table_basic() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("ctb");

    let cols = vec![
        ColumnDefinition {
            name: "id".into(),
            data_type: "INTEGER".into(),
            is_nullable: false,
            is_primary_key: true,
            default_value: None,
        },
        ColumnDefinition {
            name: "title".into(),
            data_type: "TEXT".into(),
            is_nullable: true,
            is_primary_key: false,
            default_value: None,
        },
    ];
    driver.create_table(DB, SCHEMA, &tbl, &cols).await.unwrap();

    let listed = driver.list_tables(DB, SCHEMA).await.unwrap();
    assert!(listed.iter().any(|t| t.name == tbl));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_create_table_no_columns_error() {
    let (driver, path) = create_driver().await;
    let result = driver.create_table(DB, SCHEMA, "should_fail", &[]).await;
    assert!(result.is_err());
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_create_table_unsafe_type_error() {
    let (driver, path) = create_driver().await;
    let cols = vec![ColumnDefinition {
        name: "x".into(),
        data_type: "INTEGER); DROP TABLE evil; --".into(),
        is_nullable: true,
        is_primary_key: false,
        default_value: None,
    }];
    let result = driver.create_table(DB, SCHEMA, "should_fail", &cols).await;
    assert!(result.is_err());
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Alter table
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_alter_table_add_column() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("altadd");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY)", tbl),
        )
        .await
        .unwrap();

    let ops = vec![AlterTableOperation::AddColumn {
        column: ColumnDefinition {
            name: "extra".into(),
            data_type: "TEXT".into(),
            is_nullable: true,
            is_primary_key: false,
            default_value: None,
        },
    }];
    driver.alter_table(DB, SCHEMA, &tbl, &ops).await.unwrap();

    let cols = driver.list_columns(DB, SCHEMA, &tbl).await.unwrap();
    assert!(cols.iter().any(|c| c.name == "extra"));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_alter_table_rename_column() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("altrn");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, old_name TEXT)",
                tbl
            ),
        )
        .await
        .unwrap();

    let ops = vec![AlterTableOperation::RenameColumn {
        old_name: "old_name".into(),
        new_name: "new_name".into(),
    }];
    driver.alter_table(DB, SCHEMA, &tbl, &ops).await.unwrap();

    let cols = driver.list_columns(DB, SCHEMA, &tbl).await.unwrap();
    assert!(cols.iter().any(|c| c.name == "new_name"));
    assert!(!cols.iter().any(|c| c.name == "old_name"));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_alter_table_drop_column() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("altdrp");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, extra TEXT, keep TEXT)",
                tbl
            ),
        )
        .await
        .unwrap();

    driver
        .alter_table(
            DB,
            SCHEMA,
            &tbl,
            &[AlterTableOperation::DropColumn {
                column_name: "extra".into(),
            }],
        )
        .await
        .unwrap();

    let cols = driver.list_columns(DB, SCHEMA, &tbl).await.unwrap();
    assert_eq!(cols.len(), 2);
    assert!(!cols.iter().any(|c| c.name == "extra"));
    assert!(cols.iter().any(|c| c.name == "keep"));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_alter_table_rename_table() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("altrn_tbl");
    let new_name = unique_table("altrn_new");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY)", tbl),
        )
        .await
        .unwrap();

    driver
        .alter_table(
            DB,
            SCHEMA,
            &tbl,
            &[AlterTableOperation::RenameTable {
                new_name: new_name.clone(),
            }],
        )
        .await
        .unwrap();

    let tables = driver.list_tables(DB, SCHEMA).await.unwrap();
    assert!(!tables.iter().any(|t| t.name == tbl));
    assert!(tables.iter().any(|t| t.name == new_name));

    driver
        .drop_object(DB, SCHEMA, &new_name, "TABLE")
        .await
        .unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_alter_table_change_type_unsupported() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("altchg");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, n INTEGER)",
                tbl
            ),
        )
        .await
        .unwrap();

    let result = driver
        .alter_table(
            DB,
            SCHEMA,
            &tbl,
            &[AlterTableOperation::ChangeColumnType {
                column_name: "n".into(),
                new_type: "TEXT".into(),
            }],
        )
        .await;
    assert!(result.is_err(), "SQLite should reject ChangeColumnType");

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_alter_table_set_nullable_unsupported() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("altnul");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, note TEXT NOT NULL)",
                tbl
            ),
        )
        .await
        .unwrap();

    let result = driver
        .alter_table(
            DB,
            SCHEMA,
            &tbl,
            &[AlterTableOperation::SetNullable {
                column_name: "note".into(),
                nullable: true,
            }],
        )
        .await;
    assert!(result.is_err(), "SQLite should reject SetNullable");

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_alter_table_set_default_unsupported() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("altdef");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, val TEXT)",
                tbl
            ),
        )
        .await
        .unwrap();

    let result = driver
        .alter_table(
            DB,
            SCHEMA,
            &tbl,
            &[AlterTableOperation::SetDefault {
                column_name: "val".into(),
                default_value: Some("hello".into()),
            }],
        )
        .await;
    assert!(result.is_err(), "SQLite should reject SetDefault");

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Truncate and drop
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_truncate_table() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("trunc");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY)", tbl),
        )
        .await
        .unwrap();
    driver
        .execute_query(DB, &format!("INSERT INTO \"{}\" VALUES (1),(2),(3)", tbl))
        .await
        .unwrap();

    driver.truncate_table(DB, SCHEMA, &tbl).await.unwrap();
    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 50, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(data.total_rows, 0);

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_drop_object() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("drop");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY)", tbl),
        )
        .await
        .unwrap();

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let tables = driver.list_tables(DB, SCHEMA).await.unwrap();
    assert!(!tables.iter().any(|t| t.name == tbl));
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_drop_object_view() {
    let (driver, path) = create_driver().await;
    let base = unique_table("vbase");
    let vname = unique_table("vw");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY)", base),
        )
        .await
        .unwrap();
    driver
        .execute_query(
            DB,
            &format!("CREATE VIEW \"{}\" AS SELECT id FROM \"{}\"", vname, base),
        )
        .await
        .unwrap();

    driver
        .drop_object(DB, SCHEMA, &vname, "VIEW")
        .await
        .unwrap();

    let tables = driver.list_tables(DB, SCHEMA).await.unwrap();
    assert!(!tables.iter().any(|t| t.name == vname));

    driver
        .drop_object(DB, SCHEMA, &base, "TABLE")
        .await
        .unwrap();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Import data
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_import_data() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("imp");

    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY, label TEXT NOT NULL)",
                tbl
            ),
        )
        .await
        .unwrap();

    let columns = vec!["id".into(), "label".into()];
    let rows = vec![
        vec![serde_json::json!(1), serde_json::json!("one")],
        vec![serde_json::json!(2), serde_json::json!("two")],
    ];
    let n = driver
        .import_data(DB, SCHEMA, &tbl, &columns, &rows)
        .await
        .unwrap();
    assert_eq!(n, 2);

    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 10, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(data.total_rows, 2);

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_import_data_large_batch() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("implg");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{}\" (id INTEGER PRIMARY KEY)", tbl),
        )
        .await
        .unwrap();

    let columns = vec!["id".into()];
    let rows: Vec<Vec<serde_json::Value>> = (1..=55).map(|i| vec![serde_json::json!(i)]).collect();
    let n = driver
        .import_data(DB, SCHEMA, &tbl, &columns, &rows)
        .await
        .unwrap();
    assert_eq!(n, 55);

    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 200, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(data.total_rows, 55);

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Server introspection (SQLite stubs)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_get_server_activity() {
    let (driver, path) = create_driver().await;
    let act = driver.get_server_activity().await.unwrap();
    assert!(act.is_empty());
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_get_database_stats() {
    let (driver, path) = create_driver().await;
    let s = driver.get_database_stats().await.unwrap();
    assert_eq!(s.total_connections, 1);
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_get_locks() {
    let (driver, path) = create_driver().await;
    let locks = driver.get_locks().await.unwrap();
    assert!(locks.is_empty());
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_get_server_config() {
    let (driver, path) = create_driver().await;
    let cfg = driver.get_server_config().await.unwrap();
    assert!(cfg.is_empty());
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_get_query_stats() {
    let (driver, path) = create_driver().await;
    let qs = driver.get_query_stats().await.unwrap();
    assert!(!qs.available);
    assert!(qs.message.is_some());
    assert!(qs.entries.is_empty());
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Roles
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_list_roles() {
    let (driver, path) = create_driver().await;
    let roles = driver.list_roles().await.unwrap();
    assert!(roles.is_empty());
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_create_role_unsupported() {
    let (driver, path) = create_driver().await;
    let req = CreateRoleRequest {
        connection_id: "test".into(),
        name: "n".into(),
        password: None,
        is_superuser: false,
        can_login: true,
        can_create_db: false,
        can_create_role: false,
        connection_limit: -1,
        valid_until: None,
    };
    assert!(driver.create_role(&req).await.is_err());
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_drop_role_unsupported() {
    let (driver, path) = create_driver().await;
    assert!(driver.drop_role("any").await.is_err());
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_alter_role_unsupported() {
    let (driver, path) = create_driver().await;
    let req = AlterRoleRequest {
        connection_id: "test".into(),
        name: "n".into(),
        password: None,
        is_superuser: None,
        can_login: None,
        can_create_db: None,
        can_create_role: None,
        connection_limit: None,
        valid_until: None,
    };
    assert!(driver.alter_role(&req).await.is_err());
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Cancel query
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_cancel_query() {
    let (driver, path) = create_driver().await;
    driver.cancel_query("0").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Issue #126 follow-up: views with computed expressions returned NULL
// for every cell.
//
// Reproducer from the user comment on the original issue:
//
//   create table income as select current_date as date, 100 as amount;
//   create view f as select
//     strftime('%Y',date)-if(cast(strftime('%m',date) as int)<4, 1, 0) year,
//     round(total(amount),2) as net_income from income group by year;
//   select * from f;
//
// Expected: year = some integer (e.g. 2026), net_income = 100.0
// Actual on v0.4.8: year = NULL, net_income = NULL.
//
// Root cause: `sqlite_row_to_json_values` in src/db/sqlite.rs matches
// on `col.type_info().name()`. For a view's computed column there's no
// declared type, so the driver returns whatever sqlite reports
// per-cell at runtime — which is *not* one of "INTEGER" / "REAL" /
// "TEXT" / "BLOB" / "BOOLEAN", so the function falls through to the
// String branch. An integer cell can't be decoded as String, sqlx
// returns Err, `.ok()` swallows it, and the cell renders as NULL.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_view_with_computed_columns_does_not_return_null() {
    let (driver, path) = create_driver().await;

    driver
        .execute_query(
            DB,
            "create table income as select current_date as date, 100 as amount;",
        )
        .await
        .expect("create table failed");

    driver
        .execute_query(
            DB,
            "create view f as select \
               strftime('%Y',date)-if(cast(strftime('%m',date) as int)<4, 1, 0) year, \
               round(total(amount),2) as net_income from income group by year;",
        )
        .await
        .expect("create view failed");

    let result = driver
        .execute_query(DB, "select * from f;")
        .await
        .expect("select from view failed");

    assert_eq!(result.rows.len(), 1, "expected exactly one row");
    let row = &result.rows[0];
    assert_eq!(row.len(), 2, "expected exactly two columns");

    // Both columns should have real values, not null. The exact
    // year depends on the current date and the fiscal-year-style
    // `if(month < 4, 1, 0)` adjustment, so we don't pin the exact
    // value; we only assert the cells came back non-null.
    assert!(
        !row[0].is_null(),
        "year column came back NULL — issue #126 reproduction. Driver: {:?}",
        row[0]
    );
    assert!(
        !row[1].is_null(),
        "net_income column came back NULL — issue #126 reproduction. Driver: {:?}",
        row[1]
    );

    // net_income is round(total(100), 2) on one row, which must be
    // 100.0 (or the integer 100). Accept either shape; both are
    // legitimate JSON encodings.
    let net_income = row[1]
        .as_f64()
        .or_else(|| row[1].as_i64().map(|n| n as f64))
        .unwrap_or_else(|| panic!("net_income not numeric: {:?}", row[1]));
    assert!(
        (net_income - 100.0).abs() < 0.001,
        "net_income = {}, expected 100.0",
        net_income
    );

    let _ = std::fs::remove_file(&path);
}

// Smaller, more targeted version of the same bug for stable regression
// coverage: any SELECT-only query whose columns are pure expressions
// (no underlying table) used to surface as NULL because the column
// type names from sqlx-sqlite don't match the static type strings.
#[tokio::test]
async fn sqlite_select_of_pure_expressions_returns_real_values() {
    let (driver, path) = create_driver().await;

    let result = driver
        .execute_query(
            DB,
            "select 1+1 as sum_val, 1.5*2 as prod_val, 'hi' as label_val;",
        )
        .await
        .expect("select of pure expressions failed");

    assert_eq!(result.rows.len(), 1);
    let row = &result.rows[0];
    assert_eq!(row.len(), 3);

    // Three pure expressions — integer, real, text. Before the
    // type-fallback fix every one of these came back as NULL.
    assert!(!row[0].is_null(), "1+1 came back NULL: {:?}", row[0]);
    assert!(!row[1].is_null(), "1.5*2 came back NULL: {:?}", row[1]);
    assert!(!row[2].is_null(), "'hi' came back NULL: {:?}", row[2]);

    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// alter_table: editor-driven multi-op sequences (issue #59 follow-up)
// ---------------------------------------------------------------------------
// SQLite supports only AddColumn, DropColumn (3.35+), RenameColumn, and
// RenameTable. The unsupported ops (ChangeColumnType / SetNullable /
// SetDefault) are already covered above as individual error cases. These
// multi-op tests focus on the supported ops being composable in one call.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_alter_table_rename_table_then_alter_columns() {
    let (driver, path) = create_driver().await;
    let old = unique_table("sl_rn_then");
    let new_name = unique_table("sl_rn_then_new");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{old}\" (id INTEGER PRIMARY KEY, status TEXT)"),
        )
        .await
        .unwrap();

    driver
        .alter_table(
            DB,
            SCHEMA,
            &old,
            &[
                AlterTableOperation::RenameTable {
                    new_name: new_name.clone(),
                },
                AlterTableOperation::AddColumn {
                    column: ColumnDefinition {
                        name: "created_at".into(),
                        data_type: "TEXT".into(),
                        is_nullable: true,
                        is_primary_key: false,
                        default_value: None,
                    },
                },
                AlterTableOperation::DropColumn {
                    column_name: "status".into(),
                },
            ],
        )
        .await
        .unwrap();

    let cols = driver.list_columns(DB, SCHEMA, &new_name).await.unwrap();
    let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
    assert!(names.contains(&"id"));
    assert!(names.contains(&"created_at"));
    assert!(!names.contains(&"status"));

    driver
        .drop_object(DB, SCHEMA, &new_name, "TABLE")
        .await
        .unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_alter_table_rename_column_then_drop_renamed() {
    // SQLite uses a different mechanism for DROP COLUMN (3.35+) than
    // RENAME COLUMN, so chaining them in one call validates the
    // current_table cursor handles the rename then resolves the
    // drop against the renamed identifier.
    let (driver, path) = create_driver().await;
    let tbl = unique_table("sl_rn_drop");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{tbl}\" (id INTEGER PRIMARY KEY, legacy TEXT, keep TEXT)"),
        )
        .await
        .unwrap();

    driver
        .alter_table(
            DB,
            SCHEMA,
            &tbl,
            &[
                AlterTableOperation::RenameColumn {
                    old_name: "legacy".into(),
                    new_name: "tombstoned".into(),
                },
                AlterTableOperation::DropColumn {
                    column_name: "tombstoned".into(),
                },
            ],
        )
        .await
        .unwrap();

    let cols = driver.list_columns(DB, SCHEMA, &tbl).await.unwrap();
    let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
    assert!(names.contains(&"id"));
    assert!(names.contains(&"keep"));
    assert!(!names.contains(&"legacy"));
    assert!(!names.contains(&"tombstoned"));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_alter_table_multiple_add_columns_in_one_call() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("sl_multi_add");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{tbl}\" (id INTEGER PRIMARY KEY)"),
        )
        .await
        .unwrap();

    driver
        .alter_table(
            DB,
            SCHEMA,
            &tbl,
            &[
                AlterTableOperation::AddColumn {
                    column: ColumnDefinition {
                        name: "name".into(),
                        data_type: "TEXT".into(),
                        is_nullable: true,
                        is_primary_key: false,
                        default_value: None,
                    },
                },
                AlterTableOperation::AddColumn {
                    column: ColumnDefinition {
                        name: "count".into(),
                        data_type: "INTEGER".into(),
                        is_nullable: false,
                        is_primary_key: false,
                        default_value: Some("0".into()),
                    },
                },
                AlterTableOperation::AddColumn {
                    column: ColumnDefinition {
                        name: "ratio".into(),
                        data_type: "REAL".into(),
                        is_nullable: true,
                        is_primary_key: false,
                        default_value: None,
                    },
                },
            ],
        )
        .await
        .unwrap();

    let cols = driver.list_columns(DB, SCHEMA, &tbl).await.unwrap();
    let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
    assert!(names.contains(&"name"));
    assert!(names.contains(&"count"));
    assert!(names.contains(&"ratio"));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_alter_table_empty_operations_is_noop() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("sl_noop");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{tbl}\" (id INTEGER PRIMARY KEY)"),
        )
        .await
        .unwrap();
    driver
        .alter_table(DB, SCHEMA, &tbl, &[])
        .await
        .expect("empty operations should be a successful no-op");
    let cols = driver.list_columns(DB, SCHEMA, &tbl).await.unwrap();
    assert_eq!(cols.len(), 1);
    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_alter_table_add_with_default_backfills_existing_rows() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("sl_backfill");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{tbl}\" (id INTEGER PRIMARY KEY)"),
        )
        .await
        .unwrap();
    driver
        .execute_query(DB, &format!("INSERT INTO \"{tbl}\" VALUES (1), (2)"))
        .await
        .unwrap();

    driver
        .alter_table(
            DB,
            SCHEMA,
            &tbl,
            &[AlterTableOperation::AddColumn {
                column: ColumnDefinition {
                    name: "status".into(),
                    data_type: "TEXT".into(),
                    is_nullable: true,
                    is_primary_key: false,
                    default_value: Some("'pending'".into()),
                },
            }],
        )
        .await
        .unwrap();

    let result = driver
        .execute_query(DB, &format!("SELECT status FROM \"{tbl}\" ORDER BY id"))
        .await
        .unwrap();
    let values: Vec<&str> = result
        .rows
        .iter()
        .filter_map(|r| r.first().and_then(|v| v.as_str()))
        .collect();
    assert_eq!(values, vec!["pending", "pending"]);

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_alter_table_drop_then_add_same_name() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("sl_drop_add");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{tbl}\" (id INTEGER PRIMARY KEY, payload TEXT)"),
        )
        .await
        .unwrap();

    driver
        .alter_table(
            DB,
            SCHEMA,
            &tbl,
            &[
                AlterTableOperation::DropColumn {
                    column_name: "payload".into(),
                },
                AlterTableOperation::AddColumn {
                    column: ColumnDefinition {
                        name: "payload".into(),
                        data_type: "BLOB".into(),
                        is_nullable: true,
                        is_primary_key: false,
                        default_value: None,
                    },
                },
            ],
        )
        .await
        .unwrap();

    let cols = driver.list_columns(DB, SCHEMA, &tbl).await.unwrap();
    let payload = cols.iter().find(|c| c.name == "payload").unwrap();
    assert!(payload.data_type.to_uppercase().contains("BLOB"));

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_alter_table_rename_nonexistent_column_errors() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("sl_rn_bad");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{tbl}\" (id INTEGER PRIMARY KEY)"),
        )
        .await
        .unwrap();

    let result = driver
        .alter_table(
            DB,
            SCHEMA,
            &tbl,
            &[AlterTableOperation::RenameColumn {
                old_name: "nope".into(),
                new_name: "noooo".into(),
            }],
        )
        .await;
    assert!(result.is_err());

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_alter_table_add_duplicate_column_errors() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("sl_dup");

    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE \"{tbl}\" (id INTEGER PRIMARY KEY, status TEXT)"),
        )
        .await
        .unwrap();

    let result = driver
        .alter_table(
            DB,
            SCHEMA,
            &tbl,
            &[AlterTableOperation::AddColumn {
                column: ColumnDefinition {
                    name: "status".into(),
                    data_type: "TEXT".into(),
                    is_nullable: true,
                    is_primary_key: false,
                    default_value: None,
                },
            }],
        )
        .await;
    assert!(result.is_err());

    driver.drop_object(DB, SCHEMA, &tbl, "TABLE").await.unwrap();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Driver correctness regressions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_console_transaction_in_one_run() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("sq_txn");
    driver
        .execute_query(DB, &format!("CREATE TABLE {} (x INTEGER)", tbl))
        .await
        .unwrap();
    driver
        .execute_query(
            DB,
            &format!("BEGIN; INSERT INTO {} VALUES (1); COMMIT", tbl),
        )
        .await
        .unwrap();
    let r = driver
        .execute_query(DB, &format!("SELECT COUNT(*) FROM {}", tbl))
        .await
        .unwrap();
    assert_eq!(r.rows[0][0], serde_json::json!(1));
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_console_temp_table_in_one_run() {
    let (driver, path) = create_driver().await;
    let r = driver
        .execute_query(
            DB,
            "CREATE TEMP TABLE t(x); INSERT INTO t VALUES(1); SELECT * FROM t",
        )
        .await
        .unwrap();
    assert_eq!(r.rows.len(), 1);
    assert_eq!(r.rows[0][0], serde_json::json!(1));
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_console_failed_transaction_does_not_poison_pool() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("sq_txfail");
    driver
        .execute_query(DB, &format!("CREATE TABLE {} (x INTEGER)", tbl))
        .await
        .unwrap();
    assert!(driver
        .execute_query(
            DB,
            &format!("BEGIN; INSERT INTO {} VALUES (1); SELEC broken", tbl)
        )
        .await
        .is_err());
    assert!(driver
        .execute_query(DB, &format!("BEGIN; INSERT INTO {} VALUES (2)", tbl))
        .await
        .is_err());
    for _ in 0..8 {
        let r = driver
            .execute_query(DB, &format!("SELECT COUNT(*) FROM {}", tbl))
            .await
            .unwrap();
        assert_eq!(r.rows[0][0], serde_json::json!(0));
    }
    // A write from a fresh run must not be blocked by a lingering lock.
    driver
        .execute_query(DB, &format!("INSERT INTO {} VALUES (3)", tbl))
        .await
        .unwrap();
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_big_integer_ids_round_trip_and_missing_rows_error() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("sq_bigid");
    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE {} (id INTEGER PRIMARY KEY, note TEXT); \
                 INSERT INTO {} VALUES (1234567890123456789, 'a'), (1234567890123456790, 'b')",
                tbl, tbl
            ),
        )
        .await
        .unwrap();
    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 10, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(data.rows[0][0], serde_json::json!("1234567890123456789"));

    let changes = DataChanges {
        connection_id: "test".into(),
        database: DB.into(),
        schema: SCHEMA.into(),
        table: tbl.clone(),
        updates: vec![CellChange {
            row_index: 0,
            column_name: "note".into(),
            old_value: serde_json::json!("a"),
            new_value: serde_json::json!("edited"),
            primary_key_values: vec![("id".into(), data.rows[0][0].clone())],
        }],
        inserts: vec![],
        deletes: vec![DeleteRow {
            primary_key_values: vec![("id".into(), data.rows[1][0].clone())],
        }],
    };
    driver.apply_changes(&changes).await.unwrap();
    let after = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 10, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(after.rows.len(), 1);
    assert_eq!(after.rows[0][1], serde_json::json!("edited"));

    let missing = DataChanges {
        connection_id: "test".into(),
        database: DB.into(),
        schema: SCHEMA.into(),
        table: tbl.clone(),
        updates: vec![CellChange {
            row_index: 0,
            column_name: "note".into(),
            old_value: serde_json::json!("x"),
            new_value: serde_json::json!("y"),
            primary_key_values: vec![("id".into(), serde_json::json!(42))],
        }],
        inserts: vec![],
        deletes: vec![],
    };
    let err = driver.apply_changes(&missing).await.unwrap_err();
    assert!(err.to_string().contains("no matching row"), "{err}");
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Console cancel
// ---------------------------------------------------------------------------

/// A token that fires after `ms` milliseconds, like a user pressing Stop.
fn cancel_after(ms: u64) -> tablio_lib::db::cancel::CancellationToken {
    let token = tablio_lib::db::cancel::CancellationToken::new();
    let t = token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
        t.cancel();
    });
    token
}

fn marker() -> String {
    format!("cancel_{}", uuid::Uuid::new_v4().simple())
}

#[tokio::test]
async fn sqlite_console_cancel_stops_running_query() {
    let (driver, _path) = create_driver().await;
    let m = marker();
    let start = std::time::Instant::now();
    let err = driver
        .execute_query_cancellable(DB, &format!("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*), '{m}' FROM (SELECT x FROM c LIMIT 4000000000)", m = m), cancel_after(300))
        .await
        .expect_err("cancelled run must fail");
    let elapsed = start.elapsed();
    assert!(
        tablio_lib::db::cancel::is_cancelled_error(&err),
        "expected cancelled error, got: {err:#}"
    );
    assert!(
        elapsed < std::time::Duration::from_millis(2500),
        "cancel took {elapsed:?}"
    );
    // The connection(s) are usable afterwards: run more queries than the
    // pool holds so a poisoned connection would be handed out.
    for _ in 0..8 {
        let r = driver.execute_query(DB, "SELECT 1").await.unwrap();
        assert_eq!(r.rows.len(), 1);
    }
}

#[tokio::test]
async fn sqlite_console_cancel_rolls_back_script_transaction() {
    let (driver, _path) = create_driver().await;
    let t = unique_table("cancel_txn");
    driver
        .execute_query(DB, &format!("CREATE TABLE {t} (id INTEGER)", t = t))
        .await
        .unwrap();
    let m = marker();
    let script = format!("BEGIN; INSERT INTO {t} VALUES (1); WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*), '{m}' FROM (SELECT x FROM c LIMIT 4000000000)", t = t, m = m);
    let err = driver
        .execute_query_cancellable(DB, &script, cancel_after(300))
        .await
        .expect_err("cancelled run must fail");
    assert!(tablio_lib::db::cancel::is_cancelled_error(&err), "{err:#}");
    for _ in 0..8 {
        let r = driver
            .execute_query(DB, &format!("SELECT count(*) FROM {t}", t = t))
            .await
            .unwrap();
        assert_eq!(
            r.rows[0][0]
                .as_i64()
                .or_else(|| r.rows[0][0].as_str().and_then(|s| s.parse().ok())),
            Some(0),
            "insert from the cancelled script must be rolled back"
        );
    }
    let _ = driver
        .execute_query(DB, &format!("DROP TABLE {t}", t = t))
        .await;
}

#[tokio::test]
async fn sqlite_console_cancel_before_start_is_reported() {
    let (driver, _path) = create_driver().await;
    let token = tablio_lib::db::cancel::CancellationToken::new();
    token.cancel();
    let err = driver
        .execute_query_cancellable(DB, "SELECT 1", token)
        .await
        .expect_err("pre-cancelled run must fail");
    assert!(tablio_lib::db::cancel::is_cancelled_error(&err));
    driver.execute_query(DB, "SELECT 1").await.unwrap();
}

// ---------------------------------------------------------------------------
// Value decoding and write-back
// ---------------------------------------------------------------------------

fn pk(col: &str, v: serde_json::Value) -> Vec<(String, serde_json::Value)> {
    vec![(col.to_string(), v)]
}

fn update_change(
    table: &str,
    pk_values: Vec<(String, serde_json::Value)>,
    col: &str,
    old: serde_json::Value,
    new: serde_json::Value,
) -> DataChanges {
    DataChanges {
        connection_id: "test".into(),
        database: DB.into(),
        schema: SCHEMA.into(),
        table: table.into(),
        updates: vec![CellChange {
            row_index: 0,
            column_name: col.into(),
            old_value: old,
            new_value: new,
            primary_key_values: pk_values,
        }],
        inserts: vec![],
        deletes: vec![],
    }
}

#[tokio::test]
async fn sqlite_nulls_decode_as_null_not_type_defaults() {
    use serde_json::json;
    let (driver, path) = create_driver().await;
    let tbl = unique_table("nulls");
    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE {tbl} (id INTEGER PRIMARY KEY, r REAL, i INTEGER, t TEXT, \
                 bo BOOLEAN, b BLOB); INSERT INTO {tbl}(id) VALUES (1);"
            ),
        )
        .await
        .unwrap();
    let expected = vec![
        json!(1),
        json!(null),
        json!(null),
        json!(null),
        json!(null),
        json!(null),
    ];
    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 10, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(data.rows[0], expected);
    let r = driver
        .execute_query(DB, &format!("SELECT * FROM {tbl}"))
        .await
        .unwrap();
    assert_eq!(r.rows[0], expected);
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_cells_decode_by_storage_class() {
    use serde_json::json;
    let (driver, path) = create_driver().await;
    let tbl = unique_table("mixed");
    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE {tbl} (id INTEGER PRIMARY KEY, r REAL, bo BOOLEAN, t TEXT); \
                 INSERT INTO {tbl} VALUES (1, 'not a number', 5, 42), \
                 (2, 1e999, 1, 'x'), (3, -1e999, 0, 'y');"
            ),
        )
        .await
        .unwrap();
    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 10, Vec::new(), None)
        .await
        .unwrap();
    // Text in a REAL column, an integer that is not 0/1 in a BOOLEAN
    // column keep their real values (TEXT affinity stores 42 as "42").
    assert_eq!(
        data.rows[0],
        vec![json!(1), json!("not a number"), json!(5), json!("42")]
    );
    assert_eq!(
        data.rows[1],
        vec![json!(2), json!("Infinity"), json!(true), json!("x")]
    );
    assert_eq!(
        data.rows[2],
        vec![json!(3), json!("-Infinity"), json!(false), json!("y")]
    );

    // ±Infinity is written back as a REAL, not as the text "Infinity".
    driver
        .apply_changes(&update_change(
            &tbl,
            pk("id", json!(3)),
            "r",
            json!("-Infinity"),
            json!("Infinity"),
        ))
        .await
        .unwrap();
    let r = driver
        .execute_query(
            DB,
            &format!("SELECT typeof(r), r > 1e308 FROM {tbl} WHERE id = 3"),
        )
        .await
        .unwrap();
    assert_eq!(r.rows[0], vec![json!("real"), json!(1)]);
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_blob_write_back_stores_bytes_and_matches_blob_pk() {
    use serde_json::json;
    let (driver, path) = create_driver().await;
    let tbl = unique_table("blobs");
    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE {tbl} (k BLOB PRIMARY KEY, b BLOB); \
                 INSERT INTO {tbl} VALUES (X'00ff80', X'01');"
            ),
        )
        .await
        .unwrap();
    let data = driver
        .fetch_rows(DB, SCHEMA, &tbl, 0, 10, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(data.rows[0], vec![json!("X'00ff80'"), json!("X'01'")]);

    driver
        .apply_changes(&update_change(
            &tbl,
            pk("k", json!("X'00ff80'")),
            "b",
            json!("X'01'"),
            json!("X'deadbeef'"),
        ))
        .await
        .unwrap();
    let r = driver
        .execute_query(DB, &format!("SELECT hex(b), typeof(b) FROM {tbl}"))
        .await
        .unwrap();
    assert_eq!(r.rows[0], vec![json!("DEADBEEF"), json!("blob")]);

    let del = DataChanges {
        updates: vec![],
        deletes: vec![DeleteRow {
            primary_key_values: pk("k", json!("X'00ff80'")),
        }],
        ..update_change(&tbl, vec![], "b", json!(null), json!(null))
    };
    driver.apply_changes(&del).await.unwrap();
    let r = driver
        .execute_query(DB, &format!("SELECT count(*) FROM {tbl}"))
        .await
        .unwrap();
    assert_eq!(r.rows[0][0], json!(0));
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_text_with_nul_round_trips() {
    use serde_json::json;
    let (driver, path) = create_driver().await;
    let tbl = unique_table("nul");
    driver
        .execute_query(
            DB,
            &format!("CREATE TABLE {tbl} (id INTEGER PRIMARY KEY, t TEXT); INSERT INTO {tbl} VALUES (1, 'a');"),
        )
        .await
        .unwrap();
    driver
        .apply_changes(&update_change(
            &tbl,
            pk("id", json!(1)),
            "t",
            json!("a"),
            json!("a\u{0}b'c"),
        ))
        .await
        .unwrap();
    let r = driver
        .execute_query(DB, &format!("SELECT hex(t) FROM {tbl}"))
        .await
        .unwrap();
    assert_eq!(r.rows[0][0], json!("6100622763"));
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_console_shows_returning_rows_and_empty_headers() {
    let (driver, path) = create_driver().await;
    let run = async {
        driver
            .execute_query(DB, "CREATE TABLE r (id INTEGER PRIMARY KEY, v INT)")
            .await
            .unwrap();
        let r = driver
            .execute_query(DB, "INSERT INTO r (v) VALUES (10), (20) RETURNING id, v")
            .await
            .unwrap();
        assert!(r.is_select);
        assert_eq!(r.columns, vec!["id", "v"]);
        assert_eq!(r.rows.len(), 2);

        let r = driver
            .execute_query(DB, "SELECT id, v FROM r WHERE 0")
            .await
            .unwrap();
        assert!(r.is_select);
        assert_eq!(r.columns, vec!["id", "v"]);
        assert!(r.rows.is_empty());

        let r = driver
            .execute_query(DB, "DELETE FROM r WHERE v < 0 RETURNING id")
            .await
            .unwrap();
        assert!(r.is_select);
        assert_eq!(r.columns, vec!["id"]);

        let r = driver
            .execute_query(DB, "UPDATE r SET v = v + 1")
            .await
            .unwrap();
        assert!(!r.is_select);
        assert_eq!(r.rows_affected, 2);
    };
    run.await;
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// Schema graph (ERD): the default, per-table implementation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqlite_schema_graph_matches_per_table_listings() {
    let (driver, path) = create_driver().await;
    for sql in [
        "CREATE TABLE parent (a INTEGER, b INTEGER, label VARCHAR(40), PRIMARY KEY (a, b))",
        "CREATE TABLE child (id INTEGER PRIMARY KEY AUTOINCREMENT, a INTEGER, b INTEGER, \
         up INTEGER REFERENCES child(id), \
         FOREIGN KEY (a, b) REFERENCES parent(a, b) ON DELETE CASCADE)",
        "CREATE VIEW child_view AS SELECT id, a FROM child",
    ] {
        driver.execute_query(DB, sql).await.unwrap();
    }
    let tables = driver.list_tables(DB, SCHEMA).await.unwrap();
    assert!(tables.iter().any(|t| t.name == "child_view"));

    let graph = driver.get_schema_graph(DB, SCHEMA).await.unwrap();
    let names: Vec<&str> = graph.iter().map(|g| g.table.name.as_str()).collect();
    assert!(names.contains(&"child") && names.contains(&"parent"));
    assert!(!names.contains(&"child_view"));
    let expected: Vec<&TableInfo> = tables
        .iter()
        .filter(|t| tablio_lib::db::is_schema_graph_table(t))
        .collect();
    assert_eq!(graph.iter().map(|g| &g.table).collect::<Vec<_>>(), expected);
    for g in &graph {
        let name = &g.table.name;
        assert_eq!(
            g.columns,
            driver.list_columns(DB, SCHEMA, name).await.unwrap(),
            "columns of {name}"
        );
        assert_eq!(
            g.foreign_keys,
            driver.list_foreign_keys(DB, SCHEMA, name).await.unwrap(),
            "foreign keys of {name}"
        );
    }
    let child = graph.iter().find(|g| g.table.name == "child").unwrap();
    assert_eq!(child.foreign_keys.len(), 3);

    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_console_result_is_capped_with_a_notice() {
    use tablio_lib::db::console::MAX_CONSOLE_ROWS;
    let (driver, path) = create_driver().await;
    let r = driver
        .execute_query(DB, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 60000) SELECT x FROM c")
        .await
        .unwrap();
    assert_eq!(r.rows.len(), MAX_CONSOLE_ROWS);
    assert!(
        r.notices
            .iter()
            .any(|n| n.starts_with("Showing the first 50,000 of 60,000 rows.")),
        "missing truncation notice: {:?}",
        r.notices
    );
    assert_eq!(r.total_rows, Some(60_000));
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_streamed_table_export_matches_in_memory_export() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("exp_stream");
    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{tbl}\" (id INTEGER PRIMARY KEY, txt TEXT, b BLOB, \
                 n NUMERIC, f REAL)"
            ),
        )
        .await
        .unwrap();
    let values = export_common::tricky_value_rows(45, |hex| format!("X'{hex}'"));
    driver
        .execute_query(
            DB,
            &format!("INSERT INTO \"{tbl}\" VALUES {}", values.join(", ")),
        )
        .await
        .unwrap();
    let driver: std::sync::Arc<dyn DatabaseDriver> = std::sync::Arc::new(driver);
    export_common::assert_streamed_table_export_matches(
        driver,
        DbType::Sqlite,
        DB,
        SCHEMA,
        &tbl,
        45,
    )
    .await;
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn sqlite_full_query_export_writes_every_row_read_only() {
    let (driver, path) = create_driver().await;
    let tbl = unique_table("exp_q");
    driver
        .execute_query(
            DB,
            &format!(
                "CREATE TABLE \"{tbl}\" (id INTEGER PRIMARY KEY, txt TEXT, b BLOB, \
                 n NUMERIC, f REAL)"
            ),
        )
        .await
        .unwrap();
    let values = export_common::tricky_value_rows(30, |hex| format!("X'{hex}'"));
    driver
        .execute_query(
            DB,
            &format!("INSERT INTO \"{tbl}\" VALUES {}", values.join(", ")),
        )
        .await
        .unwrap();
    let driver: std::sync::Arc<dyn DatabaseDriver> = std::sync::Arc::new(driver);
    export_common::assert_full_query_export(
        driver.clone(),
        DB,
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 60000) \
         SELECT x, 'row ' || x AS label FROM c",
        &format!("SELECT id, txt, b, n, f, id AS txt FROM \"{tbl}\" ORDER BY id"),
    )
    .await;
    let count = format!("SELECT COUNT(*) FROM \"{tbl}\"");
    for writing in [
        format!("WITH x AS (SELECT 1) INSERT INTO \"{tbl}\" (id) VALUES (1000)"),
        format!("DELETE FROM \"{tbl}\""),
    ] {
        export_common::assert_full_export_cannot_write(driver.clone(), DB, &writing, &count, true)
            .await;
    }
    // The connection is writable again afterwards.
    driver
        .execute_query(DB, &format!("DELETE FROM \"{tbl}\" WHERE id = 1"))
        .await
        .unwrap();
    let _ = std::fs::remove_file(&path);
}
