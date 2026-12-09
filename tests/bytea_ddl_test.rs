//! A bytea column must be declared BLOB in the SQLite DDL, the same type pgsqlite records in
//! __pgsqlite_schema. When the two differ, the startup schema-drift check refuses to reopen the
//! file (found by vtradingview 31-02: every table with a bytea column failed on restart).
use pgsqlite::translator::CreateTableTranslator;

fn declared(sql: &str, col: &str) -> String {
    let (out, map) = CreateTableTranslator::translate(sql).expect("translate");
    let key = map
        .keys()
        .find(|k| k.ends_with(&format!(".{col}")))
        .expect("mapping")
        .clone();
    let recorded = map[&key].sqlite_type.clone();
    let body = out.split_once('(').expect("columns").1;
    let def = body
        .split(',')
        .map(str::trim)
        .find(|d| d.split_whitespace().next() == Some(col))
        .unwrap_or_else(|| panic!("column {col} missing in {out}"));
    let ddl_type = def
        .split_whitespace()
        .nth(1)
        .unwrap()
        .trim_end_matches(')')
        .to_string();
    assert_eq!(
        ddl_type, recorded,
        "DDL `{out}` disagrees with recorded {recorded}"
    );
    ddl_type
}

#[test]
fn bytea_is_blob_in_ddl_and_metadata() {
    assert_eq!(
        declared("CREATE TABLE t (id text PRIMARY KEY, h bytea)", "h"),
        "BLOB"
    );
    assert_eq!(
        declared(
            "CREATE TABLE t (id text PRIMARY KEY, h BYTEA NOT NULL)",
            "h"
        ),
        "BLOB"
    );
    assert_eq!(
        declared(
            "CREATE TABLE t (\n  id_hash bytea PRIMARY KEY,\n  user_id uuid NOT NULL\n)",
            "id_hash"
        ),
        "BLOB"
    );
}

/// The executor translates CREATE TABLE, then the session layer translates the result again, so
/// the SQLite type the first pass writes (BLOB) must map to itself.
#[test]
fn translation_is_idempotent_for_blob() {
    let (once, _) =
        CreateTableTranslator::translate("CREATE TABLE t (id text PRIMARY KEY, h bytea)").unwrap();
    let (twice, _) = CreateTableTranslator::translate(&once).unwrap();
    assert_eq!(once, twice);
    assert_eq!(
        declared("CREATE TABLE t (id TEXT PRIMARY KEY, h BLOB)", "h"),
        "BLOB"
    );
}

/// A column whose name starts with a constraint keyword is still a column: vtradingview's
/// `schema_migrations.checksum bytea` was passed through as a CHECK constraint, so it kept the
/// PostgreSQL type in the DDL, got no metadata row, and the drift check refused the file.
#[test]
fn column_named_like_a_keyword_is_a_column() {
    let sql = "CREATE TABLE schema_migrations (version bigint PRIMARY KEY, name text NOT NULL, checksum bytea NOT NULL, applied_at timestamptz NOT NULL)";
    assert_eq!(declared(sql, "checksum"), "BLOB");
    assert_eq!(declared("CREATE TABLE t (unique_code bytea, constraint_name text)", "unique_code"), "BLOB");
    assert_eq!(declared("CREATE TABLE t (unique_code bytea, constraint_name text)", "constraint_name"), "TEXT");
    // Real table constraints still pass through as written.
    let (out, _) = CreateTableTranslator::translate(
        "CREATE TABLE t (a integer, b integer, CHECK (a > 0), UNIQUE (a, b), CONSTRAINT b_pos CHECK(b > 0))",
    )
    .unwrap();
    assert!(out.contains("CHECK (a > 0)"), "{out}");
    assert!(out.contains("UNIQUE (a, b)"), "{out}");
    assert!(out.contains("CONSTRAINT b_pos CHECK(b > 0)"), "{out}");
}
