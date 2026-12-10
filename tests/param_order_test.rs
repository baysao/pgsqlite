//! `$N` placeholders out of text order, over the extended protocol. The statements are prepared
//! with explicit types, as sqlx sends them. SQLite numbers `$N` names by first appearance, so
//! binding values positionally swapped them: `UPDATE t SET a = $2 WHERE id = $1` matched no row and
//! reported 0.
mod common;
use common::setup_test_server;
use tokio_postgres::types::{ToSql, Type};

const I: Type = Type::INT4;
const T: Type = Type::TEXT;

async fn exec(c: &tokio_postgres::Client, sql: &str, types: &[Type], params: &[&(dyn ToSql + Sync)]) -> u64 {
    let st = c.prepare_typed(sql, types).await.unwrap();
    c.execute(&st, params).await.unwrap()
}

async fn rows(c: &tokio_postgres::Client, sql: &str, types: &[Type], params: &[&(dyn ToSql + Sync)]) -> Vec<tokio_postgres::Row> {
    let st = c.prepare_typed(sql, types).await.unwrap();
    c.query(&st, params).await.unwrap()
}

#[tokio::test]
async fn out_of_order_placeholders_bind_by_number() {
    let server = setup_test_server().await;
    let c = &server.client;
    c.batch_execute("CREATE TABLE po (id integer PRIMARY KEY, a text NOT NULL, b text)").await.unwrap();
    c.batch_execute("INSERT INTO po (id, a, b) VALUES (1, 'old', 'x'), (2, 'two', 'y')").await.unwrap();

    // UPDATE: the case that matched no row.
    let n = exec(c, "UPDATE po SET a = $2 WHERE id = $1", &[I, T], &[&1i32, &"new"]).await;
    assert_eq!(n, 1, "UPDATE with $2 before $1 matches the row");
    let r = rows(c, "SELECT a FROM po WHERE id = $1", &[I], &[&1i32]).await;
    assert_eq!(r[0].get::<_, String>(0), "new");

    // UPDATE with three values in reverse order.
    let n = exec(c, "UPDATE po SET b = $3, a = $2 WHERE id = $1", &[I, T, T], &[&2i32, &"A2", &"B2"]).await;
    assert_eq!(n, 1);
    let r = rows(c, "SELECT a, b FROM po WHERE id = $1", &[I], &[&2i32]).await;
    assert_eq!((r[0].get::<_, String>(0), r[0].get::<_, String>(1)), ("A2".to_string(), "B2".to_string()));

    // SELECT with the numbers reversed.
    let r = rows(c, "SELECT id FROM po WHERE a = $2 AND id = $1", &[I, T], &[&1i32, &"new"]).await;
    assert_eq!(r.len(), 1, "SELECT with $2 before $1 finds the row");

    // A repeated number is one value.
    let r = rows(c, "SELECT id FROM po WHERE id = $1 OR id = $1", &[I], &[&2i32]).await;
    assert_eq!(r.len(), 1);

    // INSERT with the column list in a different order from the numbers.
    let n = exec(c, "INSERT INTO po (a, id) VALUES ($2, $1)", &[I, T], &[&3i32, &"three"]).await;
    assert_eq!(n, 1);
    let r = rows(c, "SELECT a FROM po WHERE id = $1", &[I], &[&3i32]).await;
    assert_eq!(r[0].get::<_, String>(0), "three");

    // DELETE with the numbers reversed.
    let n = exec(c, "DELETE FROM po WHERE a = $2 AND id = $1", &[I, T], &[&3i32, &"three"]).await;
    assert_eq!(n, 1, "DELETE with $2 before $1 matches the row");

    server.abort();
}
