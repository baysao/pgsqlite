//! A value bound as a binary parameter must be stored, and compared, in the same form as the
//! same value written as a SQL literal. sqlx (vtradingview's hub) binds every parameter in binary
//! with explicit type OIDs; a pg_dump replay writes literals. Found by vtradingview 31-02: a bound
//! uuid landed as a 16-byte BLOB while the literal landed as 36 characters of TEXT, a bound bool
//! as a 1-byte BLOB while the literal landed as INTEGER, and a bound date in a WHERE was read as
//! days since 1970 when PostgreSQL sends days since 2000, so no bound lookup found a copied row.
mod common;

use bytes::BytesMut;
use chrono::NaiveDate;
use common::setup_test_server;
use tokio_postgres::types::{IsNull, ToSql, Type, to_sql_checked};

/// A uuid as sqlx and PostgreSQL's binary format send it: the 16 raw bytes.
#[derive(Debug)]
struct RawUuid([u8; 16]);

impl ToSql for RawUuid {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(&self.0);
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::UUID
    }

    to_sql_checked!();
}

const UUID_TEXT: &str = "01937a6e-5c2b-7d10-9a3f-4e5d6c7b8a91";
const UUID_BYTES: [u8; 16] = [
    0x01, 0x93, 0x7a, 0x6e, 0x5c, 0x2b, 0x7d, 0x10, 0x9a, 0x3f, 0x4e, 0x5d, 0x6c, 0x7b, 0x8a, 0x91,
];

async fn stored(client: &tokio_postgres::Client, col: &str, label: &str) -> String {
    let sql =
        format!("SELECT typeof({col}) || ':' || length({col}) FROM t WHERE label = '{label}'");
    let rows = client.simple_query(&sql).await.expect(&sql);
    rows.iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no row for {sql}"))
}

async fn count(
    client: &tokio_postgres::Client,
    sql: &str,
    ty: Type,
    v: &(dyn ToSql + Sync),
) -> i64 {
    let stmt = client.prepare_typed(sql, &[ty]).await.expect(sql);
    client.query_one(&stmt, &[v]).await.expect(sql).get(0)
}

#[tokio::test]
async fn bound_uuid_bool_date_match_their_literals() {
    let server = setup_test_server().await;
    let c = &server.client;
    c.simple_query("CREATE TABLE t (label text PRIMARY KEY, u uuid, b boolean, dt date)")
        .await
        .unwrap();
    c.simple_query(&format!(
        "INSERT INTO t (label, u, b, dt) VALUES ('literal', '{UUID_TEXT}', true, '2026-11-25')"
    ))
    .await
    .unwrap();
    let day = NaiveDate::from_ymd_opt(2026, 11, 25).unwrap();
    let ins = c
        .prepare_typed(
            "INSERT INTO t (label, u, b, dt) VALUES ('bound', $1, $2, $3)",
            &[Type::UUID, Type::BOOL, Type::DATE],
        )
        .await
        .unwrap();
    c.execute(&ins, &[&RawUuid(UUID_BYTES), &true, &day])
        .await
        .unwrap();

    for col in ["u", "b", "dt"] {
        assert_eq!(
            stored(c, col, "bound").await,
            stored(c, col, "literal").await,
            "column {col}: the bound value is stored in another form than its literal"
        );
    }
    assert_eq!(stored(c, "u", "literal").await, "text:36");

    assert_eq!(
        count(
            c,
            "SELECT count(*) FROM t WHERE u = $1",
            Type::UUID,
            &RawUuid(UUID_BYTES)
        )
        .await,
        2,
        "uuid lookup"
    );
    assert_eq!(
        count(c, "SELECT count(*) FROM t WHERE b = $1", Type::BOOL, &true).await,
        2,
        "bool lookup"
    );
    assert_eq!(
        count(c, "SELECT count(*) FROM t WHERE dt = $1", Type::DATE, &day).await,
        2,
        "date lookup"
    );
    assert_eq!(
        count(c, "SELECT count(*) FROM t WHERE dt >= $1", Type::DATE, &day).await,
        2,
        "date range"
    );
    let before = NaiveDate::from_ymd_opt(2026, 11, 24).unwrap();
    assert_eq!(
        count(
            c,
            "SELECT count(*) FROM t WHERE dt > $1",
            Type::DATE,
            &before
        )
        .await,
        2,
        "date after"
    );

    // And the hub's read of both rows decodes the same values.
    let rows = c
        .query("SELECT label, b, dt FROM t ORDER BY label", &[])
        .await
        .unwrap();
    for r in rows {
        let label: String = r.get(0);
        assert!(r.get::<_, bool>(1), "{label}: bool");
        assert_eq!(r.get::<_, NaiveDate>(2), day, "{label}: date");
    }
}
