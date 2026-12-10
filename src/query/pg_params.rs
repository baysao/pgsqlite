//! Postgres `$N` parameters bound to a prepared SQLite statement.
//!
//! SQLite treats `$1` and `$2` as named parameters and numbers them by first appearance, not by
//! the digits: in `UPDATE t SET a = $2 WHERE id = $1`, `$2` is index 1 and `$1` is index 2. Binding
//! the Bind message's values in order would swap them (the update above matched no row). A
//! repeated `$1` is one SQLite index, so the count can also be lower than the number of uses.

use rusqlite::Statement;
use rusqlite::types::Value;

/// The values in SQLite index order: index `i` gets the value its `$N` name points at. A statement
/// whose names are not all `$N` within `params` keeps the order it was given (`?` placeholders,
/// or a count mismatch that rusqlite then reports as before).
pub fn by_pg_number<'a>(stmt: &Statement<'_>, params: &'a [Value]) -> Vec<&'a Value> {
    let n = stmt.parameter_count();
    let mut out = Vec::with_capacity(n);
    for i in 1..=n {
        match stmt
            .parameter_name(i)
            .and_then(|s| s.strip_prefix('$'))
            .and_then(|d| d.parse::<usize>().ok())
            .filter(|k| (1..=params.len()).contains(k))
        {
            Some(k) => out.push(&params[k - 1]),
            None => return params.iter().collect(),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    fn conn() -> Connection {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT); INSERT INTO t VALUES (1, 'old');").unwrap();
        c
    }

    #[test]
    fn out_of_order_numbers_bind_by_number() {
        let c = conn();
        let params = [Value::Integer(1), Value::Text("new".into())];
        let mut s = c.prepare("UPDATE t SET a = $2 WHERE id = $1").unwrap();
        let n = s.execute(rusqlite::params_from_iter(by_pg_number(&s, &params))).unwrap();
        assert_eq!(n, 1);
        let a: String = c.query_row("SELECT a FROM t WHERE id = 1", [], |r| r.get(0)).unwrap();
        assert_eq!(a, "new");
    }

    #[test]
    fn positional_binding_is_the_bug() {
        // The negative control: what the old code did.
        let c = conn();
        let params = [Value::Integer(1), Value::Text("new".into())];
        let mut s = c.prepare("UPDATE t SET a = $2 WHERE id = $1").unwrap();
        assert_eq!(s.execute(rusqlite::params_from_iter(params.iter())).unwrap(), 0);
    }

    #[test]
    fn a_repeated_number_is_one_value() {
        let c = conn();
        let params = [Value::Integer(1)];
        let mut s = c.prepare("SELECT a FROM t WHERE id = $1 AND id >= $1").unwrap();
        let p = by_pg_number(&s, &params);
        assert_eq!(p.len(), 1);
        let a: String = s.query_row(rusqlite::params_from_iter(p), |r| r.get(0)).unwrap();
        assert_eq!(a, "old");
    }

    #[test]
    fn question_marks_keep_their_order() {
        let c = conn();
        let params = [Value::Text("q".into()), Value::Integer(1)];
        let mut s = c.prepare("UPDATE t SET a = ? WHERE id = ?").unwrap();
        assert_eq!(s.execute(rusqlite::params_from_iter(by_pg_number(&s, &params))).unwrap(), 1);
    }
}
