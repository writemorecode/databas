use databas_sql_parser::parser::{Parser, SqlItem, stmt::Statement};

#[test]
fn table_level_foreign_keys_round_trip_with_column_order() {
    let sql = "CREATE TABLE child (id INT PRIMARY KEY, b INT, \
        foreign key (b, a) references parent (y, x), a INT, \
        FOREIGN KEY (a) REFERENCES other (id));";
    let parsed = Parser::new(sql).item().unwrap();
    let SqlItem::Statement(Statement::CreateTable(query)) = &parsed else {
        panic!("expected a CREATE TABLE statement");
    };
    assert_eq!(query.foreign_keys.len(), 2);
    let key = &query.foreign_keys[0];
    assert_eq!(key.columns.0, ["b", "a"]);
    assert_eq!(key.parent_table, "parent");
    assert_eq!(key.parent_columns.0, ["y", "x"]);
    assert_eq!(Parser::new(&parsed.to_string()).item().unwrap(), parsed);
}

#[test]
fn foreign_keys_require_both_column_lists_and_do_not_accept_actions() {
    for key in [
        "FOREIGN KEY () REFERENCES p (id)",
        "FOREIGN KEY (id) REFERENCES p",
        "FOREIGN KEY (id) REFERENCES p ()",
        "FOREIGN KEY (id) REFERENCES p (id) ON DELETE CASCADE",
    ] {
        let sql = format!("CREATE TABLE child (id INT PRIMARY KEY, {key});");
        assert!(Parser::new(&sql).item().is_err(), "{sql}");
    }
}
