use compact_str::CompactString;
use diesel::expression::AsExpression;
use diesel::sql_types::{Nullable, Text};

fn assert_text<T: AsExpression<Text>>(_: T) {}
fn assert_nullable<T: AsExpression<Nullable<Text>>>(_: T) {}

#[test]
fn compact_string_supports_diesel_text_expressions() {
    let value = CompactString::new("route-123");
    assert_text(value.clone());
    assert_text(&value);
    assert_text(&&value);
    assert_nullable(value.clone());
    assert_nullable(&value);
    assert_nullable(Some(value));
}

#[test]
fn compact_string_supports_postgres_text_serialization() {
    fn assert_sql<
        T: diesel::serialize::ToSql<Text, diesel::pg::Pg>
            + diesel::deserialize::FromSql<Text, diesel::pg::Pg>,
    >() {
    }
    assert_sql::<CompactString>();
}
