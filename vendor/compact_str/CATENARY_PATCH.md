# Local compact_str 0.10.0 patch

Source: https://github.com/ParkMyCar/compact_str/tree/v0.10.0/compact_str (upstream tree 9696af7f7a9451478766b19dedac7371594eee0d). The MIT license is retained.

Diesel 2.4.1 emits Rc/Arc AsExpression implementations for foreign_derive proxies. Those are illegal outside Diesel because Rc and Arc are non-fundamental foreign types. CompactString is defined in this crate, so derive AsExpression and FromSqlRow directly on the local struct instead. Preserve the existing Text ToSql and FromSql implementations. The package manifest readme path is adjusted for vendoring. Remove this override when upstream ships the fix.
