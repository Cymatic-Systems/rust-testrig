One Postgres container, one database per test, built from a template that
holds your migrations (plain `.sql` files, run in file name order). Works with
any client through the database url. Needs Postgres 13 or newer.

```no_run
use serde_json::json;
use testrig::acquire;
use testrig::assert::json_subset;
use testrig_postgres::Postgres;
use testrig_postgres::assert::{assert_row_count, assert_row_exists};

# async fn demo() -> Result<(), testrig::BoxError> {
let lease = acquire(Postgres::new("17-alpine").migrations("migrations")).await?;
let url = lease.url(); // postgres://postgres:postgres@host:port/<database>
# let _ = url;
testrig_postgres::execute(&lease, "INSERT INTO orders (status) VALUES ('placed')").await?;
assert_row_exists(&lease, "orders", json_subset(json!({"status": "placed"}))).await;
assert_row_count(&lease, "orders", 1).await;
# Ok(())
# }
```
