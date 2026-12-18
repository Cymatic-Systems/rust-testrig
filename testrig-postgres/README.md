One Postgres container, one database per test, built from a template that
holds your migrations (plain `.sql` files, run in file name order). Works with
any client through the database url. Needs Postgres 13 or newer.

```no_run
use testrig::acquire;
use testrig_postgres::Postgres;

# async fn demo() -> Result<(), Box<dyn std::error::Error>> {
let lease = acquire(Postgres::new("17-alpine").migrations("migrations")).await?;
let url = lease.url(); // postgres://postgres:postgres@host:port/<database>
# let _ = url;
# Ok(())
# }
```
