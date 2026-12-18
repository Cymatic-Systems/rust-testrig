One Redis container, one key prefix per test. Works with any client through the
connection url.

```no_run
use testrig::acquire;
use testrig_redis::Redis;

# async fn demo() -> Result<(), testrig::BoxError> {
let lease = acquire(Redis::new()).await?;
let url = lease.url(); // redis://host:port
let key = lease.key("orders:1"); // t<id>:orders:1, yours alone
# let _ = (url, key);
# Ok(())
# }
```
