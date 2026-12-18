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

Helpers (`set_json`, `xadd`, `flush_slice`) and polling assertions
(`assert_key_exists`, `assert_key_absent`, `assert_key_expires_within`, `assert_stream_entry`):

```no_run
use serde_json::json;
use testrig::acquire;
use testrig_redis::{Redis, assert::assert_key_exists, set_json};

# async fn demo() -> Result<(), testrig::BoxError> {
let lease = acquire(Redis::new()).await?;
let key = lease.key("orders:1");
set_json(&lease, &key, &json!({"status": "placed"})).await?;
assert_key_exists(&lease, &key).await;
# Ok(())
# }
```
