One Kafka broker (`KRaft`, no `ZooKeeper`), one topic prefix per test. Works with
any client through the bootstrap servers. Passes `testrig::conformance::run`.

```no_run
use testrig::acquire;
use testrig_kafka::Kafka;

# async fn demo() -> Result<(), testrig::BoxError> {
let lease = acquire(Kafka::new()).await?;
let bootstrap = lease.bootstrap_servers(); // host:port
let topic = lease.topic("orders"); // t<id>.orders, yours alone
# let _ = (bootstrap, topic);
# Ok(())
# }
```
