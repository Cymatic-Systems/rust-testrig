//! Suite defaults: one place that says which containers the tests use.

use testrig_kafka::Kafka;
use testrig_postgres::Postgres;
use testrig_redis::Redis;

pub fn kafka() -> Kafka {
    Kafka::default()
}

pub fn db() -> Postgres {
    Postgres::new("17-alpine").migrations("./migrations")
}

pub fn cache() -> Redis {
    Redis::default()
}
