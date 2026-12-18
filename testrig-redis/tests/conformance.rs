//! Conformance suite for testrig-redis.

use testrig_redis::Redis;

#[tokio::test(flavor = "multi_thread")]
async fn conforms() {
    testrig::conformance::run::<Redis>().await;
}
