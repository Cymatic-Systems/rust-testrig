//! Shared helpers for the redis integration tests.
#![allow(dead_code, reason = "each test binary uses a subset of these helpers")]

use std::collections::HashMap;

use redis::AsyncCommands;
use testrig::testcontainers::bollard::{
    Docker,
    query_parameters::{ListContainersOptionsBuilder, RemoveContainerOptionsBuilder},
};

pub(crate) fn docker() -> Docker {
    Docker::connect_with_defaults().expect("connect to docker")
}

pub(crate) async fn conn(url: &str) -> redis::aio::MultiplexedConnection {
    redis::Client::open(url)
        .expect("open redis client")
        .get_multiplexed_async_connection()
        .await
        .expect("connect to redis")
}

pub(crate) async fn set(url: &str, key: &str, value: &str) {
    let mut c = conn(url).await;
    let () = c.set(key, value).await.expect("SET");
}

pub(crate) async fn get(url: &str, key: &str) -> Option<String> {
    let mut c = conn(url).await;
    c.get(key).await.expect("GET")
}

/// Set `count` keys `{prefix}bulk:{i}` in one pipeline.
pub(crate) async fn set_many(url: &str, prefix: &str, count: usize) {
    let mut pipe = redis::pipe();
    for i in 0..count {
        pipe.set(format!("{prefix}bulk:{i}"), "v").ignore();
    }
    let mut c = conn(url).await;
    let () = pipe.query_async(&mut c).await.expect("pipeline SET");
}

/// All keys matching `pattern`, collected over full SCAN iteration.
pub(crate) async fn scan_keys(url: &str, pattern: &str) -> Vec<String> {
    let mut c = conn(url).await;
    let mut iter = c.scan_match::<_, String>(pattern).await.expect("SCAN");
    let mut keys = Vec::new();
    while let Some(k) = iter.next_item().await {
        keys.push(k.expect("scan item"));
    }
    keys
}

/// Shared containers only: a concurrent `acquire_fresh` test with the same key
/// must not count as a second shared container.
pub(crate) async fn ids_for_key(docker: &Docker, key: &str) -> Vec<String> {
    let labels = vec![
        format!("testrig.key={key}"),
        "testrig.scope=shared".to_owned(),
    ];
    let filters = HashMap::from([("label".to_owned(), labels)]);
    let options = ListContainersOptionsBuilder::new()
        .all(true)
        .filters(&filters)
        .build();
    docker
        .list_containers(Some(options))
        .await
        .expect("list containers")
        .into_iter()
        .filter_map(|c| c.id)
        .collect()
}

/// Force-remove the container that publishes the host port found in `url`.
pub(crate) async fn remove_container_serving(docker: &Docker, url: &str) {
    let port: u16 = url
        .rsplit_once(':')
        .and_then(|(_, p)| p.trim_end_matches('/').parse().ok())
        .expect("host port in url");
    let options = ListContainersOptionsBuilder::new().all(true).build();
    let id = docker
        .list_containers(Some(options))
        .await
        .expect("list containers")
        .into_iter()
        .find(|c| {
            c.ports
                .iter()
                .flatten()
                .any(|p| p.public_port == Some(port))
        })
        .and_then(|c| c.id)
        .expect("container publishing the url port");
    let options = RemoveContainerOptionsBuilder::new().force(true).build();
    docker
        .remove_container(&id, Some(options))
        .await
        .expect("remove container");
}

/// `EXPIRE key secs`.
pub(crate) async fn expire(url: &str, key: &str, secs: i64) {
    let mut c = conn(url).await;
    let _: bool = c.expire(key, secs).await.expect("EXPIRE");
}

/// `HSET key field value`.
pub(crate) async fn hset(url: &str, key: &str, field: &str, value: &str) {
    let mut c = conn(url).await;
    let _: i64 = c.hset(key, field, value).await.expect("HSET");
}

/// `XADD stream * field value ...` with raw string fields.
pub(crate) async fn xadd_raw(url: &str, stream: &str, fields: &[(&str, &str)]) {
    let mut cmd = redis::cmd("XADD");
    cmd.arg(stream).arg("*");
    for (f, v) in fields {
        cmd.arg(f).arg(v);
    }
    let _: String = cmd.query_async(&mut conn(url).await).await.expect("XADD");
}

/// `SET key <bytes>`, for values that are not UTF-8.
pub(crate) async fn set_bytes(url: &str, key: &str, value: &[u8]) {
    let mut c = conn(url).await;
    let () = redis::cmd("SET")
        .arg(key)
        .arg(value)
        .query_async(&mut c)
        .await
        .expect("SET bytes");
}

/// `XADD stream * field <bytes>`, for values that are not UTF-8.
pub(crate) async fn xadd_bytes(url: &str, stream: &str, field: &str, value: &[u8]) {
    let mut c = conn(url).await;
    let _: String = redis::cmd("XADD")
        .arg(stream)
        .arg("*")
        .arg(field)
        .arg(value)
        .query_async(&mut c)
        .await
        .expect("XADD bytes");
}

/// One connection and PING, so a later assertion does not pay connect time.
pub(crate) async fn warm(url: &str) {
    let mut c = conn(url).await;
    let _: String = redis::cmd("PING").query_async(&mut c).await.expect("PING");
}

pub(crate) async fn del(url: &str, key: &str) {
    let mut conn = conn(url).await;
    let _: i64 = redis::cmd("DEL")
        .arg(key)
        .query_async(&mut conn)
        .await
        .unwrap();
}
