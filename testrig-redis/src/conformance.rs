//! `testrig::conformance::Conformance` for Redis: values are string keys
//! `conformance:<value>` holding `<value>`.

use testrig::BoxError;
use testrig::conformance::Conformance;

use crate::component::SCAN_COUNT;
use crate::handle::connect;
use crate::helpers::bounded;
use crate::{Redis, RedisSlice};

impl Conformance for Redis {
    fn component() -> Self {
        Redis::new()
    }

    async fn write(slice: &RedisSlice, value: &str) -> Result<(), BoxError> {
        let url = slice.url();
        let key = slice.key(&format!("conformance:{value}"));
        bounded(async {
            let mut conn = connect(&url).await.map_err(|err| err.to_string())?;
            redis::cmd("SET")
                .arg(&key)
                .arg(value)
                .query_async::<()>(&mut conn)
                .await
                .map_err(|err| err.to_string())
        })
        .await
        .map_err(|text| format!("conformance write {key}: {text}").into())
    }

    async fn read(slice: &RedisSlice) -> Result<Vec<String>, BoxError> {
        let url = slice.url();
        let pattern = format!("{}*", slice.prefix);
        bounded(async {
            let mut conn = connect(&url).await.map_err(|err| err.to_string())?;
            let mut values = Vec::new();
            let mut cursor: u64 = 0;
            loop {
                let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                    .arg(cursor)
                    .arg("MATCH")
                    .arg(&pattern)
                    .arg("COUNT")
                    .arg(SCAN_COUNT)
                    .query_async(&mut conn)
                    .await
                    .map_err(|err| format!("cannot scan keys: {err}"))?;
                for key in keys {
                    let got: Option<Vec<u8>> = redis::cmd("GET")
                        .arg(&key)
                        .query_async(&mut conn)
                        .await
                        .map_err(|err| format!("cannot get {key}: {err}"))?;
                    if let Some(bytes) = got {
                        values.push(String::from_utf8_lossy(&bytes).into_owned());
                    }
                }
                if next == 0 {
                    return Ok(values);
                }
                cursor = next;
            }
        })
        .await
        .map_err(|text| format!("conformance read: {text}").into())
    }
}
