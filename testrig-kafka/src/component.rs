//! The [`Kafka`] component.

use std::borrow::Cow;
use std::future::Future;
use std::time::Duration;

use rdkafka::admin::{AdminClient, AdminOptions};
use rdkafka::client::DefaultClientContext;
use rdkafka::metadata::MetadataTopic;
use rdkafka::types::RDKafkaErrorCode;
use testrig::assert::{Observed, Probe, Timeout, eventually};
use testrig::testcontainers::core::{
    ContainerPort, ContainerState, ExecCommand, ImageSelection, WaitFor,
};
use testrig::testcontainers::{Image, TestcontainersError};
use testrig::{Component, ComponentKey, RigError, SliceId, StartContext};

use crate::handle::{KafkaHandle, KafkaSlice, client_config};

const KAFKA_PORT: ContainerPort = ContainerPort::Tcp(9092);
const START_SCRIPT: &str = "/tmp/testrig-start.sh";
const READY_LINE: &str = "Kafka Server started";
const DEFAULT_TAG: &str = "4.1.1";
const DEFAULT_REPOSITORY: &str = "apache/kafka";
/// Longest one metadata attempt may take; `eventually` only checks its
/// deadline between attempts.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(5);
/// Longest a release may take, topic listing and deleting together.
const RELEASE_TIMEOUT: Duration = Duration::from_secs(15);

/// Kafka component: one `KRaft` broker of an `apache/kafka` image tag.
#[derive(Clone, Debug)]
pub struct Kafka {
    repository: String,
    tag: String,
}

impl Default for Kafka {
    fn default() -> Self {
        Self::new()
    }
}

impl Kafka {
    /// Use the `apache/kafka` image, tag `4.1.1`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            repository: DEFAULT_REPOSITORY.into(),
            tag: DEFAULT_TAG.into(),
        }
    }

    /// Change the image tag.
    #[must_use]
    pub fn image(mut self, tag: impl Into<String>) -> Self {
        self.tag = tag.into();
        self
    }

    /// Use another image repository than `apache/kafka`. It must behave like
    /// the official image: `bash`, the `KAFKA_*` variables,
    /// `/etc/kafka/docker/run`, port 9092 and the `Kafka Server started` log line.
    #[must_use]
    pub fn repository(mut self, repository: impl Into<String>) -> Self {
        self.repository = repository.into();
        self
    }
}

const ENV: [(&str, &str); 13] = [
    ("KAFKA_NODE_ID", "1"),
    ("CLUSTER_ID", "5L6g3nShT-eMCtK--X86sw"),
    ("KAFKA_PROCESS_ROLES", "broker,controller"),
    (
        "KAFKA_LISTENERS",
        "HOST://:9092,BROKER://localhost:9093,CONTROLLER://localhost:9094",
    ),
    (
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
        "HOST:PLAINTEXT,BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT",
    ),
    ("KAFKA_INTER_BROKER_LISTENER_NAME", "BROKER"),
    ("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER"),
    ("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9094"),
    ("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1"),
    ("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1"),
    ("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1"),
    ("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0"),
    ("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m"),
];

/// The container image. The broker must advertise the host-mapped port, which
/// is only known once the container runs. So the container waits for a start
/// script, and `exec_after_start` writes it with the right address.
#[derive(Debug)]
struct KafkaImage {
    repository: String,
    tag: String,
}

impl KafkaImage {
    fn new(kafka: &Kafka) -> Self {
        Self {
            repository: kafka.repository.clone(),
            tag: kafka.tag.clone(),
        }
    }
}

impl Image for KafkaImage {
    fn name(&self) -> &str {
        &self.repository
    }

    fn image_selection(&self) -> ImageSelection {
        ImageSelection::from_tag(&self.tag)
    }

    /// None here: the wait happens in the exec of `exec_after_start`,
    /// because the broker only starts after that exec wrote the start script.
    fn ready_conditions(&self) -> Vec<WaitFor> {
        vec![]
    }

    fn entrypoint(&self) -> Option<&str> {
        Some("bash")
    }

    fn env_vars(
        &self,
    ) -> impl IntoIterator<Item = (impl Into<Cow<'_, str>>, impl Into<Cow<'_, str>>)> {
        ENV
    }

    fn cmd(&self) -> impl IntoIterator<Item = impl Into<Cow<'_, str>>> {
        [
            "-c".to_string(),
            format!("while [ ! -f {START_SCRIPT} ]; do sleep 0.1; done; exec bash {START_SCRIPT}"),
        ]
    }

    fn expose_ports(&self) -> &[ContainerPort] {
        &[KAFKA_PORT]
    }

    fn exec_after_start(
        &self,
        cs: ContainerState,
    ) -> Result<Vec<ExecCommand>, TestcontainersError> {
        let port = cs
            .host_port_ipv4(KAFKA_PORT)
            .map_err(TestcontainersError::other)?;
        let script = start_script(&cs.host().to_string(), port);
        // Write to a temp name, then rename: the wait loop never sees half a file.
        let write = [
            "sh",
            "-c",
            r#"printf '%s' "$1" > "$2.tmp" && mv "$2.tmp" "$2""#,
            "testrig-start",
            &script,
            START_SCRIPT,
        ];
        let ready = vec![WaitFor::message_on_stdout(READY_LINE)];
        Ok(vec![
            ExecCommand::new(write).with_container_ready_conditions(ready),
        ])
    }
}

/// `host` without brackets, then with brackets when it is an IPv6 address.
fn bracketed(host: &str) -> String {
    let host = host.trim_matches(['[', ']']);
    if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_string()
    }
}

/// Script that starts the broker advertising `host:port` to clients outside
/// the container.
fn start_script(host: &str, port: u16) -> String {
    // Same form as `Running::address`. A quote in the host would end the
    // shell string, so it is escaped.
    let host = bracketed(host).replace('\'', "'\\''");
    format!(
        "export KAFKA_ADVERTISED_LISTENERS='HOST://{host}:{port},BROKER://localhost:9093'\n\
         exec /etc/kafka/docker/run\n"
    )
}

impl Component for Kafka {
    type Handle = KafkaHandle;
    type Slice = KafkaSlice;

    fn key(&self) -> ComponentKey {
        ComponentKey::new("kafka")
            .field("repository", &self.repository)
            .field("image", &self.tag)
    }

    async fn start(&self, ctx: &mut StartContext) -> Result<KafkaHandle, RigError> {
        let running = ctx.run(KafkaImage::new(self)).await?;
        let handle = KafkaHandle {
            bootstrap: running.address(9092)?,
        };
        let image = running.image().to_string();
        let log_tail = format!("(see docker logs {})", running.id());
        let budget = ctx.start_timeout();
        let bootstrap = handle.bootstrap.clone();
        let start_err = |text: String| RigError::Start {
            image: image.clone(),
            log_tail: log_tail.clone(),
            source: text.into(),
        };
        // The log line says the broker started; make sure a client gets answers
        // through the mapped port too. Failure is a `Start` error, like the
        // postgres wait.
        let brokers = retry(budget, "kafka not answering metadata requests", || {
            let bootstrap = bootstrap.clone();
            async move {
                let (_, brokers) = fetch_metadata(bootstrap, Duration::from_secs(3)).await?;
                Ok(brokers)
            }
        })
        .await
        .map_err(&start_err)?;
        // A restarted container keeps its id but may get another host port,
        // while the start script keeps advertising the old one.
        if !brokers.contains(&bootstrap) {
            return Err(start_err(format!(
                "broker advertises {brokers:?} but the container is reachable at {bootstrap}; \
                 the shared container was probably restarted, remove it: docker rm -f {}",
                running.id()
            )));
        }
        Ok(handle)
    }

    #[allow(clippy::unused_async_trait_impl, reason = "the trait method is async")]
    async fn slice(&self, handle: &KafkaHandle, id: &SliceId) -> Result<KafkaSlice, RigError> {
        Ok(KafkaSlice {
            bootstrap: handle.bootstrap.clone(),
            prefix: format!("t{id}."),
        })
    }

    async fn release(&self, slice: KafkaSlice) -> Result<(), RigError> {
        // The admin client joins its poll thread on drop, so it lives and dies
        // on a blocking thread, also when the timeout below gives up on it.
        let runtime = tokio::runtime::Handle::current();
        let work = tokio::task::spawn_blocking(move || {
            delete_prefixed(&runtime, &slice.bootstrap, &slice.prefix)
        });
        let outcome = tokio::time::timeout(RELEASE_TIMEOUT, work).await;
        outcome
            .unwrap_or_else(|_| Ok(Err("timed out deleting topics".to_string())))
            .unwrap_or_else(|err| Err(format!("delete task failed: {err}")))
            .map_err(|text| RigError::Slice(text.into()))
    }
}

/// Run `attempt` until it succeeds or `within` passes; each try is cut off
/// after [`ATTEMPT_TIMEOUT`]. The error says `what` and the last failure.
async fn retry<T, F, Fut>(within: Duration, what: &str, mut attempt: F) -> Result<T, String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, String>>,
{
    let outcome = eventually(within, || {
        let attempt = attempt();
        async move {
            let result = tokio::time::timeout(ATTEMPT_TIMEOUT, attempt).await;
            match result.unwrap_or_else(|_| Err("attempt timed out".to_string())) {
                Ok(value) => Probe::Pass(value),
                Err(text) => {
                    let mut observed = Observed::default();
                    observed.push(text);
                    Probe::Fail(observed)
                }
            }
        }
    })
    .await;
    outcome.map_err(|Timeout { waited, observed }| {
        let last = observed.items().last().map_or("", String::as_str);
        format!("{what} after {waited:?}: {last}")
    })
}

fn admin_client(bootstrap: &str) -> Result<AdminClient<DefaultClientContext>, String> {
    client_config(bootstrap)
        .create()
        .map_err(|err| format!("cannot create kafka admin client: {err}"))
}

/// Topic names and broker addresses (`host:port`, IPv6 bracketed) from a
/// metadata request. Blocking, so it runs off the runtime.
async fn fetch_metadata(
    bootstrap: String,
    wait: Duration,
) -> Result<(Vec<String>, Vec<String>), String> {
    let work = tokio::task::spawn_blocking(move || {
        let admin = admin_client(&bootstrap)?;
        let metadata = admin
            .inner()
            .fetch_metadata(None, wait)
            .map_err(|err| format!("metadata request failed: {err}"))?;
        let topics = metadata.topics().iter().map(|t| t.name().to_string());
        let brokers = metadata
            .brokers()
            .iter()
            .map(|b| format!("{}:{}", bracketed(b.host()), b.port()));
        Ok((topics.collect(), brokers.collect()))
    });
    work.await
        .map_err(|err| format!("metadata task failed: {err}"))?
}

/// Delete every topic whose name starts with `prefix`. No such topic is fine.
/// Blocks; call from a blocking thread, `runtime` drives the delete request.
fn delete_prefixed(
    runtime: &tokio::runtime::Handle,
    bootstrap: &str,
    prefix: &str,
) -> Result<(), String> {
    let admin = admin_client(bootstrap)?;
    let metadata = admin
        .inner()
        .fetch_metadata(None, Duration::from_secs(5))
        .map_err(|err| format!("metadata request failed: {err}"))?;
    let topics: Vec<&str> = metadata
        .topics()
        .iter()
        .map(MetadataTopic::name)
        .filter(|name| name.starts_with(prefix))
        .collect();
    if topics.is_empty() {
        return Ok(());
    }
    let options = AdminOptions::new().request_timeout(Some(Duration::from_secs(5)));
    let results = runtime
        .block_on(admin.delete_topics(&topics, &options))
        .map_err(|err| format!("delete topics request failed: {err}"))?;
    let failures: Vec<String> = results
        .into_iter()
        .filter_map(Result::err)
        .filter(|(_, code)| *code != RDKafkaErrorCode::UnknownTopicOrPartition)
        .map(|(topic, code)| format!("{topic}: {code}"))
        .collect();
    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!("cannot delete topics: {}", failures.join(", ")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_script_advertises_host_and_port() {
        let script = start_script("localhost", 32768);
        assert_eq!(
            script,
            "export KAFKA_ADVERTISED_LISTENERS='HOST://localhost:32768,BROKER://localhost:9093'\n\
             exec /etc/kafka/docker/run\n"
        );
    }

    #[test]
    fn start_script_escapes_quote_in_host() {
        assert!(start_script("a'b", 1).contains("HOST://a'\\''b:1,"));
    }

    #[test]
    fn start_script_brackets_ipv6_host() {
        assert!(start_script("::1", 1).contains("HOST://[::1]:1,"));
        assert!(start_script("[::1]", 1).contains("HOST://[::1]:1,"));
    }
}
