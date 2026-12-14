//! Spike 1: single-broker KRaft Kafka on testcontainers 0.29.2, advertised listener on mapped host port.
//! usage: kafka-listener-spike [script|fixed|module|module-jvm]   (default: script)
use std::{
    borrow::Cow,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use rdkafka::{
    ClientConfig, Message,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{Consumer, StreamConsumer},
    producer::{FutureProducer, FutureRecord},
};
use testcontainers::{
    ContainerAsync, Image, ImageExt,
    core::{ContainerPort, ContainerState, ExecCommand, WaitFor},
    runners::AsyncRunner,
};

const IMAGE: &str = "apache/kafka";
const TAG: &str = "4.0.0"; // pinned; never latest
const KAFKA_PORT: ContainerPort = ContainerPort::Tcp(9092);
const START_SCRIPT: &str = "/opt/kafka/testrig_start.sh";

/// Env shared by both approaches. Advertised listeners are added per approach.
fn base_env() -> Vec<(&'static str, String)> {
    vec![
        ("KAFKA_NODE_ID", "1".into()),
        ("CLUSTER_ID", "5L6g3nShT-eMCtK--X86sw".into()),
        ("KAFKA_PROCESS_ROLES", "broker,controller".into()),
        (
            "KAFKA_LISTENERS",
            "PLAINTEXT://0.0.0.0:9092,BROKER://0.0.0.0:9093,CONTROLLER://0.0.0.0:9094".into(),
        ),
        ("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER".into()),
        (
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
            "PLAINTEXT:PLAINTEXT,BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT".into(),
        ),
        ("KAFKA_INTER_BROKER_LISTENER_NAME", "BROKER".into()),
        ("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9094".into()),
        ("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1".into()),
        ("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1".into()),
        ("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1".into()),
        ("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0".into()),
    ]
}

/// Approach B1: container waits for a start script; after start we know the mapped port,
/// write the script with the advertised listener, and the waiting entrypoint runs it.
#[derive(Debug, Clone)]
struct KafkaScript;

impl Image for KafkaScript {
    fn name(&self) -> &str {
        IMAGE
    }
    fn image_selection(&self) -> testcontainers::core::ImageSelection {
        testcontainers::core::ImageSelection::from_tag(TAG)
    }
    fn ready_conditions(&self) -> Vec<WaitFor> {
        vec![] // real readiness is a metadata request from the host
    }
    fn entrypoint(&self) -> Option<&str> {
        Some("bash")
    }
    fn env_vars(
        &self,
    ) -> impl IntoIterator<Item = (impl Into<Cow<'_, str>>, impl Into<Cow<'_, str>>)> {
        base_env()
    }
    fn cmd(&self) -> impl IntoIterator<Item = impl Into<Cow<'_, str>>> {
        vec![
            "-c".to_string(),
            format!(
                "while [ ! -f {START_SCRIPT} ]; do sleep 0.1; done; chmod 755 {START_SCRIPT} && exec {START_SCRIPT}"
            ),
        ]
    }
    fn expose_ports(&self) -> &[ContainerPort] {
        &[KAFKA_PORT]
    }
    async fn exec_after_start_async(
        &self,
        cs: ContainerState,
    ) -> Result<Vec<ExecCommand>, testcontainers::TestcontainersError> {
        // 0.29: ContainerState::endpoint gives the resolved host IP + mapped port, so the
        // advertised host honours TESTCONTAINERS_HOST_OVERRIDE / remote docker.
        let endpoint = cs
            .endpoint(KAFKA_PORT)
            .await
            .map_err(testcontainers::TestcontainersError::other)?;
        let script = format!(
            "#!/usr/bin/env bash\nexport KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://{endpoint},BROKER://localhost:9093\nexec /etc/kafka/docker/run\n"
        );
        // write then rename so the waiter never sees a half-written file
        let cmd = format!(
            "printf '%s' '{script}' > {START_SCRIPT}.tmp && mv {START_SCRIPT}.tmp {START_SCRIPT}"
        );
        Ok(vec![ExecCommand::new([
            "sh".to_string(),
            "-c".to_string(),
            cmd,
        ])])
    }
}

struct Started {
    _container: Box<dyn std::any::Any>,
    bootstrap: String,
    t_mapped: Duration,
}

async fn start(mode: &str) -> Result<Started> {
    let t0 = Instant::now();
    match mode {
        "script" => {
            let c: ContainerAsync<KafkaScript> = KafkaScript.start().await?;
            let host = c.get_host().await?;
            let port = c.get_host_port_ipv4(KAFKA_PORT).await?;
            Ok(Started {
                _container: Box::new(c),
                bootstrap: format!("{host}:{port}"),
                t_mapped: t0.elapsed(),
            })
        }
        "fixed" => {
            // Approach B2: reserve a free host port, map it 1:1, advertise it statically. No script.
            // Probe 0.0.0.0 (docker publishes on 0.0.0.0 and ::), not 127.0.0.1.
            let port = std::net::TcpListener::bind("0.0.0.0:0")?
                .local_addr()?
                .port();
            // 0.29 has no public pre-start host lookup (Config::host_override is pub(crate)), so
            // resolve it ourselves: TESTCONTAINERS_HOST_OVERRIDE, else 127.0.0.1 (local docker).
            // The same string is advertised AND handed to clients as bootstrap.
            let host = std::env::var("TESTCONTAINERS_HOST_OVERRIDE")
                .ok()
                .filter(|h| !h.trim().is_empty())
                .unwrap_or_else(|| "127.0.0.1".to_string());
            let mut req = testcontainers::GenericImage::new(IMAGE, TAG)
                .with_exposed_port(KAFKA_PORT)
                .with_mapped_port(port, KAFKA_PORT)
                .with_env_var(
                    "KAFKA_ADVERTISED_LISTENERS",
                    format!("PLAINTEXT://{host}:{port},BROKER://localhost:9093"),
                );
            for (k, v) in base_env() {
                req = req.with_env_var(k, v);
            }
            let c = req.start().await?;
            let tc_host = c.get_host().await?;
            let mapped = c.get_host_port_ipv4(KAFKA_PORT).await?;
            println!("get_host()={tc_host} advertised_host={host} mapped={mapped} (fixed={port})");
            Ok(Started {
                _container: Box::new(c),
                bootstrap: format!("{host}:{port}"),
                t_mapped: t0.elapsed(),
            })
        }
        "module" | "module-jvm" => {
            // Approach A: testcontainers-modules 0.16 as-is (default image apache/kafka-native:3.8.0),
            // or with_jvm_image().with_tag(TAG) for the same apache/kafka:4.0.0 as b1/b2.
            use testcontainers_modules::kafka::apache::{KAFKA_PORT as MOD_PORT, Kafka};
            let c = if mode == "module" {
                Kafka::default().start().await?
            } else {
                Kafka::default()
                    .with_jvm_image()
                    .with_tag(TAG)
                    .start()
                    .await?
            };
            let host = c.get_host().await?;
            let port = c.get_host_port_ipv4(MOD_PORT).await?;
            Ok(Started {
                _container: Box::new(c),
                bootstrap: format!("{host}:{port}"),
                t_mapped: t0.elapsed(),
            })
        }
        other => bail!("unknown mode {other}"),
    }
}

fn cfg(bootstrap: &str) -> ClientConfig {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", bootstrap);
    c
}

async fn run_once(mode: &str, label: &str) -> Result<()> {
    let t0 = Instant::now();
    let started = start(mode).await.context("start container")?;
    let bootstrap = started.bootstrap.clone();
    println!(
        "[{label}] bootstrap={bootstrap} mapped_after={:?}",
        started.t_mapped
    );

    // readiness: metadata request from host
    let admin: AdminClient<DefaultClientContext> = cfg(&bootstrap).create()?;
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let r = admin.inner().fetch_metadata(None, Duration::from_secs(2));
        match r {
            Ok(m) if !m.brokers().is_empty() => {
                println!(
                    "[{label}] metadata ok: brokers={:?}",
                    m.brokers()
                        .iter()
                        .map(|b| format!("{}:{}", b.host(), b.port()))
                        .collect::<Vec<_>>()
                );
                break;
            }
            other if Instant::now() > deadline => bail!("metadata never ready: {:?}", other.err()),
            _ => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    let t_meta = t0.elapsed();

    let id = std::process::id();
    let topic = format!("t{id}.orders");
    let res = admin
        .create_topics(
            [&NewTopic::new(&topic, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await?;
    for r in res {
        r.map_err(|(t, e)| anyhow::anyhow!("create {t}: {e}"))?;
    }

    let producer: FutureProducer = cfg(&bootstrap)
        .set("message.timeout.ms", "10000")
        .create()?;
    producer
        .send(
            FutureRecord::to(&topic).key("order-42").payload("hello"),
            Duration::from_secs(10),
        )
        .await
        .map_err(|(e, _)| e)?;

    let consumer: StreamConsumer = cfg(&bootstrap)
        .set("group.id", format!("throwaway-{id}-{label}"))
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()?;
    consumer.subscribe(&[&topic])?;
    let msg = tokio::time::timeout(Duration::from_secs(30), consumer.recv()).await??;
    assert_eq!(msg.key(), Some(&b"order-42"[..]));
    assert_eq!(msg.payload(), Some(&b"hello"[..]));
    assert_eq!(msg.offset(), 0);
    let t_rt = t0.elapsed();

    println!(
        "[{label}] mode={mode} mapped={:?} metadata_ok={t_meta:?} roundtrip={t_rt:?}",
        started.t_mapped
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "script".into());
    run_once(&mode, "first").await?;
    run_once(&mode, "second").await?; // first container dropped (removed) by now
    Ok(())
}
