//! Testcontainers adapter: [`StartContext::run`] starts or finds a container.

use std::collections::VecDeque;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{Seek, Write};
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

use testcontainers::bollard::Docker;
use testcontainers::bollard::errors::Error as BollardError;
use testcontainers::bollard::query_parameters::RemoveContainerOptionsBuilder;
use testcontainers::core::client::ClientError;
use testcontainers::core::error::{TestcontainersError, WaitContainerError};
use testcontainers::core::logs::LogFrame;
use testcontainers::core::{ContainerPort, PortMapping};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ContainerRequest, Image, ImageExt, ReuseDirective};
use tracing::{Instrument, info, info_span};

use crate::component::Scope;
use crate::{RigError, SliceId, StartContext};

/// Extra time a `Shared` start may wait for the cross-process lock, on top of
/// the start timeout, to cover an image pull by another process.
const PULL_ALLOWANCE: Duration = Duration::from_secs(600);
const LOCK_POLL: Duration = Duration::from_millis(100);
const TAIL_LINES: usize = 200;

/// Identifies this test run. Labels `Fresh` containers.
static SESSION: LazyLock<String> = LazyLock::new(|| {
    std::env::var("NEXTEST_RUN_ID").unwrap_or_else(|_| format!("p{}", SliceId::random()))
});

/// A container that is up and ready, with its host-side addresses.
#[derive(Clone, Debug)]
pub struct Running {
    id: String,
    image: String,
    host: String,
    /// TCP `(container port, host port)` pairs.
    ports: Vec<(u16, u16)>,
}

impl Running {
    /// Docker container id.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Image descriptor the container runs.
    #[must_use]
    pub fn image(&self) -> &str {
        &self.image
    }

    /// Host name or IP to reach the container on (no brackets for IPv6).
    #[must_use]
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Host port mapped to a TCP `container_port`.
    ///
    /// # Errors
    ///
    /// [`RigError::Config`] if the port was not exposed in the request.
    pub fn host_port(&self, container_port: u16) -> Result<u16, RigError> {
        self.ports
            .iter()
            .find(|(container, _)| *container == container_port)
            .map(|(_, host)| *host)
            .ok_or_else(|| {
                RigError::Config(format!(
                    "port {container_port}/tcp is not exposed by {}",
                    self.image
                ))
            })
    }

    /// `host:port` for a TCP `container_port`; IPv6 hosts are bracketed.
    ///
    /// # Errors
    ///
    /// Same as [`Running::host_port`].
    pub fn address(&self, container_port: u16) -> Result<String, RigError> {
        let port = self.host_port(container_port)?;
        if self.host.contains(':') {
            Ok(format!("[{}]:{port}", self.host))
        } else {
            Ok(format!("{}:{port}", self.host))
        }
    }
}

impl StartContext {
    /// Start the container for `request`, or for `Shared` find the one already
    /// running for this key, and wait until it is ready.
    ///
    /// Sets the start timeout and testrig labels on the request. `Shared`
    /// containers are named `testrig-<key>` and live past the process. `Fresh`
    /// containers are removed when the [`Lease`](crate::Lease) drops. Call at
    /// most once per start.
    ///
    /// Talks to Docker through `DOCKER_HOST` or the default socket only.
    /// `~/.testcontainers.properties` and `TESTCONTAINERS_*` settings do not
    /// apply to the `Shared` lookup of an existing container.
    ///
    /// # Errors
    ///
    /// [`RigError::DockerUnavailable`], [`RigError::ImagePull`],
    /// [`RigError::StartTimeout`] or [`RigError::Start`] when starting fails;
    /// [`RigError::Config`] if called twice.
    pub async fn run<I: Image + 'static>(
        &mut self,
        request: impl Into<ContainerRequest<I>> + Send,
    ) -> Result<Running, RigError> {
        if self.run_called {
            return Err(RigError::Config("ctx.run called twice".into()));
        }
        self.run_called = true;
        let key = self.key();
        let fresh = match self.scope() {
            Scope::Fresh => true,
            Scope::Shared => false,
        };
        let scope = if fresh { "fresh" } else { "shared" };
        let request = request
            .into()
            .with_startup_timeout(self.start_timeout())
            .with_label("testrig.scope", scope)
            .with_label("testrig.key", key.to_string());
        let image = request.descriptor();
        let tcp_ports = tcp_ports(&request);
        let span = info_span!("testrig.run", %key, scope, %image);
        if fresh {
            self.run_fresh(request, image, tcp_ports)
                .instrument(span)
                .await
        } else {
            self.run_shared(request, image, tcp_ports)
                .instrument(span)
                .await
        }
    }

    async fn run_fresh<I: Image + 'static>(
        &mut self,
        request: ContainerRequest<I>,
        image: String,
        tcp_ports: Vec<u16>,
    ) -> Result<Running, RigError> {
        let tail = Tail::default();
        let request = request
            .with_label("testrig.session", SESSION.as_str())
            .with_log_consumer(tail.consumer());
        let container = start(request, &image, &tail, self.start_timeout()).await?;
        let running = read_running(&container, &image, &tcp_ports, &tail).await?;
        info!(id = running.id(), "started fresh container");
        self.guard.fresh = Some(Box::new(container));
        Ok(running)
    }

    async fn run_shared<I: Image>(
        &mut self,
        request: ContainerRequest<I>,
        image: String,
        tcp_ports: Vec<u16>,
    ) -> Result<Running, RigError> {
        let key = self.key();
        let name = format!("testrig-{key}");
        let lock = Lock::acquire(
            key.to_string(),
            &image,
            self.start_timeout() + PULL_ALLOWANCE,
        )
        .instrument(info_span!("testrig.lock_wait", %key))
        .await?;
        let docker = Docker::connect_with_defaults()
            .map_err(|e| RigError::DockerUnavailable(Box::new(e)))?;
        let trusted = reconcile(&docker, &name, &lock.recorded_id(), &image).await?;

        let tail = Tail::default();
        let mut request = request
            .with_container_name(&name)
            .with_reuse(ReuseDirective::Always);
        if !trusted {
            request = request.with_log_consumer(tail.consumer());
        }
        let container = start(request, &image, &tail, self.start_timeout()).await?;
        let running = read_running(&container, &image, &tcp_ports, &tail).await?;
        lock.record(running.id(), &image)?;
        info!(id = running.id(), trusted, "shared container ready");
        // Shared containers are marked for reuse, so dropping does not remove.
        drop(container);
        drop(lock);
        Ok(running)
    }
}

fn tcp_ports<I: Image>(request: &ContainerRequest<I>) -> Vec<u16> {
    let mapped = request
        .ports()
        .into_iter()
        .flatten()
        .map(PortMapping::container_port);
    request
        .expose_ports()
        .iter()
        .copied()
        .chain(mapped)
        .filter_map(|port| match port {
            ContainerPort::Tcp(port) => Some(port),
            _ => None,
        })
        .collect()
}

async fn start<I: Image>(
    request: ContainerRequest<I>,
    image: &str,
    tail: &Tail,
    waited: Duration,
) -> Result<ContainerAsync<I>, RigError> {
    let started = Instant::now();
    match request.start().await {
        Ok(container) => Ok(container),
        Err(err) => {
            // Report the real wait for non-timeout errors, the limit for timeouts.
            let elapsed = started.elapsed().min(waited);
            Err(map_start_error(err, image, elapsed, tail.text()))
        }
    }
}

async fn read_running<I: Image>(
    container: &ContainerAsync<I>,
    image: &str,
    tcp_ports: &[u16],
    tail: &Tail,
) -> Result<Running, RigError> {
    let fail = |err: TestcontainersError| map_start_error(err, image, Duration::ZERO, tail.text());
    let host = container.get_host().await.map_err(fail)?.to_string();
    let host = host.trim_matches(['[', ']']).to_owned();
    let mut ports = Vec::new();
    for &port in tcp_ports {
        let host_port = container.get_host_port_ipv4(port).await.map_err(fail)?;
        ports.push((port, host_port));
    }
    Ok(Running {
        id: container.id().to_owned(),
        image: image.to_owned(),
        host,
        ports,
    })
}

/// Remove a same-named container unless it is the one we recorded and it runs.
/// Returns whether the existing container is trusted.
async fn reconcile(
    docker: &Docker,
    name: &str,
    recorded_id: &str,
    image: &str,
) -> Result<bool, RigError> {
    let existing = match docker.inspect_container(name, None).await {
        Ok(info) => info,
        Err(BollardError::DockerResponseServerError {
            status_code: 404, ..
        }) => return Ok(false),
        Err(err) => return Err(RigError::DockerUnavailable(Box::new(err))),
    };
    let is_running = existing.state.and_then(|state| state.running) == Some(true);
    let id_matches = existing.id.as_deref() == Some(recorded_id);
    if id_matches && is_running {
        return Ok(true);
    }
    info!(name, image, recorded_id, "replacing untrusted container");
    let options = RemoveContainerOptionsBuilder::default()
        .force(true)
        .v(true)
        .build();
    docker
        .remove_container(name, Some(options))
        .await
        .map_err(|err| RigError::DockerUnavailable(Box::new(err)))?;
    Ok(false)
}

/// Cross-process lock on `$TMPDIR/testrig/<key>.lock`. The file body is the
/// id of the container last started for the key. Released on drop.
struct Lock {
    file: File,
}

impl Lock {
    async fn acquire(key: String, image: &str, timeout: Duration) -> Result<Self, RigError> {
        let path = std::env::temp_dir()
            .join("testrig")
            .join(format!("{key}.lock"));
        let io_error = |err: std::io::Error| RigError::Start {
            image: image.to_owned(),
            log_tail: format!("lock file {}", path.display()),
            source: Box::new(err),
        };
        std::fs::create_dir_all(path.parent().unwrap_or(Path::new("."))).map_err(io_error)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(io_error)?;
        let started = Instant::now();
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(Self { file }),
                Err(TryLockError::Error(err)) => return Err(io_error(err)),
                Err(TryLockError::WouldBlock) => {}
            }
            if started.elapsed() >= timeout {
                return Err(RigError::StartTimeout {
                    image: image.to_owned(),
                    waited: started.elapsed(),
                    log_tail: format!("another process holds {}", path.display()),
                });
            }
            tokio::time::sleep(LOCK_POLL).await;
        }
    }

    fn recorded_id(&self) -> String {
        std::io::read_to_string(&self.file)
            .unwrap_or_default()
            .trim()
            .to_owned()
    }

    fn record(&self, id: &str, image: &str) -> Result<(), RigError> {
        let mut file = &self.file;
        let write = file
            .set_len(0)
            .and_then(|()| file.rewind())
            .and_then(|()| file.write_all(id.as_bytes()));
        write.map_err(|err| RigError::Start {
            image: image.to_owned(),
            log_tail: "could not record container id in lock file".into(),
            source: Box::new(err),
        })
    }
}

/// Last [`TAIL_LINES`] lines of container output. Start failures remove the
/// container, so logs must be captured while it runs.
#[derive(Clone, Default)]
struct Tail(Arc<Mutex<VecDeque<String>>>);

impl Tail {
    fn push(&self, bytes: &[u8]) {
        let text = String::from_utf8_lossy(bytes);
        let mut lines = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        for line in text.lines() {
            if lines.len() == TAIL_LINES {
                lines.pop_front();
            }
            lines.push_back(line.to_owned());
        }
    }

    fn text(&self) -> String {
        let lines = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        lines
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn consumer(&self) -> impl Fn(&LogFrame) + Send + Sync + 'static {
        let tail = self.clone();
        move |frame: &LogFrame| tail.push(frame.bytes())
    }
}

/// Turn a testcontainers start error into a [`RigError`].
pub(crate) fn map_start_error(
    err: TestcontainersError,
    image: &str,
    waited: Duration,
    log_tail: String,
) -> RigError {
    let image = image.to_owned();
    match err {
        TestcontainersError::WaitContainer(WaitContainerError::StartupTimeout) => {
            RigError::StartTimeout {
                image,
                waited,
                log_tail,
            }
        }
        TestcontainersError::Client(ClientError::PullImage { err, .. }) => RigError::ImagePull {
            image,
            source: Box::new(err),
        },
        TestcontainersError::Client(ClientError::Init(err)) => {
            RigError::DockerUnavailable(Box::new(err))
        }
        other => RigError::Start {
            image,
            log_tail,
            source: Box::new(other),
        },
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use super::*;

    fn running(host: &str) -> Running {
        Running {
            id: "abc".into(),
            image: "redis:7".into(),
            host: host.into(),
            ports: vec![(6379, 32768)],
        }
    }

    #[test]
    fn startup_timeout_maps_to_start_timeout() {
        let err = TestcontainersError::WaitContainer(WaitContainerError::StartupTimeout);
        let mapped = map_start_error(err, "img", Duration::from_secs(3), "tail".into());
        assert!(
            matches!(&mapped, RigError::StartTimeout { image, waited, log_tail }
                if image == "img" && *waited == Duration::from_secs(3) && log_tail == "tail"),
            "{mapped:?}"
        );
    }

    #[test]
    fn pull_failure_maps_to_image_pull() {
        let err = TestcontainersError::Client(ClientError::PullImage {
            descriptor: "img:1".into(),
            err: BollardError::DockerContainerWaitError {
                error: "nope".into(),
                code: 1,
            },
        });
        let mapped = map_start_error(err, "img:1", Duration::ZERO, String::new());
        assert!(
            matches!(&mapped, RigError::ImagePull { image, .. } if image == "img:1"),
            "{mapped:?}"
        );
    }

    #[test]
    fn client_init_maps_to_docker_unavailable() {
        let err = TestcontainersError::Client(ClientError::Init(BollardError::NoHomePathError));
        let mapped = map_start_error(err, "img", Duration::ZERO, String::new());
        assert!(
            matches!(mapped, RigError::DockerUnavailable(_)),
            "{mapped:?}"
        );
    }

    #[test]
    fn other_errors_map_to_start_with_tail_and_source() {
        let err = TestcontainersError::Other("boom".into());
        let mapped = map_start_error(err, "img", Duration::ZERO, "last words".into());
        assert!(
            matches!(&mapped, RigError::Start { log_tail, .. } if log_tail == "last words"),
            "{mapped:?}"
        );
        assert!(mapped.source().is_some());
    }

    #[test]
    fn tail_keeps_last_lines_and_splits_frames() {
        let tail = Tail::default();
        tail.push(b"a\nb\n");
        assert_eq!(tail.text(), "a\nb");
        for n in 0..TAIL_LINES {
            tail.push(format!("l{n}").as_bytes());
        }
        let text = tail.text();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), TAIL_LINES);
        assert_eq!(lines[0], "l0");
        assert_eq!(lines[TAIL_LINES - 1], format!("l{}", TAIL_LINES - 1));
    }

    #[tokio::test]
    async fn second_run_call_is_config_error() {
        use testcontainers::GenericImage;

        let key = crate::ComponentKey::new("twice");
        let mut ctx = StartContext::new(Scope::Shared, key, Duration::from_secs(1));
        ctx.run_called = true;
        let err = ctx
            .run(GenericImage::new("never", "used"))
            .await
            .unwrap_err();
        assert!(matches!(err, RigError::Config(_)), "{err:?}");
    }

    #[test]
    fn address_formats_v4_and_v6() {
        assert_eq!(
            running("127.0.0.1").address(6379).unwrap(),
            "127.0.0.1:32768"
        );
        assert_eq!(running("::1").address(6379).unwrap(), "[::1]:32768");
    }

    #[test]
    fn unexposed_port_is_config_error() {
        let err = running("localhost").address(1234).unwrap_err();
        assert!(matches!(err, RigError::Config(_)), "{err:?}");
    }
}
