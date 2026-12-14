# Spike 1: Kafka (KRaft) on testcontainers 0.29.2, advertised listener on mapped port

Result: works with all three approaches. A host-side rdkafka producer + consumer exchange a record
(key `order-42`, offset 0) on a single-broker KRaft container; readiness = successful `fetch_metadata` from the host.

Run: `cd spikes/kafka-listener && nix develop ../.. -c cargo run -q [script|fixed|module|module-jvm]`
(each run starts two containers one after the other and prints timings for both).

History: first written against testcontainers 0.28.0 (where no `testcontainers-modules` release matched);
person then decided to move to `=0.29.2`, so the spike was bumped and re-measured. Numbers below are 0.29.2 unless noted.

## Setup

- Image (b1/b2/`module-jvm`): `apache/kafka:4.0.0` (JVM, official). Pinned in `src/main.rs`.
  `module` mode uses the module's own default `apache/kafka-native:3.8.0` (GraalVM native).
- `testcontainers = "=0.29.2"`, `testcontainers-modules = "=0.16.0"` (feature `kafka`), `rdkafka 0.40`
  (`cmake-build`, `tokio`), tokio 1, anyhow. Edition 2024. Spike builds fine on 0.29 (MSRV 1.89; toolchain is newer).
- Spike is its own package with an empty `[workspace]` and own `Cargo.lock`; root `Cargo.toml` has
  `exclude = ["spikes"]`; `.gitignore` has `/spikes/*/target`.
- Env (b1/b2): `KAFKA_NODE_ID=1`, `CLUSTER_ID`, `KAFKA_PROCESS_ROLES=broker,controller`,
  `KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,BROKER://0.0.0.0:9093,CONTROLLER://0.0.0.0:9094`,
  `KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER`, protocol map all PLAINTEXT,
  `KAFKA_INTER_BROKER_LISTENER_NAME=BROKER`, `KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9094`,
  offsets/transaction-log RF=1, min ISR=1, `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0`.
- `KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://<host>:<mapped>,BROKER://localhost:9093`: host clients use PLAINTEXT on the
  mapped port; broker-internal traffic uses BROKER and never leaves the container.

## 0.28 → 0.29 migration cost for this spike

One change: custom `Image::tag()` became `image_selection()` (`ImageSelection::from_tag(TAG)`). b1 also moved to
`exec_after_start_async` to use the new `ContainerState::endpoint()`. `GenericImage`/`ImageExt`/`AsyncRunner`
calls used by b2 compiled unchanged. No networks are used here, so the network-attachment changes do not touch Kafka.
0.29 also: failed/timed-out starts remove the container (default remove behaviour), `org.testcontainers=true`
label on new containers, `TESTCONTAINERS_HOST_OVERRIDE` changes what `get_host()` returns.

## Approaches

| | approach | result |
| --- | --- | --- |
| a | `testcontainers_modules::kafka::apache::Kafka` (modules 0.16.0, core 0.29.2) | **works as-is** (`module`), and with `.with_jvm_image().with_tag("4.0.0")` (`module-jvm`). Advertises the mapped port for host clients correctly (`brokers=127.0.0.1:<mapped>`). Internally it is b1 (bash wait loop + script written in `exec_after_start_async`), using `cs.endpoint(KAFKA_PORT)` for the advertised address, and **waits for the log line "Kafka Server started"** in `start()`, so `fetch_metadata` succeeds immediately after. Defaults: `apache/kafka-native:3.8.0`, broker id/cluster id fixed. (On 0.28 it was unusable: 0.14 → core 0.26, 0.15 → 0.27, 0.16 → 0.29.2.) |
| b1 | own `Image` impl: `bash -c 'wait for script; exec script'`; `exec_after_start_async` writes the script with `cs.endpoint()` | works. ~40 lines of custom `Image`. Not better than (a), which is the same thing maintained upstream. |
| b2 | `GenericImage` + pick free host port first, `with_mapped_port(p, 9092)`, advertise `<host>:p` via env | works. Plain `GenericImage`, no script, no log wait. |

### Which for testrig-kafka?

Both (a) and b2 work; they trade off differently:

- (a) is the least code (one line) and gets maintained fixes; native image gives the fastest start (see timings).
  Weaknesses: port is Docker-assigned and baked into a script inside the container → breaks on `docker restart`
  (port changes, script stale); `start()` waits on a log line (we still add our own metadata check); less control over
  env (replication factors, listeners, extra topics settings) and image pin.
- b2 gives full control of env/image/listeners, restart-stable endpoint (as long as the port is still free, see below),
  and the endpoint is derivable from container config for reuse. Weaknesses: port race, and we must resolve the advertised host ourselves.

Recommendation: **start with (a) for the 0.1 default if reuse-across-restart is not required, because it is the simplest;
use b2 if testrig-kafka needs to control env/image or survive container restart under `Shared` reuse.** Given the design
(shared containers that outlive a test process, restart under reuse in the conformance suite), b2 remains the better fit;
(a) is a fine fallback and good cross-check. This is a judgement call, flagged as an open question.

## Timings (this host, docker 29.4.1, warm = image cached)

"mapped" = `start()` returned. "metadata" = first successful `fetch_metadata`. "roundtrip" = after create topic, produce,
consumer group join, recv. All measured from just before `start()`. Compare the **metadata ok** column across
approaches: (a) already waited for the log line inside `start()`, b1/b2 do not.

0.29.2:

| run | image | mapped | metadata ok | record round-trip |
| --- | --- | --- | --- | --- |
| b1 warm, first / second | kafka:4.0.0 cached | 0.18 / 0.14 s | 2.39 / 2.30 s | 5.60 / 5.51 s |
| b2 warm, first / second | kafka:4.0.0 cached | 0.87 (first run after build; one-off) / 0.15 s | 3.19 / 2.30 s | 6.40 / 5.52 s |
| (a) `module` cold, first (pull of kafka-native:3.8.0) | not cached | 4.35 s | 4.40 s | 10.54 s |
| (a) `module` cold, second container | cached | 0.75 s | 0.81 s | 6.95 s |
| (a) `module` warm, first / second | kafka-native cached | 0.67 / 0.81 s | 0.67 / 0.86 s | 6.82 / 6.99 s |
| (a) `module-jvm` warm, first / second | kafka:4.0.0 cached | 2.61 / 2.28 s | 2.67 / 2.34 s | 8.87 / 8.54 s |

0.28.0 (earlier run, for the record): b1 cold 9.21 / 11.42 / 14.62 s; b2 cold 6.18 / 8.28 / 11.50 s; b1/b2 warm
0.15-0.18 / 2.26-2.39 / 5.49-5.61 s.

- Pull is ~4-9 s here (fast network); on slow CI it dominates → pre-pull the image.
- Warm JVM broker readiness is ~2.3 s (JVM + KRaft format); the native image reaches readiness in ~0.7-0.8 s.
- Roundtrip after metadata: ~3.2 s with the JVM image, ~6 s with the native image in this test. Most of it is topic
  create + consumer group join/rebalance (`subscribe()`); native seems slower at that, not investigated. For the real
  assert helper, use `assign()` at offset 0 on the single partition: no group join. Not measured.
- (a) `module-jvm` adds ~0.3 s over b2 for `start()`'s log-line wait plus polling (module's wait → ready, then metadata).
- Single runs each, no statistics; treat ±0.3 s as noise.

## rdkafka build

- `cmake-build` feature; needs `cmake` and a C/C++ toolchain on PATH (provided by the nix shell here). cmake 4.5
  built librdkafka fine; `CMAKE_POLICY_VERSION_MINIMUM` was NOT needed.
- Clean spike build (all deps incl. testcontainers 0.28): ~30 s wall, ~4.5 min CPU on a many-core machine.
  Rebuilding only `rdkafka-sys` after `cargo clean -p rdkafka-sys`: ~16 s wall, ~1m50 user CPU. Expect much slower on
  2-core CI. rdkafka default features were disabled (no ssl/zstd/libz); enable what users need.
- No build.rs workarounds.

## Gotchas

- **Advertised host must be resolved first and used consistently.** The broker tells every client to reconnect to the
  advertised address after bootstrap, so the same host string must be (1) advertised, (2) given to clients as
  `bootstrap.servers`. `127.0.0.1` is wrong on a remote docker host too (`DOCKER_HOST=tcp://...`), not just a style issue.
  Sources, in order: `TESTCONTAINERS_HOST_OVERRIDE` (0.29 applies it to `get_host()`), else the docker host's hostname
  (testcontainers' own logic: `get_host()` returned `localhost` here), else loopback.
  - Approaches with a post-start hook (a, b1) get the resolved address from `ContainerState::endpoint(port)` (host IP + mapped port).
  - b2 needs the host **before** `start()`. 0.29 offers no public pre-start lookup (`Config::host_override()` /
    `docker_hostname()` are `pub(crate)`). The spike reads `TESTCONTAINERS_HOST_OVERRIDE` itself, falls back to
    `127.0.0.1`, uses that string for both advertised and bootstrap, and prints `get_host()` for comparison. A real
    crate would re-implement the DOCKER_HOST→host rule or ask upstream for a public accessor. Remote docker is untested.
  - This spike's clients get `127.0.0.1:<port>` as bootstrap in b2, `localhost:<port>` in a/b1; metadata shows
    brokers advertised as `127.0.0.1:<port>` in all cases.
- Apache image 4.x uses `KAFKA_NODE_ID` and `CLUSTER_ID`; the image's `/etc/kafka/docker/run` turns `KAFKA_*` env
  into server.properties.
- `BROKER` advertised as `localhost:9093` is only for in-container traffic. A client on a docker network would need a
  third listener; out of scope for 0.1.
- b1/(a) script: write via tmp + `mv` (b1 does) so the waiter never runs a half-written file. Module's script does
  not `exec` kafka, b1's does (SIGTERM reaches the JVM as PID 1's replacement); not tested for stop behaviour.
- With empty `ready_conditions` (b1/b2), `start()` returns before the broker listens; the metadata loop is the only gate.
- Containers are removed on drop (default); `docker ps` was empty after every run (7 old Exited containers from months ago are not ours).
- Consumer needs `auto.offset.reset=earliest` + fresh `group.id` to read offset 0 on the first poll.

## Fixed-port race (b2): what is and is not known

Not exercised in this spike; the following is reasoning plus the 0.29 migration guide.

- Pick a port by binding `0.0.0.0:0` (not `127.0.0.1:0`): Docker publishes on `0.0.0.0` and `::`, so a 127.0.0.1
  probe can return a port that is free on loopback but taken on the wildcard address. (Spike fixed to `0.0.0.0:0`.)
  Still racy: probe, drop, then Docker binds, and any other process can take the port in between.
- Failure mode: Docker reports "port is already allocated"/bind error at start, after the container is created. On 0.28
  that leaves a created container behind unless removed. 0.29 removes a non-reusable container created by a failed or
  timed-out `start()` (migration guide, "Failed starts are cleaned up"); reusable containers may remain after a
  readiness failure. We did not verify this against a real port clash, so the retry should still check for and remove a leftover container.
- Retry design: bounded (~5 attempts) with jitter, a new random port each time, only on port/bind errors (match on the
  error text/variant; do not retry image-pull or config errors).
- An in-process port allocator does not help: nextest runs each test in its own process. Only a cross-process lock
  around "pick port + start container" removes the race, which ties directly to Spike 2 (shared-container creation lock).
  With a Docker-name lock for `Shared` containers only one process creates, so the race mostly disappears there.
- (a) and b1 avoid the race entirely (Docker assigns the port).

## Restart behaviour

- (a)/b1: Docker assigns a new host port on `docker restart`; the advertised address in the in-container script is stale
  → clients get redirected to a dead port. Do not rely on restart.
- b2: the fixed port is part of the container's config, so a restart reuses the same host port **only if that port is
  still free**. After a stop, another process (or a later test run's container) can take it, and the restart then fails
  with a bind error. Under `Shared` reuse, a stopped container needs a check-and-recreate path, not just "start it again".
  Not exercised.

## Recommendations for `testrig-kafka` `Component::start()`

1. Resolve the host first (override env → docker host → loopback), choose the port (b2) or use the module/b1 hook (a),
   and advertise that same host string; hand the same string to clients.
2. Pinned image tag from config / `ImageExt` override; no log-based `WaitFor` of our own.
3. Readiness = `fetch_metadata` loop from the host with a total timeout from `ctx`; on timeout include the last
   error and the container log tail in the failure message.
4. `topic("orders")` → `t<slice>.orders`, created with 1 partition via `AdminClient`, wait on the create result.
5. `assert_record_created`: `assign()` the single partition at `Offset::Beginning`, throwaway group id, poll until match or timeout.
6. Pre-pull the image in docs / CI. Cold pull dominates the first run.
7. Consider `apache/kafka-native` as the default image: ~0.7 s to ready vs ~2.3 s (with b2 this is an image + tag swap;
   not tried with b2, and native 3.8.0 vs JVM 4.0.0 differ in more than packaging).

### Reuse / find-or-create (second process connecting to a running container)

Reasoned from the design, not run (reuse/name locking is Spike 2):
- **Feature flag:** testcontainers reuse (`ImageExt::with_reuse`, `ReuseDirective`) needs the cargo feature
  `reusable-containers` (declared in testcontainers 0.29.2's `Cargo.toml`; 0.28 had the same gating in source,
  so enable it in the adapter). Not enabled/exercised here.
- A second process can connect from container metadata alone: look up by label/name, read the host port binding
  for `9092/tcp` from `docker inspect`, build `bootstrap.servers`. Works because the advertised port equals the mapped
  port, which is fixed for the container's life. With b2 the advertised host (not just the port) must also be stored
  (e.g. label `testrig.kafka.advertised=<host>:<port>`) and checked against the second process's own resolved host.
- The second process still runs the metadata readiness loop (the container may be mid-boot from the first process).
- Slice topics (`t<id>.orders`) make sharing safe: one broker, namespaced data.
- 0.29: reuse lookup excludes the new `org.testcontainers=true` label, so old reusable containers stay matchable; a changed
  image does not recreate an existing reused container (change the reuse identity/config hash instead); stopped reusable
  containers are inspected and restarted before being returned (see restart caveats above).

## testcontainers 0.29 notes for the adapter

- Pin `=0.29.2` (no 0.30 announced). Modules lag core: 0.14 → 0.26, 0.15 → 0.27, 0.16 → 0.29.2 (nothing for 0.28);
  version skew between core and modules breaks `Image` compatibility, so the adapter should depend on core directly and
  treat modules as optional.
- APIs used by b2 (all behind the adapter): `GenericImage::new/with_exposed_port`, `ImageExt::with_mapped_port/with_env_var`,
  `AsyncRunner::start`, `ContainerAsync::get_host/get_host_port_ipv4`. b1 adds `Image::image_selection` and
  `exec_after_start_async` + `ContainerState::endpoint`.
- No public pre-start access to the resolved docker host (see Gotchas).

## Flags

- complexity demon: b1 custom `Image` + script + rename trick; (a) does the same thing upstream, so b1 is dead weight
  now. Kept in the spike only because the doc compares it; do not carry it into testrig-kafka.
- complexity demon: `Box<dyn Any>` in `Started` to hold different container types in one spike; rough-code only.
- agile shaman: none. Spike is a binary, not a test suite, on purpose.

## Open questions

- (a) vs b2 as the 0.1 default: simplicity + native speed vs restart-stable / controllable endpoint. See recommendation.
- Is the fixed-port retry acceptable, or lock cross-process (Spike 2)?
- Remote docker hosts in 0.1? Affects the advertised host rule (b2 has to replicate testcontainers' host logic).
- Ask upstream for a public pre-start host accessor?
- JVM vs `apache/kafka-native` as the pinned default (measure native with b2, and its slower topic/consumer-group phase).
