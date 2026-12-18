# testrig

testrig is a Rust workspace that turns testcontainers-rs containers into composable, typed test environments called rigs. Each premade tool (Kafka, Postgres, Redis) is its own crate that starts the tool and ships helpers and assertions. Status: pre-0.1, under construction.

## Development

Toolchain comes from the nix flake (rust stable, cmake, cargo-nextest, cargo-deny, cargo-insta, cargo-semver-checks, release-plz).

```
nix develop        # or: direnv allow
cargo nextest run
cargo clippy --all-targets
```

One-off: `nix develop -c cargo test`. Tests need Docker running.

Layout: `testrig/` is the core crate; tool crates (`testrig-kafka`, `testrig-postgres`, `testrig-redis`) will sit beside it in the same cargo workspace.

Example: [`examples/orders`](examples/orders) is an axum app tested with all three rigs.

## Licence

MIT
