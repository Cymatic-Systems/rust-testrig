# orders-example

A small axum service (Postgres, Kafka, Redis) and its integration tests,
written with testrig. It is an example, not published.

- `POST /orders` stores an order in Postgres and publishes it to Kafka.
- `GET /orders/{id}` reads through a Redis cache (60 s) in front of Postgres.

The tests call the in-process router directly, with no container for the app.
They live in one binary, `tests/it/main.rs`, with a module per area and the
rig functions in `tests/it/rigs.rs`.

Copy `tests/it/rigs.rs`: it is the one file that says which containers the
tests use. Building needs cmake for rdkafka (the nix dev shell has it).

Limits: the POST route is a dual write (row commits, then the Kafka send), not
atomic; a real app would use an outbox. A duplicate id returns 500.

Run them (needs Docker):

```sh
cargo test -p orders-example
```
