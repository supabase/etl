# Working on Supabase ETL

Replication belongs in `crates/etl`, reusable Postgres primitives in
`crates/etl-postgres`, and built-in destinations in `crates/etl-destinations`.
Keep the public `etl` API focused on configuring pipelines, implementing stores
and destinations, and consuming replicated data. Keep worker orchestration,
codecs, and store internals private. Public docs live in `site/content/docs`.

Follow the [contribution guide](CONTRIBUTING.md) when preparing an issue or
pull request, including agreement on scope and approach for non-trivial changes.

## Setup and verification

- Follow [Development](DEVELOPMENT.md#start-here) for tools, ports and
  `cargo --locked x init`. The [ClickHouse quickstart](README.md#quickstart)
  needs only the primary and ClickHouse. Keep generated replicator config
  in the ignored `crates/etl-replicator/configuration/` directory.
- Use disposable local databases. For [sharded tests](DEVELOPMENT.md#tests),
  run `cargo --locked xtask postgres start` then `cargo --locked xtask nextest run`.
- For Rust changes, run the smallest relevant build, Clippy with `-D warnings`,
  `cargo --locked x fmt --check`, `cargo nextest run --locked -p <crate> --all-features`
  and affected `cargo test --locked --doc -p <crate> --all-features`.
  Verify test selection. For workflows or docs, use `actionlint` or the
  [docs checks](DEVELOPMENT.md#documentation).
- Make Git writes, including commits, pushes and PRs, only on explicit request.
  Treat branches, PRs, review comments and fixtures as public. Before writing,
  check the staged diff, branch and publication text for secrets. Report only
  locations. Stop and recommend rotation for exposed credentials.

## Rust and dependencies

- Keep implementation in its owning crate’s domain modules and binaries
  focused on orchestration. Use `schema.rs` for leaves and `mod.rs` for groups.
- Import short names from domain modules, using `crate::` for shared items.
  Keep fields private and use named re-exports for required APIs. After
  visibility changes run `cargo rustc --locked -p <crate> --all-features -- -W unreachable_pub`.
- Order imports, constants, helpers, then callers. Put constructors and public
  methods before private methods. Separate setup, validation, work, waits,
  error handling, assertions and `select!` branches with blank lines, including
  after `biased;`. Review grouping alongside workspace formatting and lints.
- Use lowercase SQL and logs where possible and singular modifiers such as
  `event_batch`. Put punctuated rustdoc above attributes. Link related items,
  qualifying cross-module links in public and module docs. Keep runnable examples
  in guides or the examples crate. Comment on reasons and invariants. Add
  `#[must_use]` only on request.
- Use full `x.y.z` caret requirements and document tighter bounds inline.
  Share dependencies in `[workspace.dependencies]`, pin Git dependencies by
  `rev` and include intentional lockfile changes. Use `--locked` for CI builds,
  tests and lints, including Cargo calls from `xtask`.
- Match config integers to external or persisted types and validate narrower
  ranges. Otherwise use `u16` for small counts, `u64` for sizes, durations and
  large limits, `NonZero*` with primitive `utoipa` overrides when zero is invalid.
  Reserve `usize` for memory and required APIs. Use `From` for lossless conversions,
  `TryFrom` for checked ones. Saturate to `usize::MAX` only for ceilings.
- Config patches preserve omitted values, reset or clear explicit `null` and
  replace other values. Use a named conversion from full config to preserve omissions.

## Replication contracts

- Add migrations. Preserve files on `main` byte-for-byte and edit unmerged
  migrations only on request. Prefer one transaction per transition. Document
  necessary commit boundaries and keep intermediate states valid and retryable.
  Cover relevant locking, backfill and rollback. Make data compatible before
  dropping schema on downgrade.
- Expose possible destination coercion or rejection as capabilities. Send
  encodable values for native handling. At the shared copy/insert/update
  encoder, return typed errors for unrepresentable values or broken invariants.

## Failures and diagnostics

- Return typed errors with capitalized messages, structural details and
  causes via `source` or `.with_source(error)`. Reserve panics for programmer
  invariants and document `# Panics`. Recover poisoned locks only for valid
  state, otherwise return a typed error such as `InvalidState` for DuckDB.
- Parse ASCII by byte and check external bounds. Test truncation, non-ASCII,
  invalid escapes and overflow without panics. Precede every `unsafe` block
  with `// SAFETY:`.
- Use fake data and placeholders in tracked files. Keep credentials, raw
  provider payloads, customer data, and private URLs out of all diagnostics,
  including error chains, panics, and Sentry. Expose secrets only at protocol
  or storage boundaries. Use `SecretString`, `SerializableSecretString` only
  when serialization is needed, and `Zeroizing` for temporary key material.
- Log primary failures as `error = %error` or `error = %err`. Use constants
  for metric names and label keys. Share keys in the parent metrics module,
  keep labels low-cardinality, and register descriptions once. Use
  `table_state_type` and `table_state_types` for table states.

## Task ownership and shutdown

- The spawner owns teardown unless it transfers the handle. Use
  `AbortOnDropHandle`, `TaskGroup` for fallible children, and `TaskRegistry`
  for shared destination tasks. Reap destination tasks during operation
  and retain table-sync results for the final wait.
- On controlled shutdown, stop intake and join children. Accept requested
  cancellations and propagate panics, task errors, and unexpected
  cancellations promptly. On failure, drop remaining handles to request
  abort. Keep the pipeline completion future alive while requesting
  shutdown. Use `with_shutdown!` only for cancellation-safe waits.
- Drain apply work within `shutdown_drain_timeout_ms` under the existing
  retry and durability policy. Never force an early flush or checkpoint
  unfinished work. At the deadline, cancel and join workers before
  destination teardown. With `drain_on_shutdown = false`, leave pending
  work for replay.
- Keep startup and copy waits cancellable, including the final copy write.
  Clean up constructed destinations on startup cancellation and join copy
  children before releasing their snapshot. Keep memory sampling alive
  through destination cleanup. Dispatch long CDC writes from `write_events`.
- Never block or spawn cleanup in `Drop`. Keep native-work guards and
  interruption active until started blocking work exits. Document the
  lifetime and termination of any detached task. See
  [Shutdown and replay validation](DEVELOPMENT.md#shutdown-and-replay-validation).

## Integration tests

- Default to `TestStore`. Use `MemoryStore` to test that public implementation.
  Explain any `PostgresStore` requirement in the test (store behavior,
  Postgres specifics or reloading persisted state in a fresh store).
- Use the [owning target](DEVELOPMENT.md#test-organization) and suite-local
  fixtures. Share across integration targets via [`tests/support`](crates/etl/tests/support/)
  and with unit tests, other crates or benchmarks via [`test_utils`](crates/etl/src/test_utils/).
- Document module coverage briefly, name tests by behavior and group cases
  sharing specialized fixtures for selection.
- Add focused regressions for behavior changes. Test lifecycle boundaries with
  channels or state barriers. Register `TestStore::notify_on_*` and
  `TestDestinationWrapper::wait_for_*` before starting the producer.
- Write to the source, wait for notifications, then call
  `shutdown_and_wait()` before asserting destination state unless the test
  concerns in-flight behavior. Assert cumulative `get_events()`. Clear
  events only on restart or between isolated phases. Use CDC shapes
  PostgreSQL can emit for the configured replica identity.
