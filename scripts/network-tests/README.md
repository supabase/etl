# Hostname and TLS tests

Run from the repository root with Bash, Python 3, OpenSSL, and a local
Docker daemon that supports IPv6 and Compose. The tests use an isolated
network and a disposable Postgres database. They publish no ports and
leave host DNS unchanged. Only the database container needs `NET_ADMIN`.

```bash
export ETL_WORKSPACE="$PWD"
export NETWORK_TEST_SUITE=etl
export NETWORK_LAB_DIR="$(mktemp -d)"
export DOCKER_CONTEXT="$(docker context show)"
bash scripts/network-tests/run.sh start
bash scripts/network-tests/run.sh test
bash scripts/network-tests/run.sh wal-tls
bash scripts/network-tests/run.sh ipv4-first
bash scripts/network-tests/run.sh sqlx-tls
bash scripts/network-tests/run.sh down
```

Run one pass at a time. If a pass fails, run `down` in the same shell.
It removes the containers, database, and network, keeping build caches.
Logs and disposable keys stay in `NETWORK_LAB_DIR`. Keep them out of Git.
Use a fresh directory after the two-day server certificate expires.

| Pass | What it checks |
| --- | --- |
| `test` | IPv4, IPv6, dual-stack fallback, and DNS changes while copying and streaming. The same database moves between addresses. |
| `wal-tls` | Exercises copy, streaming and checkpoint recovery after an address change. Compatibility permits classical fallback. Strict mode requires hybrid on reconnect. |
| `ipv4-first` | Repeats mixed-address fallback with IPv4 preferred in the tester. |
| `sqlx-tls` | Checks provider selection, TLS 1.3, checkpoint persistence and wrong-host rejection. Runs the replicator in both modes and checks that strict mode rejects a classical server before login. |

The ETL checkout is mounted read-only. To test unpublished driver changes,
set `NETWORK_COMPOSE_OVERRIDE` to a local Compose file that mounts the
driver sources and Cargo patches. Prepare matching lockfiles first.

The runner also supports `NETWORK_TEST_SUITE=api` or `both` (its default)
when a compatible `API_WORKSPACE` is available. The `wal-tls` pass always
uses ETL.
