# `xtask`

Run `cargo --locked x --help` from the repository root. See the
[development guide](../../DEVELOPMENT.md) for local services and tests,
the [quickstart](../../README.md#quickstart) for replication, and the
[benchmark guide](../etl-benchmarks/README.md) for performance tests.

## Chaos testing

Use [Chaos Mesh](https://chaos-mesh.org/) only on a disposable test cluster.
Check the current context, namespace, and matching pods before every run.

```sh
kubectl config current-context
kubectl get pods -n etl-data-plane --show-labels
```

If Chaos Mesh is missing, `cargo --locked x chaos install` installs it via
Helm. Set `--runtime containerd` or `--runtime crio` for non-Docker nodes.
Installation and application check the context name for `orbstack`,
`staging`, `dev`, `test`, or `local`. Deletion skips that check.

### Preview and run

Preview packet loss from the selected pods to the ClickHouse service.
Replace the namespace and labels with yours. Remove `--print` to apply.

```sh
cargo --locked x chaos --namespace etl-data-plane \
  --selector app.kubernetes.io/name=local-replicator \
  --print packet-loss 30 --target-svc clickhouse
```

`--selector` picks the affected pods. For `packet-loss`, `latency`, and
`bandwidth`, choose one target. Omitting it affects all outgoing traffic.

| Traffic | Target |
| --- | --- |
| Outgoing to a service | `--target-svc clickhouse` resolves the ClusterIP visible before address translation. |
| Incoming from pods | `--direction from` with `--target-pod app=postgres` matches the source pod IP. |
| Outgoing to an external host | `--target-url db.example.com` or `--target-port 5432` for that port on any host. |

`packet-corruption` affects packets across the selected pods.
`partition` and `connection-flapping` interrupt all outgoing traffic.
Check `cargo --locked x chaos <scenario> --help` for scenario arguments.

**Use `--print` only to preview a manifest.** Installation, deletion, and
the cleanup step of `connection-flapping` can still change the cluster.

### Inspect and remove

Check `AllInjected` in the resource conditions. To remove an experiment,
reuse the namespace, selector, and scenario that created it. For interrupted
flapping, also reuse the original `--flaps` count.

```sh
kubectl get networkchaos -n etl-data-plane
kubectl describe networkchaos -n etl-data-plane
cargo --locked x chaos --namespace etl-data-plane \
  --selector app.kubernetes.io/name=local-replicator packet-loss --delete
kubectl get networkchaos -n etl-data-plane
```
