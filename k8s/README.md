# Kubernetes Deployment

Kubernetes manifests for deploying the dipper service.

## Prerequisites

- PostgreSQL database accessible from the cluster. Dipper refuses to start with a `db.url` that leads to another machine without checking the server's certificate, since anyone on the network between could then read the password and answer in the database's place. Ask for a verified connection, for example `postgres://<host>:5432/dipper?sslmode=verify-full&sslrootcert=/config/db-ca.pem` with the server's CA mounted next to `config.json`, where `<host>` is a name the server's certificate covers. Where the certificate names no address dipper can use, as with a Cloud SQL private-IP instance, `sslmode=verify-ca` with `sslrootcert` skips the name. It is weaker, as it also accepts a certificate for any name from a public CA, so prefer a proxy beside dipper that authenticates for it, such as the Cloud SQL Auth Proxy, reached on `localhost`. On a network you trust, such as a test one, `db.allow_unverified_server` set to true lets dipper connect without the check. `db.password` can be left out where the database asks for none, as through the Cloud SQL Auth Proxy with automatic IAM database authentication
- Where dipper logs in to Kafka, brokers that take TLS connections. Dipper refuses to start with `sasl_mechanism` set and `tls_enabled` off, since anyone on the network between could then take over the login. On a network you trust, such as a test one, `allow_unencrypted_login` set to true in the same `kafka` section lets it log in without TLS
- Configuration secrets managed separately
- IISA service reachable at startup (dipper health-checks IISA, waits up to `iisa.startup_wait`, 180s by default, and exits if it stays unreachable)

## Files

- `deployment.yaml` - Dipper deployment with health probes and security context. It sets no log level: dipper logs at `info` unless `RUST_LOG` is set, for example to `dipper_service=debug,info`, which an environment can supply
- `service.yaml` - ClusterIP service exposing Admin RPC (8545)
- `network-policy.yaml` - Refuses connections to dipper from other pods (see [Network policy](#network-policy))
- `configmap-example.yaml` - Example ConfigMap showing config.json structure (do not apply directly)
- `secret-example.yaml` - Example Secret showing secrets.json structure (do not apply directly)

## Deployment

1. Deploy the IISA service first (see subgraph-dips-indexer-selection repo)
2. Create the `dipper-config` ConfigMap and the `dipper-secrets` Secret with actual values (see [Configuration](#configuration))
3. Apply dipper manifests

Dipper requires IISA at startup: it runs an IISA health check, retrying with growing pauses for up to `iisa.startup_wait` (180s by default, enough for IISA's own rollout), and exits if IISA is still not reachable. It waits for the database the same way, for up to `db.connect_wait` (120s by default), but exits at once if the database refuses it, as with a wrong password. It also loads The Graph's networks registry from `networks-registry.thegraph.com`, or from GitHub if that fails or hangs, trying for up to 120s before it exits. Deploy and verify IISA before starting dipper.

Run 1 replica. Dipper's flows assume a single process acts: the signer's nonce and the locks that keep 2 jobs from acting on the same agreement live in the process. The database enforces that with the [writer fence](#the-writer-fence), so a pod started while another is still running waits for it, and nothing acts twice. When a pod is evicted, deleted or its node drained, Kubernetes starts the replacement while the old pod is still shutting down; the replacement takes over once the old pod hands over at the end of its stop, or once it has been silent for 20 seconds. No maintenance window is needed for that.

`deployment.yaml` sets `strategy: Recreate`, so a rollout stops the old pod before the new one starts. Keep it if you deploy with other manifests: with a rolling update the new pod would wait for a writer that Kubernetes only stops once the new pod is ready, which it isn't while it waits.

## The writer fence

Every database session of a dipper process carries a token of that process, as the session setting `dipper.writer` and in its name, `dipper/<token>` in `pg_stat_activity`. The table `dipper_writer` names the process allowed to write, and a trigger on every table refuses a write from any other session, with the error code `DP001`. A process another one has taken over from is refused however late it finds out, stops, and has its sessions ended by the new writer.

| Task | How |
| --- | --- |
| Manual SQL that writes, a `pg_restore`, or a script such as `scripts/dedupe-open-indexing-requests.sql` | Mark the session as an operator's first: `SET dipper.writer = 'operator';`, or connect with `PGOPTIONS='-c dipper.writer=operator'` |
| See who the writer is, and whether the fence is on | `SELECT holder, taken_at, enforced FROM dipper_writer;` (`holder` is the pod's name) |
| See whether the writer is healthy | `SELECT seen_at, released FROM dipper_writer_heartbeat;` |
| See every dipper session and whose it is | `SELECT pid, application_name, state FROM pg_stat_activity WHERE application_name LIKE 'dipper/%';` |
| Hand over now, from a writer that won't stop | `UPDATE dipper_writer_heartbeat SET released = true;` The next pod takes over within 2 seconds; the old one is refused from then on, and stops |
| Turn the fence off in an emergency, or before going back to a release without it | `SELECT dipper_fence_set(false);` It stays off, across restarts, until `SELECT dipper_fence_set(true);` |

It needs:

- Postgres 14 or later, and dipper's sessions on 1 database role: a takeover ends only the sessions of its own role.
- Sessions that keep their settings, so a direct connection or the Cloud SQL Auth Proxy, not a pooler in transaction mode.
- No prepared transactions (Postgres disables them by default). One left behind holds a takeover back until an operator rolls it back; the start logs `writer_drain_blocked` naming it.

What it logs, by `event`: `writer_taken` at each start, `writer_waiting` while a start waits for the writer (as a warning past 2 minutes, which means another dipper is running that shouldn't be), `writer_superseded` when a process finds it has been replaced, `writer_drain_blocked` when a takeover can't finish, and `writer_fence_off` at each start while the fence is off. All but `writer_taken` are alerted on by default.

## Configuration

Dipper's configuration comes in 2 files, which it merges in order (see the main README):

- `config.json`, from a ConfigMap named `dipper-config`, holds everything that isn't secret. `configmap-example.yaml` shows its structure.
- `secrets.json`, from a Secret named `dipper-secrets`, holds only the secret fields, in the same shape: the signing key, the passwords, the API keys and tokens, and any URL with a key in it. `secret-example.yaml` shows its structure, and the main README lists every secret field.

Create both with your actual values, or have your secret store render the Secret, for example through External Secrets. The pod doesn't start until both exist:

```bash
kubectl create configmap dipper-config --from-file=config.json=your-config.json
kubectl create secret generic dipper-secrets --from-file=secrets.json=your-secrets.json
```

Keep the signing key out of the ConfigMap: whoever can read it can sign as dipper, and roles that may read ConfigMaps are often not trusted with Secrets. If a key has been in one, take it out and replace the key too, as whoever read it can still use it: see [Changing the key dipper signs with](../README.md#changing-the-key-dipper-signs-with).

A list in a later file replaces the earlier one whole, so `chain_client.providers` goes in 1 file or the other: in the Secret if any provider's URL holds a key. If dipper reads requests from Kafka, the password for that goes in the Secret as `indexing_request_consumer.kafka.sasl_password`. Dipper reads the files once, at start: restart it to take a changed secret, for example with a checksum of the Secret in a pod annotation. Through the Cloud SQL Auth Proxy with automatic IAM database authentication, `db.password` is left out altogether.

## IISA Service Discovery

Dipper finds IISA via Kubernetes DNS. The config.json `iisa.endpoint` should be set to:

```
http://iisa:8080
```

This assumes IISA is deployed with a Service named `iisa` in the same namespace.

## Ports

| Service | Port | Protocol | Purpose |
|---------|------|----------|---------|
| Admin RPC | 8545 | TCP | JSON-RPC for admin operations |
| Health | 8546 | TCP | HTTP `GET /health` for the startup and liveness probes, and `GET /metrics` for Prometheus |

The health port is deliberately absent from `service.yaml`: the kubelet probes the pod directly, so
the endpoint does not need to be reachable from elsewhere in the cluster. A metrics scraper reaches
`/metrics` on the pod directly as well (for example through a PodMonitor), and
`network-policy.yaml` refuses it like any other pod until you allow it: add a policy admitting your
scraper's namespace to the `health` port only.

## Network policy

`network-policy.yaml` refuses connections to dipper from other pods, on any port. The admin
port's read calls need no signature, so without it any pod in the cluster could read every
request and agreement. Operators reach the admin port with `kubectl port-forward`, and the
kubelet probes the pod; both still work, because Kubernetes never blocks traffic from a pod's own
node or its localhost. For the same reason a pod on dipper's node that shares the node's
network, which only a privileged pod can, still gets through. An environment with an in-cluster caller of the admin port adds
its own policy that allows just that caller, since policies add up. The policy only takes effect
on a cluster that enforces network policies.

Outgoing traffic is not limited. The database, chain RPC and Kafka addresses differ by
environment and may be private, and the only addresses an outsider chooses, the indexer URLs,
are checked in dipper's code whenever it calls one (see `indexer_urls.allow_private_addresses`).
