# Reviewing dipper

Dipper signs payment agreements and sends them on-chain, keeps their state in Postgres, and calls servers run by indexers it doesn't control. The checks below come from bugs dipper has had and from rules its code depends on.

## What counts as Important

Report a finding as Important when the change could:

- sign, offer or pay on terms nobody intended, such as a price above a cap, the same offer or cancel sent twice, or a cancelled agreement left live on-chain
- lose or misread on-chain state, or leave Postgres and the chain disagreeing with nothing that later corrects it
- leave work stuck, such as a job that retries forever, gives up while its deadline is still open, or stops without an alert
- show a secret, or let an indexer or an unsigned caller reach or change something they shouldn't
- stop dipper starting on a database that already holds data, damage that data, or prevent going back to the previous release
- hide a failure, such as an error that is dropped or a fallback with no log line, metric or alert

A bug fix without a test that fails when the fix is taken out is Important too, unless the PR says why none is possible. Everything else is a Nit at most, including naming, style, structure, comments and speed that nobody has measured.

Report at most 3 Nits per review, and mention a repeated one once.

## Do not report

- What CI already checks: formatting, Clippy, dead code, unused dependencies, known vulnerabilities in dependencies, 2 migrations sharing a version, and contract declarations that differ from `contract_interfaces.txt`.
- Generated files: `dipper-producer/src/proto/*.v1.rs`, `bin/dipper-service/src/chain_client/contract_interfaces.txt`, `Cargo.lock`, `CHANGELOG.md` and `.release-please-manifest.json`.
- The version changes in release-please's own PRs.
- `unwrap` and `expect` in tests, which `clippy.toml` allows.
- Lint exceptions marked "predates this lint; fix when next touched", in code the PR doesn't touch.

## Always check

**Migrations.** A migration already on the base branch must not change, comments included. Dipper compares each file with the copy a database ran and refuses to start if they differ, which a test on a new database can't show. A new migration opens with a comment saying what it does and why, is listed in the `README.md` of its folder, applies over rows already stored, and leaves the previous release able to run.

**A single writer.** Every transaction sent to the chain goes through `BroadcastGate`. A new Postgres session that writes carries the writer's token, from `writer_options` or the pool's own options, or uses `operator_options` for migrations and manual work.

**Work that runs twice.** A job that outlasts `PROCESS_JOB_TIMEOUT` runs again and a Kafka record can arrive twice, so handling either one again must be safe. A job reads the current state when it runs instead of trusting what was true when it was queued, and the calls it makes fit inside that timeout together. `JobError::Fatal` is for what can never succeed, `Deferred` for what can't run yet, and `Retryable` for the rest, with retries sized from the deadline the work has to meet.

**The chain and the database.** An agreement is marked as cancelling in Postgres before its cancel is sent. A transaction counts as done once it is mined without reverting, not once it is sent.

**Prices.** A price from IISA is checked before it is signed, and one above a cap, below 0 or not a number is refused.

**Anything indexers control.** Their text is logged through `log_text`, their replies are read with a size limit, and calls to the URLs they register follow `AddressRule`, redirects included.

**Secrets.** A secret setting is typed `Hidden` or `SecretUrl`, and never reaches a log line, an error or a metric label.

**Config.** A new section refuses unknown keys. A value dipper or the contracts can't use is refused at startup, with an error naming the key. `k8s/configmap-example.yaml` shows new settings.

**Visible failures.** A failure an operator has to act on is logged with an `event` tag, and metric labels take values from a bounded set.

**Formats others read.** In `indexing-agreement-events.proto`, a published field keeps its number and meaning. `subgraph-indexing-request-events.proto` matches Studio's copy. A changed `.proto` comes with its regenerated bindings, and a change to what an admin request signs updates the CLI and the service together.

**What indexers are told.** A change to offers, price ceilings or how long an indexer sits out updates `README.md`.

**Fixes.** As `AGENTS.md` asks, a fix removes the cause instead of working around it. If the same weakness exists elsewhere in dipper, name the place.

## Evidence

Cite the file and line behind each finding, and the input or order of events that causes the failure. Before reporting, check that the caller, a database constraint, the writer fence or a retry doesn't already cover it. If you can't name how it fails, leave it out.
