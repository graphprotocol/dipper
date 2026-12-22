# Reviewing dipper

Dipper signs payment agreements and sends them on-chain, keeps their state in Postgres, and calls servers run by indexers it doesn't control. The checks below come from bugs dipper has had and from rules its code depends on.

## What counts as Important

Report a finding as Important when the change could:

- sign, offer or pay on terms nobody intended, such as an IISA price above a cap, the same offer or cancel sent twice, or a cancelled agreement left live on-chain
- lose or misread on-chain state, or leave Postgres and the chain disagreeing with nothing that later corrects it
- leave work stuck, such as a job that retries forever, gives up while its deadline is still open, or stops without an alert
- show a secret, or let an indexer or an unsigned caller reach or change something they shouldn't
- stop dipper starting on a database that already holds data, damage that data, or prevent going back to the previous release
- break a format, signature or encoding that another system reads, such as the agreement terms, the event messages or what an admin request signs
- stop dipper starting on a config that worked before, unless the PR says so and why
- hide a failure, such as an error that is dropped or a fallback with no log line, metric or alert

A bug fix without a test that fails when the fix is taken out is Important too, unless the PR says why none is possible.

## Do not report

- What CI already checks: formatting, Clippy, dead code, unused dependencies, known vulnerabilities in dependencies, 2 migrations sharing a version, and contract declarations that differ from `contract_interfaces.txt`.
- Generated files: `dipper-producer/src/proto/*.v1.rs`, `bin/dipper-service/src/chain_client/contract_interfaces.txt`, `CHANGELOG.md` and `.release-please-manifest.json`. CI doesn't run the generators of the first 2 again, so do report signs of an edit by hand: bindings that changed without their `.proto`, or contract interfaces that changed without a new contracts commit in their header or a change to the script that writes them.
- `Cargo.lock`, apart from a dependency whose version goes down.
- The version changes in release-please's own PRs.
- `unwrap` and `expect` in tests, which `clippy.toml` allows.
- Lint exceptions marked "predates this lint; fix when next touched", in code the PR doesn't touch.
- What dipper intends: admin reads that need no signature, an allowlisted operator creating, resizing or cancelling requests, Studio's Kafka records carrying no signature, no selection made while IISA is down, prices from the operator's own pricing table offered without a check against the caps, and operator sessions passing the writer fence. Report a PR that widens one of these.

## Always check

The checks below take the risks above in the same order, then cover documentation, fixes and this file.

**Prices.** A price from IISA is checked before it is signed, and one above a cap, below 0 or not a number is refused.

**The chain and the database.** An agreement is marked as cancelling in Postgres before its cancel is sent. A transaction counts as done once it is mined without reverting, not once it is sent. The chain listener keeps reading the last `reorg_buffer_blocks` blocks again on every poll, so recording the same change twice must be safe.

**A single writer.** Only 1 dipper process, the writer, may change the database or send a transaction to the chain, so a process another one has taken over from can't act without the new writer knowing. In Postgres the writer fence does this, refusing writes from any other dipper process. Every transaction sent to the chain goes through `BroadcastGate`. A new Postgres session that writes carries the writer's token, from `writer_options` or the pool's own options, or uses `operator_options` for migrations and manual work.

**Work that runs twice.** A job that outlasts `PROCESS_JOB_TIMEOUT` runs again and a Kafka record can arrive twice, so handling either one again must be safe. A job reads the current state when it runs instead of trusting what was true when it was queued, and the calls it makes fit inside that timeout together.

**Job errors.** In code the PR adds or changes, `JobError::Fatal` is for what can never succeed, `Deferred` for what can't run yet, and `Retryable` for the rest, with retries sized from the deadline where the work has one. A failed database read may succeed later, so it isn't `Fatal`.

**Who may ask.** The signed admin request and Studio's Kafka record change an indexing request by the same path, `check_chain` then `apply_set_indexing_target`, and neither may skip a step of it. An admin write also checks that its signer is on the allowlist, that it was signed for this dipper's chain, how old it is, and that it is newer than the last one accepted. A Kafka record's `requested_by` comes from the config, so it never proves who asked.

**Anything indexers control.** Text they write, such as the URL they register or the free text in a reply, is logged through `log_text`. Their replies are read with a size limit, every call to them has a time limit, and calls to the URLs they register follow `AddressRule`, redirects included.

**Secrets.** A secret setting is typed `Hidden` or `SecretUrl`, and never reaches a log line, an error or a metric label.

**Local-network settings.** `bypass_chain_clock_defenses` and `allow_private_addresses` stay off by default, and no other setting or code path has their effect.

**Migrations.** A migration already on the base branch must not change, comments included. Dipper compares each file with the copy a database ran and refuses to start if they differ, which a test on a new database can't show. A new migration opens with a comment saying what it does and why, is listed in the `README.md` of its folder, applies over rows already stored, and leaves the previous release able to run.

**Agreement with the contracts and indexer-rs.** The agreement ID, the agreement's fields, its signing domain and the encoding of its metadata have to match both. The tests of `dipper-rpc/src/indexer.rs` pin the agreement ID and the agreement's signed type, but nothing pins the metadata. So a PR that changes a pinned value, or the fields of `AcceptIndexingAgreementMetadata` or `IndexingAgreementTermsV1`, says what changed on the other side, since changing dipper alone makes the tests pass and the mismatch go live.

**Formats others read.** In `indexing-agreement-events.proto`, a published field keeps its number and meaning. `subgraph-indexing-request-events.proto` matches Studio's copy. A changed `.proto` comes with its regenerated bindings, and a change to what an admin request signs updates the CLI and the service together.

**Config.** A new section refuses unknown keys. A value dipper or the contracts can't use is refused at startup, with an error naming the key. `k8s/configmap-example.yaml` shows new settings, or `k8s/secret-example.yaml` secret ones.

**Visible failures.** A failure an operator has to act on is logged with an `event` tag, and metric labels take values from a bounded set.

**What indexers are told.** A change to offers, price ceilings or how long an indexer sits out updates `README.md`.

**Fixes.** As `AGENTS.md` asks, a fix removes the cause instead of working around it. If the same weakness exists elsewhere in dipper, name the place.

**This file.** A PR that renames or removes a type, function, setting or file named here updates this file too, since a check on a name that no longer exists finds nothing.

## Evidence

Cite the file and line behind each finding. One about how the code behaves also names the input or order of events that causes the failure, and is left out if you can't name it. Before reporting it, check that the caller, a database constraint, the writer fence or a retry doesn't already cover it. One about missing documentation, comments, tests or example config only has to name what is missing and where.
