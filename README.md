<div align="center">

<img src="./assets/banner.svg" alt="" width="840">

# Dipper

**The gateway for Direct Indexing Payments on The Graph**

[![ci](https://github.com/edgeandnode/dipper/actions/workflows/ci.yml/badge.svg)](https://github.com/edgeandnode/dipper/actions/workflows/ci.yml) [![Latest release](https://img.shields.io/github/v/release/edgeandnode/dipper)](https://github.com/edgeandnode/dipper/releases)

[At a glance](#at-a-glance) | [How an agreement reaches you](#how-an-agreement-reaches-you) | [Inside an offer](#what-is-in-an-offer) | [Receiving offers](#how-to-receive-offers) | [Staying selected](#staying-selected) | [Operating dipper](#operating-dipper) | [Repository layout](#repository-layout)

</div>

---

Dipper is the gateway service for Direct Indexing Payments (DIPs) on The Graph. Under DIPs, an indexer is paid a recurring per-second fee to index and serve a specific subgraph deployment. Dipper is the service that decides which indexers are offered those agreements, signs and delivers the offers, records acceptance on-chain, and replaces indexers that fall behind.

If you run an indexer, this repository is where you find out how offers reach you, what is inside one, how long you have to accept, and what can exclude you from selection.

---

## At a glance

| Question | Answer |
|---|---|
| **What dipper offers you** | A signed recurring payment agreement to index and serve 1 subgraph deployment |
| **How indexers are chosen** | The [IISA service](https://github.com/edgeandnode/subgraph-dips-indexer-selection) re-ranks every candidate daily on price, performance, and stake |
| **How long you have to accept** | 10 minutes from when dipper creates the offer, before it is sent to you, by accepting on-chain |
| **How you are paid** | Fees accrue every second and you collect them on-chain; dipper never holds your money |
| **What gets you skipped** | An unusable query URL, pricing far above the chain minimum, ignoring offers, or the denylist |

---

## How an agreement reaches you

A requester registers an indexing request with dipper naming a subgraph deployment and how many indexers it needs. Dipper asks the [IISA service](https://github.com/edgeandnode/subgraph-dips-indexer-selection) for the best candidates, compares that recommendation against the agreements that already exist, and prepares an offer for each new pick.

The offer is a recurring collection agreement signed by dipper. It is first delivered to your indexer software, which can accept or decline it off-chain. If it accepts, dipper posts the offer on-chain so the contract can verify it. The agreement must then be accepted on-chain before its deadline, which was set when dipper created the offer, so delivering and posting it use up part of that time.

```mermaid
flowchart LR
    A["Indexing request<br/>registered"] --> B["IISA ranks<br/>every candidate"]
    B --> C["Dipper creates an offer,<br/>starting its 10-minute deadline,<br/>and sends it to you"]
    C --> D{"Your indexer<br/>accepts?"}
    D -->|Yes| E["Offer posted<br/>on-chain"]
    E --> F{"Accepted on-chain<br/>before the deadline?"}
    F -->|Yes| G["Agreement active,<br/>fees accrue per second"]
    F -->|No| H["Offer expires,<br/>a replacement is picked"]
    D -->|No| H
```

Miss the deadline and the offer expires; dipper queues a fresh selection to find a replacement. The expiry check runs against chain time with a 300-second grace period, and because dipper learns about acceptances by polling the indexing-payments subgraph, an acceptance it only notices late still counts: an agreement marked expired is revived when the acceptance shows up.

---

## What is in an offer

Every offer is priced from what you publish. IISA reports your current DIPs price for the deployment's chain, and dipper falls back to its static pricing table when IISA has none; an indexer with no known price at all is never offered an agreement.

| Field | What it means | Default |
|---|---|---|
| `deadline` | The last moment the agreement can be accepted on-chain | 10 minutes after dipper creates the offer |
| `endsAt` | When the agreement ends on its own | Open-ended; agreements end by cancellation |
| `tokensPerSecond`, `tokensPerEntityPerSecond` | Your price for this deployment | From your published DIPs pricing |
| `minSecondsPerCollection`, `maxSecondsPerCollection` | How often fees can be collected | No default: the operator sets both; the example configuration uses 1 and 28 days |
| `maxOngoingTokensPerSecond` | A hard ceiling on what any 1 agreement can pay | 20,000 GRT per 30 days |

Once accepted, fees accrue continuously: elapsed seconds multiplied by your tokens per second, plus a per-entity component scaled by the entities you serve. Collection happens on-chain through the RecurringCollector contract at your initiative; dipper is not part of the payment path and holds no funds. Agreements have no fixed end date. They run until one side cancels: dipper cancels as the payer when a reassessment replaces you, and you can cancel as the service provider at any time.

---

## How to receive offers

- **Register a working query URL.** Dipper discovers your endpoint from the indexing-payments subgraph. A URL that does not parse as http or https with a host means you are skipped outright and never receive an offer.
- **Run indexer software with DIPs support.** Offers arrive over gRPC at the host of your registered URL on port 7602, whatever port the URL itself names, so your indexer service must expose the DIPs endpoint that receives them there. The URL's scheme is kept and decides the connection: with an https URL dipper connects over TLS, so you must serve TLS gRPC on port 7602; with http it connects without TLS. Port 7602 is agreed between dipper and indexer-rs, because your registered URL only names the port you answer queries on: indexer-rs listens for offers there, so if a proxy fronts your indexer, forward 7602 to it.
- **Trust the payer.** Your indexer only accepts agreements from payers it trusts. If the DIPs payer address is not in your trusted set, offers are rejected as `SENDER_NOT_TRUSTED` and dipper stops offering you any deployment for a while (see the table below).
- **Price within reach.** Your price has 2 parts, a base price for the chain and a price per billion entities, and dipper has a ceiling on each; asking more than either drops you from selection until your price comes down. By default, on the chains indexer-rs lists a minimum base price for, the base ceiling is 4 times that minimum, and every other chain shares 1 flat ceiling of 1,800 GRT per 30 days, the highest of those. The base minimums are the ones indexer-rs publishes in [`suggested-min-grt-per-30-days.json`](https://github.com/graphprotocol/indexer-rs/blob/main/crates/config/suggested-min-grt-per-30-days.json), and the base ceilings move when that file changes, unless the operator of the dipper you deal with has set its own ceilings. The per-entity ceiling is 4 times the published per-entity minimum on every chain: 800 GRT per billion entities per 30 days.
- **Answer, and accept quickly.** No reply at all costs more than declining (see the table below), and an accepted offer still has to land on-chain within the 10-minute deadline.

---

## Staying selected

Once a day, 1 hour after IISA refreshes its scores, dipper re-checks every open indexing request at least 1 day old against the latest ranking. Every hour it also re-checks the requests its last check left short of indexers, when an indexer that could take an offer is free. Growth and replacement are gentle by design: new agreements are offered before old ones are cancelled, so an outgoing indexer keeps serving until its replacement has accepted (and stays on if that replacement has already been cancelled by the time dipper sees the acceptance), and a request whose target count drops to 0 simply has every agreement cancelled. If IISA picks no indexer at all for a request that wants some, dipper keeps the agreements it has, apart from those of indexers on its denylist, as an IISA that is broken can answer that way too. It raises the `iisa_selection_empty` alert whenever it keeps an agreement this way.

When an offer fails, dipper temporarily stops offering that indexer new work. How long depends on what happened:

| What happened | How long you sit out |
|---|---|
| You declined: unsupported network, manifest too large, insufficient escrow, or you cancelled | 30 days |
| Your price was too high for the deployment | 1 day |
| You refused the key dipper signs with (`SENDER_NOT_TRUSTED`) | On every deployment: 1 hour, 6 hours after a 2nd refusal in a row, 1 day after each from the 3rd. A refusal while you sit out counts as part of the same attempt and restarts its time, and accepting an offer or declining one for another reason starts the count again |
| Your DIPs server was too busy to take the offer: it answered `RESOURCE_EXHAUSTED`, and every retry failed with a temporary error too. The tries get about 4 minutes in all, and an offer unanswered by then counts as never replied to | On every deployment: 5 minutes, 30 minutes after a 2nd busy attempt in a row, 2 hours after a 3rd, 1 day after each from the 4th. A busy answer while you sit out counts as part of the same attempt and restarts its time, and any other answer starts the count again |
| You never replied to the offer | 1 day, on every deployment on that chain |
| You let an offer that reached the chain expire | On that deployment: 1 day, lifted early if you accept any offer after it; 7 days for a 2nd miss in a row there; 30 days from the 3rd |
| You let offers expire 2 rounds running since you last accepted one, counting only offers that lapsed in the last 24 hours | All new offers are held back, apart from 1 test offer an hour, until you accept again; it also lifts on its own if no test offer lapses for 24 hours |
| A transient failure, including offers that never reached the chain | 5 minutes |
| The operator denylist | Until removed, and agreements you hold are cancelled |
| Only where the operator turns on the `/dips/info` watcher, which is off by default: your `/dips/info` gave no readable answer for 48 hours while you held an agreement | Until it answers readably again, and agreements you hold are cancelled |

Three safeguards keep this honest. If more than 50% of the DIPs-accepting indexers on a chain stop replying at once, dipper assumes the fault is on its side and suspends that chain's exclusion until the situation recovers. If at least 2 indexers, and at least half of those offered to in the last 24 hours, would have their offers held back at once, dipper again assumes the fault is its own and holds back none of them. And a liveness checker (disabled by default) watches accepted agreements for indexers that stop making progress; an abandoned agreement is cancelled on-chain and reassigned.

### Changing the key dipper signs with

Indexers trust the keys that hold `AGREEMENT_MANAGER_ROLE` on the RecurringAgreementManager, and they re-read that list from the indexing-payments subgraph on a timer. With indexer-rs's default settings, an indexer can take up to 35 minutes to trust a newly granted key: it re-reads every 5 minutes, from a copy of the subgraph that may be 30 minutes behind the chain. So dipper sends no offers until its key has held the role for `signer.new_key_wait` seconds, 1 hour by default. At startup it reads when the key was granted from the indexing-payments subgraph. If no subgraph is configured, or it doesn't show the grant within 30 seconds, dipper logs that and sends offers without waiting.

To change keys with no pause in offers:

1. Grant `AGREEMENT_MANAGER_ROLE` to the new key, and send it ETH for gas, while dipper keeps signing with the old key. The role's admin is `OPERATOR_ROLE`.
2. Wait at least 1 hour after the grant.
3. Set `signer.secret_key` to the new key and restart dipper.
4. Revoke the old key's role once the last offers it signed are past their deadline, 10 minutes by default.

If dipper restarts on the new key sooner, it holds new offers until the hour is up, and until then leaves unsent any offer queued before the restart. On a test network whose indexers trust a new key sooner, set `signer.new_key_wait` to 0.

---

## Operating dipper

Dipper runs as a single service backed by Postgres, with a job worker, a chain listener that polls the indexing-payments subgraph, and the background services described above. A full configuration example lives in [k8s/configmap-example.yaml](./k8s/configmap-example.yaml), with its secret fields in [k8s/secret-example.yaml](./k8s/secret-example.yaml). It logs to standard output at `info`, or as `RUST_LOG` says when that is set (for example `RUST_LOG=dipper_service=debug,info`); a `RUST_LOG` with no directive dipper can read falls back to `info` as well. Set `"logging": {"format": "json"}` in the config to write 1 JSON object per line instead, with each line's fields, its `event` tag among them, at the top level.

Dipper takes its configuration as 1 or more JSON files on its command line, `dipper-service config.json [secrets.json ...]`, merged in order: an object in a later file merges into the one before it key by key, and anything else in it (a string, a number, a list, `null`) replaces what was there. Each file holds 1 JSON value and nothing after it, and a key given twice in 1 object of a file is refused. Secrets can sit in the main file, which suits a test setup, or in a later file holding only the secret fields, so the main file holds none and can be reviewed. The secret fields are typed as such: `db.password`, `signer.secret_key`, the Kafka `sasl_password`s, `iisa.push_token`, `indexer_urls.api_key`, `chain_listener.subgraph_api_key`, `alerts.slack_webhook_url` and each of `chain_client.providers`. They never show in logs, and an error about one names the field without its value; an error about any field leaves out a string the field held. The URLs among them show with their secret parts masked and a short fingerprint, which tells 2 keys apart without showing either: `https://mainnet.infura.io/v3/*** (fingerprint e1d789)`.

Dipper serves Prometheus metrics at `GET /metrics` on its health port (8546 by default), unless the health server is turned off: jobs by kind and outcome, job durations, the queue's depth and its oldest ready job's age (which counts a job being run), the database's reachability and pool, RPC requests by operation, provider and outcome, transactions sent by call and outcome and those that could not be sent, nonce resyncs, IISA requests, Kafka send attempts and drops, connections its health and admin ports closed because too many were open, and a count of every log line tagged with an `event`, which covers each event dipper alerts on. Every metric is named `dipper_*`, and its labels take values from bounded sets: kinds, operations, outcomes, configured providers' hosts and the event tags in dipper's code.

By default the most dipper accepts as a base price follows indexer-rs. The ceiling for a chain indexer-rs lists is 4 times the minimum price it suggests there, and every other chain gets the highest of those ceilings. Dipper reads the minimums from the file indexer-rs publishes on its `main` branch when it starts and every 6 hours after that, so a change merged there moves dipper's ceilings without a release or a restart. A lowered ceiling takes effect at each request's next reassessment: an indexer priced above it is left out, and loses an agreement it holds unless no indexer is left to pick. The table dipper has read is kept in memory only, so each start begins on the minimums built into its release and stays on them until the first read succeeds, which takes up to 10 seconds: a selection made in that gap uses the built-in figures, and so does every selection while a first read keeps failing. A read that fails is tried again after 1 minute, then 2, then 4 and so on, up to the usual 6 hours. Dipper keeps the table it has when a read fails, and when a new table can't be read, lists no chain, lists one twice, holds anything but positive numbers, or would put a ceiling above `max_agreement_grt_per_30_days`. A table read while dipper runs is also held to the one read before it, and is refused when it drops a chain, moves a minimum by more than 10 times, or adds a chain above the highest minimum in use or below a tenth of the lowest: a new chain above every other would raise the ceiling of every chain the table does not list. The first table read after a start is held to none of that, because the built-in table only stands in for it: a dipper that restarts takes the published table again however far it is from the release's. So these 3 rules do not protect the first read after a start. When they refuse a table that is right, such as a correction that moves a figure by more than 10 times, restart dipper to have it take the published table, or set the ceilings in the config. A change raises the `price_ceilings_changed` alert with each ceiling before and after. The first one after a start compares with the built-in figures and says so, so it is raised at every start for as long as the published minimums differ from the release's. A table that is refused raises `suggested_minimums_refused` and a read that fails raises `suggested_minimums_fetch_failed`, and both say whether dipper is on the built-in minimums or on ones it read, and when it read them.

A ceiling set in the config always wins. `dips.max_grt_per_30_days` replaces every chain's default ceiling and `dips.fallback_max_grt_per_30_days` replaces the ceiling for chains without one of their own; each stays exactly as set, and with both set nothing follows indexer-rs. A fallback set on its own covers only the chains indexer-rs does not list: a chain it lists later leaves the fallback and gets 4 times its minimum. To put a hard limit on every chain, set `dips.max_grt_per_30_days` as well. To keep the defaults on the built-in minimums, set `suggested_minimums.enabled` to `false`. The same section takes a `url`, to read the minimums from somewhere else, and an `interval` in seconds. The per-entity ceiling is not in that file: it stays at `dips.max_grt_per_billion_entities_per_30_days`, 800 by default.

The admin JSON-RPC surface has 8 methods: 7 unauthenticated reads over requests and agreements, and 1 write, `set_indexing_target_candidates`, which requires an EIP-712 signature from an address on the operator allowlist, made for this dipper's chain and no more than 5 minutes old. The [Admin CLI](docs/dipper-cli.md) signs and sends these requests for you. `get_all_indexing_requests` answers a page at a time, oldest request first: 1,000 requests unless `limit` asks for another number, never more than 5,000, with a `next` id to pass back as `after` for the following page (`null` on the last page), and an optional `status` of `OPEN` or `CANCELED`. A health endpoint returns 200 while the worker is keeping up and 503 when it stalls.

Dipper depends on the IISA service for every fresh selection decision, and there is no fallback selection path. When IISA is unreachable or its answer can't be read, a selection is retried twice and then dropped, with the failure in the logs. With the default settings that takes about 3 minutes when IISA refuses connections, and about 9 minutes when it accepts them but never answers, as each attempt then waits out the client's timeouts and retries. The request is next re-checked by the daily pass, which skips requests less than 1 day old, so a new registration or target-count change made during an IISA outage can wait up to about 2 days for its indexers. Operators should treat a long IISA outage as a dipper outage for any change to the indexer set. Already-accepted agreements are unaffected: indexers continue indexing and collecting payment independently of IISA.

---

## Repository layout

| Path | What lives there |
|---|---|
| `bin/dipper-service` | The gateway daemon: admin RPC server, job worker, chain listener, and background services |
| `bin/dipper-cli` | The admin CLI that signs and sends requests to the service |
| `dipper-core` | Shared primitives: configuration, identifiers, and time |
| `dipper-iisa` | The HTTP client for the IISA selection service |
| `dipper-pgmq` | The Postgres-backed job queue |
| `dipper-pgregistry` | The Postgres registry of requests, agreements, and exclusions |
| `dipper-producer` | The Kafka producer emitting agreement lifecycle events |
| `dipper-rpc` | The admin JSON-RPC and indexer gRPC definitions, plus the signed agreement types |

Day-to-day commands live in the [justfile](./justfile): `just fmt`, `just check`, `just test-unit`, and `just test-it` cover formatting, lints, and tests, and `just install-git-hooks` sets up the optional formatting hook. Formatting needs the nightly Rust toolchain, building needs `protoc`, and the integration tests need Postgres.
