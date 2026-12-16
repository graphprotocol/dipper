use std::{env, path::PathBuf, sync::Arc};

use async_signal::{Signal, Signals};
use dipper_iisa::{self as iisa};
use dipper_producer::events::{
    SubgraphIndexingAgreementEventsProducer, SubgraphIndexingAgreementsEventsEmitter,
};
use futures_lite::StreamExt;
use thegraph_core::alloy::signers::local::PrivateKeySigner;
use tokio::task::JoinSet;
use tracing_subscriber::{
    EnvFilter, Layer as _, filter::LevelFilter, layer::SubscriberExt as _,
    util::SubscriberInitExt as _,
};

use self::{
    config::DEFAULT_MAX_CANDIDATES, registry::RegistryProvider, signing::eip712::Eip712Signer,
    worker::queue::QueueImpl,
};
use crate::config::EventStreamingConfig;

mod admin_rpc_server;
mod alerts;
mod cancel_dispatch;
mod chain_client;
mod config;
mod db;
mod health;
mod indexer_addresses;
mod indexer_rpc_client;
mod log_text;
mod network;
mod new_key_wait;
mod price_ceilings;
mod registry;
mod request_chain_check;
mod set_indexing_target;
mod signing;
mod startup;
mod stop_handle;
mod supervisor;
mod telemetry;
#[cfg(test)]
mod test_support;
mod tls;
mod worker;
mod writer;

#[global_allocator]
static ALLOC: snmalloc_rs::SnMalloc = snmalloc_rs::SnMalloc;

/// Extra attempts to fetch the RecurringCollector EIP-712 domain at startup after the first,
/// to ride out a transient RPC blip before dipper refuses to run. Each attempt already fails
/// over across every configured provider with its own backoff.
const RCA_DOMAIN_FETCH_MAX_RETRIES: u32 = 5;

/// Extra attempts to fetch the initial indexer URL snapshot after the first. The fetch runs
/// before the admin RPC port (the readiness probe's target) opens, so retrying forever on a
/// stalled subgraph would leave the pod hanging unready with no restart; exit visibly instead.
const INDEXER_URLS_FETCH_MAX_RETRIES: u32 = 5;

/// Total budget for the teardown, from shutdown being requested to the last task draining. It sits
/// above the stop sequence's own ceiling, [`TEARDOWN_CEILING`], and below the pod's 90s grace.
const TEARDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(75);

/// How long the worker may take to finish its running jobs once it stops taking new ones. A job
/// still running then is cut off and runs again on the next start. A job (of up to 420s) can be cut
/// off at any point anyway, so it must be safe to re-run.
const WORKER_DRAIN: std::time::Duration = std::time::Duration::from_secs(45);

/// The stop sequence's ceiling: the worker's drain and cut-off, then 5 steps in turn, each capped at
/// [`STOP_STEP_TIMEOUT`]: the services the jobs read from, the health endpoint, the event flush, the
/// DB pool, and the writer's handover.
const TEARDOWN_CEILING: std::time::Duration = std::time::Duration::from_secs(
    WORKER_DRAIN.as_secs()
        + worker::service::CUT_OFF_WAIT.as_secs()
        + 5 * STOP_STEP_TIMEOUT.as_secs(),
);

// The sequence must end before the supervisor stops waiting for it.
const _: () = assert!(TEARDOWN_CEILING.as_secs() < TEARDOWN_GRACE.as_secs());

/// How long to wait for one stop step before moving on without it. Every step of the sequence is
/// capped by this, giving the whole sequence a ceiling that holds however badly a single service
/// misbehaves, which is what keeps shutdown inside `TEARDOWN_GRACE`.
const STOP_STEP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

#[tokio::main]
#[expect(
    clippy::expect_used,
    clippy::too_many_lines,
    reason = "predates this lint; fix when next touched"
)]
pub async fn main() -> anyhow::Result<()> {
    // Before anything opens a TLS connection: see `tls`.
    tls::install_crypto_provider();

    // Load the configuration first, since logging needs it to know where to send alerts. Every
    // argument is a config file, merged in order: see `config::load_from_files`.
    let conf_paths: Vec<PathBuf> = env::args_os().skip(1).map(PathBuf::from).collect();
    let conf = match config::load_from_files(&conf_paths) {
        Ok(conf) => conf,
        Err(err) => {
            eprintln!("Failed to load config: {err}");
            eprintln!("Usage: dipper-service <config.json> [more config files, merged in order]");
            std::process::exit(2);
        }
    };

    // The metrics recorder goes in before logging, so the log layer counting tagged lines sees
    // every one of them. Without the health server nothing could read the metrics, so none are
    // recorded then.
    let metrics_handle = if conf.health.enabled {
        Some(telemetry::install()?)
    } else {
        None
    };

    // Set up logging, as plain text or as JSON per `logging.format`, with no colour codes, so log
    // stores can search it. Alerts see warnings and errors whatever the log level is set to, and
    // every line tagged with an `event` is counted for the metrics.
    let log_output = log_layer(
        conf.logging.format,
        log_filter(env::var(EnvFilter::DEFAULT_ENV).ok().as_deref()),
        std::io::stdout,
    );
    tracing_subscriber::registry()
        .with(log_output)
        .with(alerts::layer(&conf.alerts).map(|layer| layer.with_filter(LevelFilter::WARN)))
        .with(telemetry::EventCounter.with_filter(telemetry::TaggedEvents))
        .init();
    tracing::debug!(conf=?conf, "configuration loaded");
    let left_out = conf.alerts.default_events_left_out();
    if conf.alerts.slack_webhook_url.is_some() && !left_out.is_empty() {
        tracing::warn!(
            ?left_out,
            "alerts.events leaves out events alerted on by default; remove it from the config to \
             alert on every default event"
        );
    }

    // Reject a config the protocol-managed path can't run with before building
    // anything from it.
    if let Err(err) = conf.dips.validate() {
        anyhow::bail!("invalid dips agreement config: {err}");
    }
    if let Some(events_conf) = &conf.event_streaming_config
        && let Err(err) = events_conf.validate()
    {
        anyhow::bail!("invalid event streaming config: {err}");
    }
    if let Some(consumer_conf) = &conf.indexing_request_consumer
        && let Err(err) = consumer_conf.validate()
    {
        anyhow::bail!("invalid indexing request consumer config: {err}");
    }
    if let Some(warning) = conf.consumer_requester_warning() {
        tracing::warn!("{warning}");
    }
    if let Err(err) = conf.health.validate(conf.admin_rpc.listen_addr) {
        anyhow::bail!("invalid health config: {err}");
    }
    if let Some(liveness_conf) = &conf.liveness_checker
        && let Err(err) = liveness_conf.validate()
    {
        anyhow::bail!("invalid liveness checker config: {err}");
    }
    if let Err(err) = conf.request_chain_check.validate() {
        anyhow::bail!("invalid request chain check config: {err}");
    }
    if let Some(watcher_conf) = &conf.dips_info_watcher
        && let Err(err) = watcher_conf.validate()
    {
        anyhow::bail!("invalid DIPs info watcher config: {err}");
    }
    if let Err(err) = conf.suggested_minimums.validate() {
        anyhow::bail!("invalid suggested minimums config: {err}");
    }
    if let Err(err) = conf.validate_chain_listener() {
        anyhow::bail!("invalid chain listener config: {err}");
    }
    if let Err(err) = conf.validate_expiration_and_reassignment() {
        anyhow::bail!("invalid config: {err}");
    }
    // Before connecting, so a pool too small for the worker loops is refused at once rather
    // than after the RPC, database and indexer URL startup steps.
    if let Err(err) = conf.validate_db_pool() {
        anyhow::bail!("invalid config: {err}");
    }
    // 1 line for each background service that will not run, so none is off unnoticed.
    for off in conf.background_services_off() {
        off.log();
    }

    // TODO: Decouple the config file format from the internal representation
    let (agreement_conf, pricing_table) = conf.dips.into();

    // Clones for services that outlive the worker's move of `agreement_conf`;
    // they need the manager address for cancel dispatch.
    let chain_listener_agreement_conf = agreement_conf.clone();
    let liveness_agreement_conf = agreement_conf.clone();
    let escrow_reconciler_agreement_conf = agreement_conf.clone();
    let cancel_retry_agreement_conf = agreement_conf.clone();
    let reassignment_agreement_conf = agreement_conf.clone();

    // Canonical chain id and RecurringCollector address, read once and shared by the
    // admin signer, the gRPC proposal signer, and the on-chain chain client so their
    // EIP-712 domains and on-chain calls can't drift to different values.
    let chain_id = conf.signer.chain_id;
    let recurring_collector = agreement_conf.recurring_collector;

    // The chain client is mandatory: dipper signs RCAs under the RecurringCollector's EIP-712
    // domain and settles offers on-chain, so a deployed contract and reachable RPC are required.
    // Fetch the domain (EIP-5267) with retries, then refuse to start rather than sign unverified.
    let chain_client_conf = match &conf.chain_client {
        Some(cfg) if cfg.enabled => cfg.clone(),
        _ => anyhow::bail!(
            "chain_client must be enabled with at least one RPC provider and a deployed \
             recurring_collector: dipper fetches the RecurringCollector EIP-712 domain \
             on-chain and cannot sign agreements without it"
        ),
    };
    if let Err(err) = chain_client_conf.validate() {
        anyhow::bail!("invalid chain client config: {err}");
    }
    let rca_domain = {
        let cfg = &chain_client_conf;
        let mut attempt: u32 = 0;
        loop {
            match chain_client::fetch_rca_eip712_domain(cfg, chain_id, recurring_collector).await {
                Ok(domain) => break domain,
                Err(err) if attempt < RCA_DOMAIN_FETCH_MAX_RETRIES => {
                    attempt += 1;
                    let delay = std::time::Duration::from_secs(2u64.pow(attempt.min(5)));
                    tracing::warn!(
                        attempt,
                        delay_secs = delay.as_secs(),
                        error = %err,
                        "RCA EIP-712 domain fetch failed, retrying"
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(err) => anyhow::bail!(
                    "failed to fetch the RecurringCollector EIP-712 domain after {} attempts \
                     across all configured RPC providers: {err}",
                    RCA_DOMAIN_FETCH_MAX_RETRIES + 1
                ),
            }
        }
    };
    let rca_domain = Arc::new(std::sync::RwLock::new(rca_domain));

    // Shared shutdown coordination. A signal or an unexpected task exit both drive
    // the same graceful stop sequence below.
    let shutdown = supervisor::Shutdown::new();

    // Background refresh so a running dipper follows an in-place contract upgrade
    // without a restart. Built here but spawned into the task tree below, with a
    // stop handle, so it shares the shutdown of every other long-running task.
    let (domain_refresh_handle, domain_refresh_service) = {
        let cfg = chain_client_conf.clone();
        let rca_domain = Arc::clone(&rca_domain);
        let interval = cfg.domain_refresh_interval;
        network::service::domain_refresh::new(interval, move || {
            let cfg = cfg.clone();
            let rca_domain = Arc::clone(&rca_domain);
            async move {
                chain_client::refresh_rca_eip712_domain(
                    &cfg,
                    chain_id,
                    recurring_collector,
                    &rca_domain,
                )
                .await
            }
        })
    };

    // Initialize the different components

    //- The wallet signer. The admin Eip712Signer is verify-only — it recovers
    //  signers from inbound admin-RPC messages. The DIPs indexer client below signs
    //  each outbound proposal, so dipper does still produce outbound signatures.
    let wallet_signer = PrivateKeySigner::from_signing_key(conf.signer.secret_key.as_ref().into());
    tracing::info!(address=%wallet_signer.address(), "Signer wallet imported");

    let signer = {
        let domain = dipper_rpc::admin::eip712_domain(chain_id);
        Arc::new(Eip712Signer::new(chain_id, domain))
    };

    //- DB connect and run migrations. Every session of the pool carries this process's token: the
    //  database refuses their writes until this process becomes the writer, just before the
    //  services start below, and again once another process has taken over (see `writer`).
    let writer_token = writer::new_token();
    let db_conn = db::connect(&conf.db, writer_token).await?;
    tracing::info!(
        db = %config::database_name(&conf.db.url),
        writer_token = %writer_token,
        "initialized DB connection pool"
    );

    // The migrations, and fencing any table they added, are work on the database as a whole,
    // done on a session of their own that the writer fence lets through.
    {
        let mut operator = db::connect_operator(&conf.db).await?;
        dipper_pgmq::run_db_migrations(&mut operator).await?;
        dipper_pgregistry::run_db_migrations(&mut operator).await?;
        db::warn_of_missing_checks(&mut operator).await?;
        writer::fence_every_table(&mut operator).await?;
        let _ = sqlx::Connection::close(operator).await;
    }
    tracing::info!("applied DB migrations");

    //- The metrics sampler: the database's reachability and the queue's depth
    let metrics_sampler = metrics_handle
        .clone()
        .map(|handle| telemetry::sampler(db_conn.clone(), handle, telemetry::SAMPLE_INTERVAL));

    //- The message queue component
    let queue = QueueImpl::new(db_conn.clone());

    //- The registry component
    let registry = RegistryProvider::new(db_conn.clone());

    //- The addresses dipper may call indexers at
    let addresses = indexer_addresses::AddressRule::new(conf.indexer_urls.allow_private_addresses);
    if conf.indexer_urls.allow_private_addresses {
        tracing::warn!(
            "indexer_urls.allow_private_addresses is on: dipper calls indexers at private \
             addresses too, which only a local network should allow"
        );
    }

    //- The indexer client component (signs each outbound proposal; see DipsIndexerClient).
    let indexer_client = indexer_rpc_client::DipsIndexerClient::with_config(
        conf.indexer_client,
        wallet_signer.clone(),
        rca_domain.clone(),
        addresses,
    );

    //- The network services
    let (indexer_urls_handle, indexer_urls_service) = {
        let subgraph_endpoint = conf.indexer_urls.subgraph_endpoint;
        let api_key = conf.indexer_urls.api_key.map(|key| key.into_inner());

        // Fetch the initial snapshot with bounded exponential-backoff retries.
        // The subgraph may be temporarily unavailable (e.g. during a chain halt).
        let init_snapshot = {
            let client = reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .build()
                .expect("failed to build HTTP client");
            let mut attempt: u32 = 0;
            loop {
                match network::service::indexer_urls::fetch_allowed(
                    &client,
                    &subgraph_endpoint,
                    api_key.as_deref(),
                    addresses,
                )
                .await
                {
                    Ok(allowed) if !allowed.snapshot.is_empty() => break allowed.snapshot,
                    Ok(allowed) if conf.indexer_urls.allow_empty_at_startup => {
                        tracing::warn!(
                            "{}; starting with an empty snapshot (network.allow_empty_at_startup)",
                            allowed.none_left()
                        );
                        break allowed.snapshot;
                    }
                    // An empty snapshot is useless at startup (no offer can be
                    // sent) and usually means a wrong endpoint: retry like an
                    // error. The refresh loop tolerates empties separately.
                    result => {
                        let err = match result {
                            Ok(allowed) => anyhow::anyhow!(allowed.none_left()),
                            Err(err) => err,
                        };
                        if attempt < INDEXER_URLS_FETCH_MAX_RETRIES {
                            attempt += 1;
                            let delay = std::time::Duration::from_secs(2u64.pow(attempt.min(5)));
                            tracing::warn!(
                                attempt,
                                delay_secs = delay.as_secs(),
                                error = %err,
                                "initial indexer URLs fetch failed, retrying"
                            );
                            tokio::time::sleep(delay).await;
                        } else {
                            anyhow::bail!(
                                "failed to fetch a non-empty initial indexer URL snapshot \
                                 after {} attempts: {err}",
                                INDEXER_URLS_FETCH_MAX_RETRIES + 1
                            )
                        }
                    }
                }
            }
        };

        network::service::indexer_urls::new(
            network::service::indexer_urls::Ctx {
                endpoint: subgraph_endpoint,
                api_key,
                update_interval: conf.indexer_urls.update_interval,
                addresses,
            },
            init_snapshot,
        )
    };
    tracing::info!("initialized indexer URLs service");

    //- The network provider component
    let network_provider =
        network::provider::NetworkProviderService::new(indexer_urls_handle.clone());

    //- The IISA HTTP client
    // Verify IISA is reachable before accepting traffic (deployment ordering)
    // Retry a few times to handle momentary network issues during startup
    let iisa_config = iisa::HttpClientConfig {
        request_timeout: conf.iisa.request_timeout,
        connect_timeout: conf.iisa.connect_timeout,
        max_retries: conf.iisa.max_retries,
        push_token: conf.iisa.push_token.as_ref().map(|t| t.0.clone()),
    };
    let iisa_client =
        iisa::HttpIisaClient::with_config(conf.iisa.endpoint.to_string(), iisa_config);
    startup::wait_for_iisa(&conf.iisa.endpoint, conf.iisa.startup_wait, || {
        iisa_client.health_check()
    })
    .await?;

    //- The graph networks registry (maps chain IDs to canonical network names)
    let networks_registry = Arc::new(
        graph_networks_registry::NetworksRegistry::from_latest_version()
            .await
            .expect("Failed to fetch graph networks registry"),
    );
    tracing::info!(
        version=%networks_registry.version,
        networks=%networks_registry.networks.len(),
        "loaded graph networks registry"
    );

    let additional_networks = Arc::new(conf.additional_networks);

    //- The check that refuses indexing requests for a chain their subgraph doesn't index
    let request_chain_check: Arc<dyn request_chain_check::RequestChainCheck> =
        if conf.request_chain_check.enabled {
            tracing::info!(
                ipfs = %conf.request_chain_check.ipfs_host(),
                "checking each indexing request's chain against its subgraph manifest"
            );
            Arc::new(request_chain_check::ManifestChainCheck::new(
                &conf.request_chain_check,
                Arc::clone(&networks_registry),
                Arc::clone(&additional_networks),
            )?)
        } else {
            tracing::warn!(
                "request_chain_check is disabled: indexing requests are accepted for any chain"
            );
            Arc::new(request_chain_check::SkipChainCheck)
        };

    // Logged here and not with the other start-up notes, since it takes the chains' names.
    let table_prices_above_ceilings = {
        let (agreement_conf, table) = (Arc::clone(&agreement_conf), Arc::clone(&pricing_table));
        let (registry, additional) = (networks_registry.clone(), additional_networks.clone());
        move || {
            let chain_name = |chain| worker::resolve_chain_name(chain, &registry, &additional);
            worker::table_prices_above_ceilings(&agreement_conf, &table, chain_name)
        }
    };
    for note in table_prices_above_ceilings() {
        tracing::warn!("{note}");
    }

    // Keeps the default price ceilings in step with indexer-rs. Left out when it is switched
    // off, or when the config sets both ceilings and so leaves it nothing to keep in step.
    let follows = agreement_conf.base_price_ceilings.follows_minimums();
    let suggested_minimums_service = (conf.suggested_minimums.enabled && follows).then(|| {
        network::service::suggested_minimums::new(network::service::suggested_minimums::Ctx {
            ceilings: Arc::clone(&agreement_conf.base_price_ceilings),
            max_agreement_grt_per_30_days: agreement_conf.max_agreement_grt_per_30_days(),
            url: conf.suggested_minimums.url.clone(),
            interval: conf.suggested_minimums.interval,
            table_prices_above_ceilings: Box::new(table_prices_above_ceilings),
        })
    });

    // Application services

    //- The chain client (for on-chain transactions). Required: presence validated above.
    //  Kept concrete as well, for the escrow reconciler's reads of the manager.
    let alloy_chain_client = {
        let cfg = conf
            .chain_client
            .as_ref()
            .expect("chain_client presence validated at startup");
        // Extract the secret key bytes from the signer config
        let secret_bytes: [u8; 32] = conf.signer.secret_key.as_ref().to_bytes().into();
        let client = chain_client::AlloyChainClient::new(
            cfg,
            chain_id,
            recurring_collector,
            agreement_conf.recurring_agreement_manager(),
            &secret_bytes,
            Arc::new(writer::WriterGate::new(
                db::broadcast_check_pool(&db_conn),
                writer_token,
            )),
        )
        .expect("Failed to create AlloyChainClient");
        tracing::info!(
            chain_id,
            "initialized AlloyChainClient for on-chain transactions"
        );
        Arc::new(client)
    };
    let chain_client: Arc<dyn chain_client::ChainClient + Send + Sync> = alloy_chain_client.clone();

    //- Protocol-managed mode requires dipper's signer to hold AGREEMENT_MANAGER_ROLE on
    //  the manager; without it every offer and cancel reverts on-chain. Fail fast at
    //  startup instead of discovering the missing grant one reverted offer at a time.
    if let Some(cfg) = conf.chain_client.as_ref().filter(|cfg| cfg.enabled) {
        let manager = agreement_conf.recurring_agreement_manager();
        chain_client::verify_signer_has_agreement_manager_role(
            cfg,
            manager,
            wallet_signer.address(),
        )
        .await
        .map_err(|err| anyhow::anyhow!("AGREEMENT_MANAGER_ROLE preflight failed: {err}"))?;
    }

    //- The entity count cache (shared with worker jobs for optimistic fee estimation)
    let entity_count_cache = network::service::entity_count_cache::new_cache();
    // The listener's settings and the subgraph it polls, when it is to run.
    let running_chain_listener = conf.chain_listener.as_ref().and_then(|cl_conf| {
        cl_conf
            .running_endpoint()
            .map(|endpoint| (cl_conf, endpoint.clone()))
    });
    //- Dipper sends no offers until indexers have had time to learn its key was granted.
    let new_key_wait = {
        let api_key = running_chain_listener
            .as_ref()
            .and_then(|(cl_conf, _)| cl_conf.subgraph_api_key.clone())
            .map(|key| key.into_inner());
        new_key_wait::read(
            running_chain_listener
                .as_ref()
                .map(|(_, endpoint)| endpoint),
            api_key.as_deref(),
            chain_client::agreement_manager_role(),
            wallet_signer.address(),
            conf.signer.new_key_wait,
            new_key_wait::READ_WAIT,
        )
        .await
    };
    // Spawned into the task tree below rather than detached, so a dead cache
    // restarts the process instead of quietly serving stale entity counts.
    let entity_count_service = running_chain_listener.as_ref().map(|(cl_conf, endpoint)| {
        network::service::entity_count_cache::new(network::service::entity_count_cache::Ctx {
            cache: entity_count_cache.clone(),
            endpoint: endpoint.clone(),
            api_key: cl_conf.subgraph_api_key.clone().map(|key| key.into_inner()),
            // Entity counts change slowly (once per collection epoch).
            // Refresh hourly to balance freshness and query cost.
            interval: std::time::Duration::from_secs(3600),
        })
    });

    // - The Subgraph Indexing Agreements Events emitter
    // Optional, enabled by the config
    let subgraph_indexing_agreements_events_emitter =
        create_subgraph_indexing_agreements_events_emitter(&conf.event_streaming_config).await;

    // Shared notify: worker signals the chain_listener when proposals are
    // dispatched so it switches from 300s idle polling to 5s immediately.
    let chain_listener_notify = Arc::new(tokio::sync::Notify::new());

    //- Worker liveness watermark, shared with the health endpoint below.
    let worker_liveness = health::Liveness::new();

    // IISA's DIPs-accepting set per chain, shared by reassessments and the reassignment top-up.
    let dips_accepting_cache = worker::DipsAcceptingCache::new(std::time::Duration::from_secs(
        agreement_conf.dips_accepting_cache_ttl_seconds(),
    ));
    let reassignment_networks = (networks_registry.clone(), additional_networks.clone());

    //- The worker service
    let (worker_handle, worker_service) = {
        // The pool was sized against the worker loops by `Config::validate_db_pool` at startup.

        // A single global reassess lock, shared across all worker loops.
        let reassess_lock = Arc::new(tokio::sync::Mutex::new(()));
        let unresponsive_breaker = Arc::new(worker::UnresponsiveBreaker::new());
        let ctx = worker::Ctx {
            queue,
            signer: signer.clone(),
            agreement_conf,
            rca_domain: rca_domain.clone(),
            pricing_table,
            registry: registry.clone(),
            network: network_provider.clone(),
            client: indexer_client,
            iisa: iisa_client.clone(),
            chain_client: chain_client.clone(),
            networks_registry,
            additional_networks,
            entity_count_cache,
            chain_listener_notify: chain_listener_notify.clone(),
            bypass_chain_clock_defenses: conf
                .chain_listener
                .as_ref()
                .map(|c| c.bypass_chain_clock_defenses)
                .unwrap_or(false),
            chain_listener_chain_id: conf.chain_listener.as_ref().map(|c| c.chain_id),
            liveness: worker_liveness.clone(),
            reassess_lock,
            unresponsive_breaker,
            dips_accepting_cache: dips_accepting_cache.clone(),
            concurrency: conf.worker_concurrency,
            new_key_wait,
            subgraph_indexing_agreements_events_emitter:
                subgraph_indexing_agreements_events_emitter.clone(),
        };
        worker::service::new(ctx)
    };
    tracing::info!("initialized Worker service");

    //- The reassignment service (optional, enabled by config)
    let reassignment_handle = match conf.reassignment {
        Some(ref reassignment_conf) if reassignment_conf.enabled => {
            let (networks_registry, additional_networks) = reassignment_networks;
            let ctx = network::service::reassignment::Ctx {
                registry: registry.clone(),
                worker_queue: worker_handle.queue().clone(),
                config: reassignment_conf.clone(),
                iisa: iisa_client.clone(),
                dips_accepting_cache,
                agreement_conf: reassignment_agreement_conf,
                networks_registry,
                additional_networks,
            };
            let (handle, service) = network::service::reassignment::new(ctx);
            Some((handle, service))
        }
        _ => None,
    };

    //- The expiration service (optional, enabled by config)
    let expiration_handle = match conf.expiration {
        Some(ref expiration_conf) if expiration_conf.enabled => {
            let ctx = network::service::expiration::Ctx {
                registry: registry.clone(),
                worker_queue: worker_handle.queue().clone(),
                config: expiration_conf.clone(),
                chain_id: conf.chain_listener.as_ref().map(|c| c.chain_id),
                bypass_chain_clock_defenses: conf
                    .chain_listener
                    .as_ref()
                    .is_some_and(|c| c.bypass_chain_clock_defenses),
            };
            let (handle, service) = network::service::expiration::new(ctx);
            Some((handle, service))
        }
        _ => None,
    };

    //- The chain listener service, on unless its config section turns it off
    // Monitors on-chain events for agreement acceptance/cancellation via subgraph
    let chain_listener_handle = match running_chain_listener {
        Some((chain_listener_conf, endpoint)) => {
            // The subgraph filters agreements by on-chain payer, which is the
            // RecurringAgreementManager contract.
            let listener_payer_address =
                chain_listener_agreement_conf.recurring_agreement_manager();

            // Create the subgraph event source
            let event_source_config = network::service::chain_events::SubgraphEventSourceConfig {
                endpoint,
                api_key: chain_listener_conf
                    .subgraph_api_key
                    .clone()
                    .map(|key| key.into_inner()),
                payer_address: listener_payer_address,
                request_timeout: chain_listener_conf.request_timeout,
                max_retries: chain_listener_conf.max_retries,
                wall_clock_skew_tolerance_secs: chain_listener_conf.wall_clock_skew_tolerance_secs,
                bypass_chain_clock_defenses: chain_listener_conf.bypass_chain_clock_defenses,
            };
            let event_source =
                network::service::chain_events::SubgraphEventSource::new(event_source_config);

            let ctx = network::service::chain_listener::Ctx {
                registry: registry.clone(),
                event_source,
                chain_client: chain_client.clone(),
                agreement_conf: chain_listener_agreement_conf.clone(),
                config: chain_listener_conf.clone(),
                chain_listener_notify: chain_listener_notify.clone(),
                subgraph_indexing_agreements_events_emitter:
                    subgraph_indexing_agreements_events_emitter.clone(),
                worker_queue: worker_handle.queue().clone(),
            };
            let (handle, service) = network::service::chain_listener::new(ctx);
            Some((handle, service))
        }
        None => None,
    };

    //- The cancel retry, always on: it alone finishes the cancels dipper starts
    let (cancel_retry_handle, cancel_retry_service) =
        network::service::cancel_retry::new(network::service::cancel_retry::Ctx {
            registry: registry.clone(),
            chain_client: chain_client.clone(),
            agreement_conf: cancel_retry_agreement_conf,
            worker_queue: worker_handle.queue().clone(),
        });

    //- The liveness checker service (optional, enabled by config)
    // Detects indexers who silently stop indexing active AcceptedOnChain agreements
    let liveness_checker_handle = match conf.liveness_checker {
        Some(ref lc_conf) if lc_conf.is_enabled() => {
            let ctx = network::service::liveness_checker::Ctx {
                registry: registry.clone(),
                worker_queue: worker_handle.queue().clone(),
                chain_client: chain_client.clone(),
                network: network_provider.clone(),
                agreement_conf: liveness_agreement_conf.clone(),
                config: lc_conf.clone(),
                addresses,
            };
            let (handle, service) = network::service::liveness_checker::new(ctx);
            Some((handle, service))
        }
        _ => None,
    };

    //- The DIPs info watcher (optional, enabled by config)
    // Alerts on, then blocks, agreement holders whose /dips/info stays unreadable
    let dips_info_watcher_handle = match conf.dips_info_watcher {
        Some(ref watcher_conf) if watcher_conf.is_enabled() => {
            let ctx = network::service::dips_info_watcher::Ctx {
                registry: registry.clone(),
                network: network_provider.clone(),
                config: watcher_conf.clone(),
                addresses,
            };
            Some(network::service::dips_info_watcher::new(ctx))
        }
        _ => None,
    };

    //- The escrow reconciler service (AgreementManager mode only)
    // Reclaims orphaned manager-owned escrow the indexer has no reason to touch.
    let escrow_reconciler_handle = if network::service::escrow_reconciler::should_run(
        conf.escrow_reconciler.as_ref(),
        &escrow_reconciler_agreement_conf,
    ) {
        let er_conf = conf.escrow_reconciler.clone().unwrap_or_default();
        let ctx = network::service::escrow_reconciler::Ctx {
            chain_client: alloy_chain_client.clone(),
            config: er_conf,
            collector: escrow_reconciler_agreement_conf.recurring_collector(),
        };
        let (handle, service) = network::service::escrow_reconciler::new(ctx);
        Some((handle, service))
    } else {
        None
    };

    //- The Studio indexing request consumer service (optional, enabled by config)
    // Reads subgraph indexing requests from Redpanda and applies them through
    // the same path as the admin RPC.
    let indexing_request_consumer_handle = match conf.indexing_request_consumer {
        Some(ref consumer_conf) if consumer_conf.enabled => {
            let ctx = network::service::indexing_request_consumer::Ctx {
                registry: registry.clone(),
                worker_queue: worker_handle.queue().clone(),
                events: subgraph_indexing_agreements_events_emitter.clone(),
                protocol_chain_id: chain_id,
                chain_check: Arc::clone(&request_chain_check),
                config: consumer_conf.clone(),
            };
            Some(network::service::indexing_request_consumer::new(ctx))
        }
        _ => None,
    };

    //- The admin RPC service
    let (admin_rpc_handle, admin_rpc_service) = {
        let config = admin_rpc_server::service::Config {
            listen_addr: conf.admin_rpc.listen_addr,
        };

        let ctx = admin_rpc_server::Ctx {
            signer: signer.clone(),
            gateway_operator_allowlist: Arc::new(conf.admin_rpc.gateway_operator_allowlist),
            max_candidates: DEFAULT_MAX_CANDIDATES,
            registry: registry.clone(),
            worker: worker_handle.queue().clone(),
            subgraph_indexing_agreements_events_emitter:
                subgraph_indexing_agreements_events_emitter.clone(),
            request_chain_check,
        };

        admin_rpc_server::service::new(config, ctx)
    };
    tracing::info!("initialized Admin RPC service");

    //- The health endpoint. On by default so the liveness probe always has an endpoint to hit;
    //  it reports 503 once the worker watermark goes stale so an orchestrator can restart a
    //  wedged worker. Bound eagerly so a bad listen address fails startup rather than going unseen.
    let health_handle = if conf.health.enabled {
        if conf.health.threshold <= worker::service::PROCESS_JOB_TIMEOUT {
            tracing::warn!(
                threshold_secs = conf.health.threshold.as_secs(),
                job_timeout_secs = worker::service::PROCESS_JOB_TIMEOUT.as_secs(),
                "health threshold is at or below the per-job timeout: a slow but healthy job can \
                 trip the liveness probe and cause spurious restarts"
            );
        }
        let (handle, addr, service) = health::new(
            conf.health.listen_addr,
            worker_liveness.clone(),
            conf.health.threshold,
            metrics_handle.clone(),
        )
        .await?;
        tracing::info!(%addr, "initialized health endpoint");
        Some((handle, service))
    } else {
        tracing::info!("health endpoint disabled by config");
        None
    };

    // Construct the task tree
    let mut task_tree = JoinSet::new();

    //- Become dipper's writer, as late as startup allows: everything above only reads. This waits
    //  while another dipper is the healthy writer. The heartbeat starts at once, so this process
    //  never looks silent while it waits, and runs until the last step of the stop below.
    let taken = writer::Takeover::new(&db_conn, writer_token, writer::holder())
        .take()
        .await?;
    let (writer_handle, heartbeat) = writer::heartbeat(
        db_conn.connect_options().as_ref().clone(),
        writer_token,
        writer::refusals(),
    );
    let heartbeat_task_handle = task_tree.spawn(heartbeat);
    tracing::debug!(task_id=%heartbeat_task_handle.id(), "Writer heartbeat started");
    taken.settle().await?;

    // Spawn the entity count cache if enabled
    let entity_count_handle = if let Some((handle, service)) = entity_count_service {
        let task_handle = task_tree.spawn(service);
        tracing::debug!(task_id=%task_handle.id(), "Entity count cache service started");
        Some(handle)
    } else {
        None
    };

    let indexer_urls_task_handle = task_tree.spawn(indexer_urls_service);
    tracing::debug!(task_id=%indexer_urls_task_handle.id(), "Indexer URLs service started");

    let worker_task_handle = task_tree.spawn(worker_service);
    tracing::debug!(task_id=%worker_task_handle.id(), "Worker service started");

    let domain_refresh_task_handle = task_tree.spawn(domain_refresh_service);
    tracing::debug!(task_id=%domain_refresh_task_handle.id(), "RCA domain refresh started");

    // Spawn the fetch of indexer-rs's suggested minimum prices if anything follows them
    let suggested_minimums_handle = if let Some((handle, service)) = suggested_minimums_service {
        let task_handle = task_tree.spawn(service);
        tracing::debug!(task_id=%task_handle.id(), "Suggested minimums service started");
        Some(handle)
    } else {
        None
    };

    // Spawn the reassignment service if enabled
    let reassignment_stop_handle = if let Some((handle, service)) = reassignment_handle {
        let task_handle = task_tree.spawn(service);
        tracing::debug!(task_id=%task_handle.id(), "Reassignment service started");
        Some(handle)
    } else {
        None
    };

    // Spawn the expiration service if enabled
    let expiration_stop_handle = if let Some((handle, service)) = expiration_handle {
        let task_handle = task_tree.spawn(service);
        tracing::debug!(task_id=%task_handle.id(), "Expiration service started");
        Some(handle)
    } else {
        None
    };

    // Spawn the liveness checker service if enabled
    let liveness_checker_stop_handle = if let Some((handle, service)) = liveness_checker_handle {
        let task_handle = task_tree.spawn(service);
        tracing::debug!(task_id=%task_handle.id(), "Liveness checker service started");
        Some(handle)
    } else {
        None
    };

    // Spawn the DIPs info watcher if enabled
    let dips_info_watcher_stop_handle = if let Some((handle, service)) = dips_info_watcher_handle {
        let task_handle = task_tree.spawn(service);
        tracing::debug!(task_id=%task_handle.id(), "DIPs info watcher started");
        Some(handle)
    } else {
        None
    };

    // Spawn the chain listener service if enabled
    let chain_listener_stop_handle = if let Some((handle, service)) = chain_listener_handle {
        let task_handle = task_tree.spawn(service);
        tracing::debug!(task_id=%task_handle.id(), "Chain listener service started");
        Some(handle)
    } else {
        None
    };

    let cancel_retry_task_handle = task_tree.spawn(cancel_retry_service);
    tracing::debug!(task_id=%cancel_retry_task_handle.id(), "Cancel retry service started");

    // Spawn the escrow reconciler service if enabled
    let escrow_reconciler_stop_handle = if let Some((handle, service)) = escrow_reconciler_handle {
        let task_handle = task_tree.spawn(service);
        tracing::debug!(task_id=%task_handle.id(), "Escrow reconciler service started");
        Some(handle)
    } else {
        None
    };

    // Spawn the indexing request consumer service if enabled
    let indexing_request_consumer_stop_handle =
        if let Some((handle, service)) = indexing_request_consumer_handle {
            let task_handle = task_tree.spawn(service);
            tracing::debug!(task_id=%task_handle.id(), "Indexing request consumer service started");
            Some(handle)
        } else {
            None
        };

    // Spawn the health endpoint if enabled
    let health_stop_handle = if let Some((handle, service)) = health_handle {
        let task_handle = task_tree.spawn(service);
        tracing::debug!(task_id=%task_handle.id(), "Health endpoint started");
        Some(handle)
    } else {
        None
    };

    let metrics_sampler_stop_handle = if let Some((handle, service)) = metrics_sampler {
        let task_handle = task_tree.spawn(service);
        tracing::debug!(task_id=%task_handle.id(), "Metrics sampler started");
        Some(handle)
    } else {
        None
    };

    let admin_rpc_task_handle = task_tree.spawn(admin_rpc_service);
    tracing::debug!(task_id=%admin_rpc_task_handle.id(), "Admin RPC service started");

    let shutdown_coordinator = shutdown.clone();
    let signal_handler_task_handle = task_tree.spawn(async move {
        // Set when we could not register the OS signal handlers at all. We still
        // shut down cleanly, but report it so the process exits non-zero rather
        // than looking like a healthy stop.
        let mut registration_error = None;

        // Wake on either an OS signal or an unexpected critical-task exit
        // (the supervisor requests shutdown in the latter case).
        tokio::select! {
            signal = signal_task() => match signal {
                Ok(AppSignal::Shutdown) => {
                    tracing::info!("shutting down");
                }
                Err(err) => {
                    tracing::error!(error=?err, "signal handler registration failed. shutting down");
                    registration_error = Some(err);
                }
            },
            _ = shutdown_coordinator.requested_signal() => {
                tracing::warn!("shutting down due to an unexpected critical task exit");
            }
        }

        // On the crash path `signal_task` is dropped here: the library unregisters its handlers
        // without restoring the default, so a SIGTERM mid-teardown is swallowed. Accepted, as the
        // supervisor still exits within TEARDOWN_GRACE and a later SIGKILL past the grace ends it.

        // Ensure the flag is set on the signal path too, so the supervisor
        // treats the resulting service completions as a deliberate shutdown.
        shutdown_coordinator.request();

        // Stop in 2 waves, so it takes as long as the slowest service in each. First the worker
        // finishes its running jobs while what feeds or calls it stops (queued jobs wait in the
        // database); then the services those jobs read from, once no job is left.
        let mut all_stopped = true;

        let mut feeders: Vec<(&'static str, Stopping)> = vec![
            ("Admin RPC", Box::pin(async move { admin_rpc_handle.stop().await })),
            ("Cancel retry", Box::pin(async move { cancel_retry_handle.stop().await })),
        ];
        if let Some(handle) = reassignment_stop_handle {
            feeders.push(("Reassignment", Box::pin(async move { handle.stop().await })));
        }
        if let Some(handle) = expiration_stop_handle {
            feeders.push(("Expiration", Box::pin(async move { handle.stop().await })));
        }
        if let Some(handle) = liveness_checker_stop_handle {
            feeders.push(("Liveness checker", Box::pin(async move { handle.stop().await })));
        }
        if let Some(handle) = dips_info_watcher_stop_handle {
            feeders.push(("DIPs info watcher", Box::pin(async move { handle.stop().await })));
        }
        if let Some(handle) = chain_listener_stop_handle {
            feeders.push(("Chain listener", Box::pin(async move { handle.stop().await })));
        }
        if let Some(handle) = escrow_reconciler_stop_handle {
            feeders.push(("Escrow reconciler", Box::pin(async move { handle.stop().await })));
        }
        if let Some(handle) = indexing_request_consumer_stop_handle {
            feeders.push((
                "Indexing request consumer",
                Box::pin(async move { handle.stop().await }),
            ));
        }
        let (drained, feeders_stopped) = tokio::join!(
            stop_service_within(
                "Worker",
                WORKER_DRAIN + worker::service::CUT_OFF_WAIT,
                worker_handle.stop_within(WORKER_DRAIN),
            ),
            stop_services(feeders),
        );
        all_stopped &= drained && feeders_stopped;

        let mut sources: Vec<(&'static str, Stopping)> = vec![
            ("indexer URLs", Box::pin(async move { indexer_urls_handle.stop().await })),
            (
                "RCA domain refresh",
                Box::pin(async move { domain_refresh_handle.stop().await }),
            ),
        ];
        if let Some(handle) = entity_count_handle {
            sources.push(("Entity count cache", Box::pin(async move { handle.stop().await })));
        }
        if let Some(handle) = suggested_minimums_handle {
            sources.push(("Suggested minimums", Box::pin(async move { handle.stop().await })));
        }
        all_stopped &= stop_services(sources).await;

        // Stop the health endpoint last, as Kubernetes probes /health for as long as the pod runs;
        // the worker watermark froze at the start, but its staleness threshold dwarfs the ceiling.
        // The metrics sampler stops with it, as it drops a sample in progress and adds no step.
        if let Some(handle) = health_stop_handle {
            let sampler = metrics_sampler_stop_handle;
            let stop_both = async move {
                if let Some(sampler) = sampler {
                    sampler.stop().await;
                }
                handle.stop().await;
            };
            all_stopped &= stop_service("Health endpoint", stop_both).await;
        }

        // All event producers have stopped; flush buffered diagnostic events to the broker
        // before exit, capped locally like every stop step so the teardown ceiling holds even
        // if the producer's own flush timeout is later raised.
        all_stopped &= stop_service(
            "Lifecycle event flush",
            subgraph_indexing_agreements_events_emitter.flush(),
        )
        .await;

        // Closing the pool waits for every checked-out connection back, so a service we gave up
        // on would hang it and then take a confusing `PoolClosed`. Skipping it, or giving up on
        // it, costs nothing: Postgres rolls back anything open once the sockets drop.
        if all_stopped {
            all_stopped &= stop_service("DB connection pool", db_conn.close()).await;
        } else {
            tracing::warn!(
                "skipping the graceful DB pool close because a service did not stop in time"
            );
        }

        // The last step. The heartbeat ran until now, so this process never looked silent while
        // it stopped. It hands over only after a clean stop, so the next process can't take over
        // while a service of this one may still be running: it then waits out the silence.
        stop_service("Writer handover", async {
            writer_handle.finish(all_stopped).await;
        })
        .await;

        // Everything is stopped, so surface the registration failure now.
        match registration_error {
            Some(err) => Err(anyhow::Error::new(err)),
            None => Ok(()),
        }
    });
    tracing::debug!(task_id=%signal_handler_task_handle.id(), "signal handler registered");

    // Supervise the task tree. An unexpected task exit (one that happens before
    // shutdown was requested) tears the rest of the tree down and returns an
    // error so the process exits non-zero for the orchestrator to restart.
    tracing::info!("starting service");
    supervisor::supervise(task_tree, &shutdown, TEARDOWN_GRACE).await
}

/// Signals that the application can receive
enum AppSignal {
    Shutdown,
}

/// Error type for signal handler
#[derive(Debug, thiserror::Error)]
enum SignalHandlerError {
    #[error("signal receiver registration failed: {0}")]
    RegistrationFailed(std::io::Error),
}

// -------- Private app helpers --------

/// The log output layer for `format`: plain text or JSON lines, filtered by `filter` and written
/// to `writer`. JSON lines carry the event's fields, the `event` tag among them, at the top level
/// next to `timestamp`, `level`, `target` and `message`.
fn log_layer<S, W>(
    format: config::LogFormat,
    filter: EnvFilter,
    writer: W,
) -> Box<dyn tracing_subscriber::Layer<S> + Send + Sync>
where
    S: tracing::Subscriber + for<'span> tracing_subscriber::registry::LookupSpan<'span>,
    W: for<'writer> tracing_subscriber::fmt::MakeWriter<'writer> + Send + Sync + 'static,
{
    match format {
        config::LogFormat::Text => Box::new(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(writer)
                .with_filter(filter),
        ),
        config::LogFormat::Json => Box::new(
            tracing_subscriber::fmt::layer()
                .json()
                .flatten_event(true)
                .with_current_span(false)
                .with_span_list(false)
                .with_writer(writer)
                .with_filter(filter),
        ),
    }
}

/// The filter for dipper's own log output, given the value of `RUST_LOG`. Its directives are
/// used as written, skipping any that cannot be read; with none, dipper logs at info rather than
/// the library's default of errors only, so warnings and agreement changes are seen.
fn log_filter(rust_log: Option<&str>) -> EnvFilter {
    EnvFilter::builder()
        .with_default_directive(LevelFilter::INFO.into())
        .parse_lossy(rust_log.unwrap_or_default())
}

/// Stop one service, giving up after [`STOP_STEP_TIMEOUT`]. Returns whether it stopped in time,
/// naming the service when it did not so the errors it goes on to log are attributable.
async fn stop_service(name: &str, stop: impl std::future::Future<Output = ()>) -> bool {
    stop_service_within(name, STOP_STEP_TIMEOUT, stop).await
}

/// [`stop_service`] with its own time limit, for a service that is given longer to finish its
/// work, as the worker is to finish the jobs it is running.
async fn stop_service_within(
    name: &str,
    limit: std::time::Duration,
    stop: impl std::future::Future<Output = ()>,
) -> bool {
    tracing::trace!(service = name, "stopping service");
    if tokio::time::timeout(limit, stop).await.is_err() {
        tracing::warn!(
            service = name,
            timeout_secs = limit.as_secs(),
            "service did not stop in time; continuing teardown without it"
        );
        return false;
    }
    tracing::trace!(service = name, "stopped service");
    true
}

/// A service's stop, ready to run alongside others.
type Stopping = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

/// Stops `services` all at once, each capped as [`stop_service`] caps 1, and returns whether every
/// one stopped in time. A stop that panics is logged with its service's name, and its panic carried
/// on once the others have stopped, so the teardown fails as if they stopped in turn.
async fn stop_services(services: Vec<(&'static str, Stopping)>) -> bool {
    let mut stopping = tokio::task::JoinSet::new();
    let mut names = std::collections::HashMap::new();
    for (name, stop) in services {
        let task = stopping.spawn(stop_service(name, stop));
        names.insert(task.id(), name);
    }
    let mut all_stopped = true;
    let mut panicked = None;
    while let Some(stopped) = stopping.join_next().await {
        match stopped {
            Ok(in_time) => all_stopped &= in_time,
            Err(err) => {
                all_stopped = false;
                let service = names.get(&err.id()).copied().unwrap_or("unknown");
                tracing::error!(service, error = %err, "a service's stop failed");
                if err.is_panic() && panicked.is_none() {
                    panicked = Some(err.into_panic());
                }
            }
        }
    }
    if let Some(panic) = panicked {
        std::panic::resume_unwind(panic);
    }
    all_stopped
}

/// Signal handler for the application
async fn signal_task() -> Result<AppSignal, SignalHandlerError> {
    let mut signals = Signals::new([Signal::Term, Signal::Int, Signal::Quit, Signal::Abort])
        .map_err(SignalHandlerError::RegistrationFailed)?;

    while let Some(signal) = signals.next().await {
        match signal {
            Ok(signal) => {
                tracing::debug!("received signal '{:?}'", signal);
                return Ok(AppSignal::Shutdown);
            }
            Err(err) => {
                tracing::warn!(error=?err, "unexpected signal received");
            }
        }
    }

    // Fallthrough
    Ok(AppSignal::Shutdown)
}

/// Builds the events emitter from the config: disabled unless event streaming is
/// enabled with a kafka section. Enabled-without-kafka is rejected at startup by
/// `EventStreamingConfig::validate`, so that guard below is a defensive fallback.
async fn create_subgraph_indexing_agreements_events_emitter(
    config: &Option<EventStreamingConfig>,
) -> Arc<dyn SubgraphIndexingAgreementEventsProducer> {
    let Some(event_streaming_conf) = &config else {
        return Arc::new(SubgraphIndexingAgreementsEventsEmitter::disabled());
    };
    if !event_streaming_conf.enabled {
        return Arc::new(SubgraphIndexingAgreementsEventsEmitter::disabled());
    }

    let Some(kafka_config) = &event_streaming_conf.kafka else {
        tracing::warn!("Events enabled, but no Kafka config provided. Returning disabled");
        return Arc::new(SubgraphIndexingAgreementsEventsEmitter::disabled());
    };

    // The broker is connected in the background (retrying if unreachable at
    // startup), so a transient boot-time outage no longer disables events for the
    // whole run, and startup is never blocked on broker availability.
    tracing::info!("Subgraph Indexing Agreements Event streaming enabled");

    Arc::new(SubgraphIndexingAgreementsEventsEmitter::enabled(
        kafka_config.clone(),
        event_streaming_conf.event_queue_capacity.get(),
    ))
}

#[cfg(test)]
mod tests {
    use tracing_subscriber::filter::LevelFilter;

    /// A log writer capturing what it is given, for tests of the log format.
    #[derive(Clone, Default)]
    struct Captured(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Captured {
        /// Logs a stuck cancel and a debug line through `format`'s layer, returning the output.
        fn log_through(format: config::LogFormat) -> String {
            use tracing_subscriber::layer::SubscriberExt;
            let captured = Self::default();
            let writer = {
                let captured = captured.clone();
                move || captured.clone()
            };
            let layer = log_layer(format, EnvFilter::new("info"), writer);
            let subscriber = tracing_subscriber::registry().with(layer);
            tracing::subscriber::with_default(subscriber, || {
                tracing::warn!(
                    event = "agreement_cancel_stuck",
                    attempts = 3,
                    "a cancel is stuck"
                );
                tracing::debug!("below the filter");
            });
            String::from_utf8(captured.0.lock().unwrap().clone()).unwrap()
        }
    }

    #[test]
    fn json_logs_write_each_line_as_1_object_with_its_fields_at_the_top() {
        let output = Captured::log_through(config::LogFormat::Json);
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.len(), 1, "the debug line is filtered out: {output}");
        let line: serde_json::Value = serde_json::from_str(lines[0]).expect("a JSON line");
        assert_eq!(line["level"], "WARN", "{line}");
        assert_eq!(line["message"], "a cancel is stuck", "{line}");
        assert_eq!(line["event"], "agreement_cancel_stuck", "{line}");
        assert_eq!(line["attempts"], 3, "{line}");
        assert!(line["timestamp"].is_string(), "{line}");
    }

    #[test]
    fn text_logs_stay_plain_lines() {
        let output = Captured::log_through(config::LogFormat::Text);
        assert_eq!(output.lines().count(), 1, "{output}");
        assert!(!output.starts_with('{'), "{output}");
        assert!(output.contains("a cancel is stuck"), "{output}");
        assert!(
            output.contains(r#"event="agreement_cancel_stuck""#),
            "{output}"
        );
    }

    use super::{
        EnvFilter, STOP_STEP_TIMEOUT, Stopping, config, log_filter, log_layer, stop_service,
        stop_service_within, stop_services,
    };

    fn sleeping(secs: u64) -> Stopping {
        Box::pin(tokio::time::sleep(std::time::Duration::from_secs(secs)))
    }

    /// Services stopped together take as long as the slowest of them, not the sum.
    #[tokio::test(start_paused = true)]
    async fn services_stopped_together_take_as_long_as_the_slowest() {
        let started = tokio::time::Instant::now();
        let stopped = stop_services(vec![
            ("a", sleeping(1)),
            ("b", sleeping(3)),
            ("c", sleeping(2)),
        ])
        .await;
        assert!(stopped);
        assert_eq!(started.elapsed(), std::time::Duration::from_secs(3));
    }

    /// A wedged service among others is given up on at its own cap, and only the time of 1 cap
    /// passes however many are wedged.
    #[tokio::test(start_paused = true)]
    async fn wedged_services_stopped_together_cost_1_cap() {
        let wedged = || -> Stopping { Box::pin(std::future::pending::<()>()) };
        let started = tokio::time::Instant::now();
        let stopped =
            stop_services(vec![("a", wedged()), ("b", sleeping(1)), ("c", wedged())]).await;
        assert!(!stopped, "a wedged service is reported");
        assert_eq!(started.elapsed(), STOP_STEP_TIMEOUT);
    }

    /// A stop that panics among others lets the others finish, then fails the sequence, so the
    /// process can't exit as if the teardown were clean.
    #[tokio::test(start_paused = true)]
    async fn a_panicking_stop_fails_the_sequence_once_the_others_have_stopped() {
        let finished = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let others = std::sync::Arc::clone(&finished);
        let panicking: Stopping = Box::pin(async { panic!("a stop that panics") });
        let slow: Stopping = Box::pin(async move {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            others.store(true, std::sync::atomic::Ordering::SeqCst);
        });

        let outcome = tokio::spawn(stop_services(vec![("a", panicking), ("b", slow)])).await;

        assert!(
            outcome.is_err_and(|err| err.is_panic()),
            "the panic is carried on"
        );
        assert!(
            finished.load(std::sync::atomic::Ordering::SeqCst),
            "the other stop ran to its end first"
        );
    }

    /// The worker is given its own, longer, limit to finish the jobs it is running.
    #[tokio::test(start_paused = true)]
    async fn the_worker_gets_its_own_limit() {
        let limit = std::time::Duration::from_secs(45);
        assert!(stop_service_within("worker", limit, sleeping(30)).await);
        let started = tokio::time::Instant::now();
        assert!(!stop_service_within("worker", limit, sleeping(50)).await);
        assert_eq!(started.elapsed(), limit);
    }

    /// The normal path: a service that stops promptly reports success, which is
    /// what lets the graceful DB pool close go ahead.
    #[tokio::test(start_paused = true)]
    async fn stop_service_reports_success_when_the_service_stops() {
        assert!(stop_service("prompt", async {}).await);
    }

    /// A wedged service must not hold the sequence open. `stop_service` gives up
    /// after the cap and reports the failure, which is what bounds the whole
    /// teardown and keeps a SIGKILL out of reach.
    #[tokio::test(start_paused = true)]
    async fn stop_service_gives_up_on_a_wedged_service() {
        assert!(!stop_service("wedged", std::future::pending::<()>()).await);
    }

    fn level(rust_log: Option<&str>) -> Option<LevelFilter> {
        log_filter(rust_log).max_level_hint()
    }

    /// Without `RUST_LOG`, as in a deployment from the repo's manifests, warnings and the
    /// agreement changes logged at info are still written, not only errors.
    #[test]
    fn logs_at_info_when_rust_log_is_unset_or_empty() {
        assert_eq!(level(None), Some(LevelFilter::INFO));
        assert_eq!(level(Some("")), Some(LevelFilter::INFO));
    }

    #[test]
    fn a_rust_log_that_is_set_is_used_as_written() {
        for (rust_log, most) in [
            ("error", LevelFilter::ERROR),
            ("warn", LevelFilter::WARN),
            ("debug", LevelFilter::DEBUG),
            ("dipper_service=debug,warn", LevelFilter::DEBUG),
            ("off", LevelFilter::OFF),
        ] {
            assert_eq!(level(Some(rust_log)), Some(most), "{rust_log}");
        }
    }

    /// A value with no directive that can be read does not silence logging; one with some keeps
    /// those, as before.
    #[test]
    fn an_unreadable_rust_log_logs_at_info() {
        for rust_log in ["dipper_service=loud", "[{", "dipper_service=loud,[{"] {
            assert_eq!(level(Some(rust_log)), Some(LevelFilter::INFO), "{rust_log}");
        }
        assert_eq!(
            level(Some("warn,dipper_service=loud")),
            Some(LevelFilter::WARN)
        );
    }
}
