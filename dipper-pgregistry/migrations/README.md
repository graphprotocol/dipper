# Registry migrations

These files build dipper's main tables: indexing requests, the agreements made with indexers for them, and what dipper needs to remember between restarts. Dipper runs each of them once, in order, when it starts.

A migration that a database has already run can't be edited, comments included: dipper compares each file with the copy it ran and refuses to start if they differ. So the descriptions of the older files live here, and corrections go in a new migration. Open a new migration with a comment that says what it does and why, and add it to this list. The job queue's migrations have a list of their own, but share their version numbers with these, so no version may be used twice.

| Migration | What it does |
|---|---|
| `20241030232440_dipper_reg_init` | Creates the first tables: indexing requests, the agreements made for them, and receipts for the work indexers reported (since dropped). |
| `20260113000000_add_agreements_indexer_status_index` | Speeds up finding agreements by indexer and by subgraph, and stops an indexer having 2 active agreements for 1 subgraph. |
| `20260114045426_add_indexer_denylist_table` | Creates the denylist: the indexers an operator has ruled out of selection. |
| `20260123000000_enhance_indexer_denylist` | Gives each denial an end, a reason and the name of who made it, and adds `deny_indexer` and `undeny_indexer` for operators. |
| `20260205000000_add_num_candidates_to_indexing_requests` | Records how many indexers each request wants: 3 unless it says otherwise. |
| `20260206000000_add_accepted_on_chain_status` | Counts an agreement confirmed on chain as active, so its indexer isn't offered the same subgraph again. |
| `20260206100000_remove_accepted_rejected_statuses` | Removes the 2 statuses of an off-chain accept or reject step that no longer exists, converting any rows that had them. |
| `20260207000000_migrate_voucher_to_rca` | Empties the agreements and receipts tables, as the format of the agreed terms changed before DIPs was in use. |
| `20260213000000_add_chain_listener_state` | Stores how far dipper has read each chain, so it carries on from there after a restart. |
| `20260214000000_add_deadline_index` | Speeds up finding offers whose deadline has passed. |
| `20260218000000_liveness_tracking` | Records how far each agreement's indexer has synced its subgraph and when that last changed, to spot one that has stopped. |
| `20260220000000_add_rejection_reason` | Records why an indexer rejected an agreement, so one that refused the price can be asked again sooner than the rest. |
| `20260318000000_add_pending_cancellations` | Records agreements to cancel only once their replacement is confirmed on chain, so a subgraph isn't left short of indexers. |
| `20260319000000_add_block_timestamp_to_chain_listener_state` | Stores the time of the last block read, so offers expire by the chain's clock rather than the server's. |
| `20260331000000_add_on_chain_id_to_agreements` | Adds each agreement's on-chain id. |
| `20260402000000_agreement_on_chain_id_primary_key` | Makes the on-chain id the main id of an agreement and keeps the old one as `nonce_uuid`. |
| `20260408000000_rename_voucher_to_terms` | Renames the agreements' `voucher` column to `terms`, and rebuilds the index on deadlines to match. |
| `20260413000000_add_offer_tx_hash` | Records the transaction that put an agreement's offer on chain. Its note that nothing relies on this is out of date. |
| `20260430000000_add_last_processed_id_to_chain_listener_state` | Records the last agreement read within a block, so dipper can carry on partway through a block with many changes. |
| `20260512000000_unique_open_indexing_requests` | Allows only 1 open request for each requester, subgraph and chain. |
| `20260512000001_drop_pending_cancellations_indexing_request_id` | Removes a column of the pending cancellations that nothing used. |
| `20260616000000_add_terms_version_hash` | Stores the hash of an agreement's terms, which cancelling it on chain requires. |
| `20260706000000_add_event_emission_tracking` | Records what dipper must announce about each agreement and whether it has, so a crash loses no announcement, and flags requests that are short of indexers. |
| `20260708000000_add_created_by_indexer_index` | Speeds up counting the offers each indexer has open, which limits how many dipper sends. |
| `20260708000001_drop_indexing_receipts` | Drops the receipts table, which belonged to an abandoned off-chain payment design. |
| `20260824000000_add_kafka_consumer_offsets` | Stores how far dipper has read Studio's indexing requests, so it carries on from there after a restart. |
| `20261002000000_add_cancelling_status` | Tracks agreements that dipper is ending, which it keeps cancelling until the chain confirms the end. |
| `20261005000000_add_cancel_ended_seen_at` | Records when dipper first saw that such an agreement had ended, which gives it an hour to learn how. |
| `20261005000001_add_abandoned_flag` | Marks agreements being cancelled because their indexer stopped serving them, so they end as abandoned. |
| `20261008000000_add_replacement_pending` | Marks agreements whose indexer stopped serving them and whose replacement is yet to be queued. |
| `20261030000000_add_indexer_dips_info_missing` | Records how long each indexer with an accepted agreement has failed to answer `/dips/info`. |
| `20261030000001_add_dips_info_blocked_until` | Keeps such an indexer out of selection for a while, which lapses by itself if dipper stops renewing it. |
| `20261105000000_bound_indexing_request_num_candidates` | Brings the stored number of indexers wanted to at most 100 and refuses negative ones. |
| `20261110000000_add_request_signing_times` | Stores the newest signing time accepted for each request, so a recorded request can't be sent again to undo a later one. |
| `20261110000001_add_chain_listener_set_aside_changes` | Stores on-chain changes that kept failing to apply, so dipper can retry them without holding up later ones. |
| `20261119000000_add_studio_set_aside_requests` | Keeps Studio's requests whose subgraph manifest couldn't be fetched, to apply once it can. |
| `20261120000000_add_writer_fence` | Lets only 1 dipper process write at a time, and refuses writes from any that has been replaced. |
| `20261130000000_check_indexer_denylist_addresses` | Refuses denylist addresses that dipper can't read, removes any stored, and makes the 2 operator commands say what went wrong. |
| `20261130000001_default_times_to_now` | Makes the times that the database fills in by itself right in any time zone. |
| `20261130000002_index_agreements_by_request` | Speeds up finding the agreements made for a request. |
| `20261130000003_check_stored_values` | Lists the rules stored values must keep for dipper to read them back. |
| `20261130000004_correct_offer_tx_hash_comment` | Corrects the note on the transaction that put an offer on chain. |
| `20261130000006_add_stored_value_checks` | Adds those rules as checks, except any that a row already stored breaks. |
| `20261215000000_add_last_seen_block_timestamp` | Stores the time of the newest block read as well, so a gap between it and the time every change is saved up to shows changes failing to save. |
