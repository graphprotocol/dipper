-- Cancels duplicate open indexing requests, so that only 1 is left for each requester, subgraph and
-- chain. Migration 20260512000000 adds an index that allows no duplicates and fails while any are
-- stored, so staging and testnet operators run this by hand, once, before applying it. A local
-- network has nothing to cancel, as its data is wiped on every deploy.
--
-- If that migration has already failed, also drop the unfinished index it leaves behind,
-- uniq_open_indexing_requests, or the next start takes the migration as done without it.
--
-- Of each group it keeps the request updated last and cancels the others. Dipper then starts
-- cancelling any accepted agreement under a request this cancelled, but it can't cancel on chain one
-- made before migration 20260616000000 added terms_version_hash: an operator has to end that one.
-- Running this again does nothing unless new duplicates have been stored.

BEGIN;

WITH ranked AS (
    SELECT
        id,
        updated_at,
        row_number() OVER (
            PARTITION BY requested_by, deployment_id, deployment_chain_id
            ORDER BY updated_at DESC, id ASC
        ) AS rn
    FROM dipper_reg_indexing_requests
    WHERE status = 0
)
UPDATE dipper_reg_indexing_requests
SET status = 1,
    updated_at = now()
WHERE id IN (SELECT id FROM ranked WHERE rn > 1);

COMMIT;
