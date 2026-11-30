-- Cancels duplicate open indexing requests, so that only 1 is left for each requester, subgraph and
-- chain. Migration 20260512000000 adds an index that allows no duplicates and fails while any are
-- stored, so staging and testnet operators run this by hand, once, before applying it. A local
-- network has nothing to cancel, as its data is wiped on every deploy.
--
-- Of each group it keeps the request updated last and cancels the others. Dipper then cancels, on
-- chain, any accepted agreement under a request this cancelled. Running it again does nothing.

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
