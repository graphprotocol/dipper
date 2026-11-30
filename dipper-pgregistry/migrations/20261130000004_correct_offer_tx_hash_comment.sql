-- The migration that added offer_tx_hash says nothing relies on it. That has since changed, and an
-- applied migration can't be edited, so the column itself now says so.
COMMENT ON COLUMN dipper_reg_indexing_agreements.offer_tx_hash IS
    'The transaction that put the offer on chain. Not only for debugging: an expired agreement with none is read as dipper failing to land the offer, so its indexer is not held to have missed it.';
