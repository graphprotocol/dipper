-- Corrects what the database says about an agreement's offer_tx_hash. The migration that added the
-- column says nothing relies on it, which has since changed, and an applied migration can't be
-- edited, so the column itself now carries the right note.
COMMENT ON COLUMN dipper_reg_indexing_agreements.offer_tx_hash IS
    'The transaction that put the offer on chain. Not only for debugging: an expired agreement with none is read as dipper failing to land the offer, so its indexer is not held to have missed it.';
