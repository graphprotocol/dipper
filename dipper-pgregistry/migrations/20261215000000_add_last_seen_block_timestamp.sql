-- Store the time of the newest block the chain listener has read, next to the time up to which it
-- has saved every change. The saved time stops while a change fails to save; the newest time read
-- keeps moving, so the gap between the 2 shows that stall.
ALTER TABLE dipper_chain_listener_state
    ADD COLUMN last_seen_block_timestamp BIGINT;

UPDATE dipper_chain_listener_state
SET last_seen_block_timestamp = last_processed_block_timestamp;

COMMENT ON COLUMN dipper_chain_listener_state.last_processed_block_timestamp IS 'Time (epoch seconds) of the block up to which every on-chain change is saved or set aside; offers expire by it';
COMMENT ON COLUMN dipper_chain_listener_state.last_seen_block_timestamp IS 'Time (epoch seconds) of the newest block the chain listener has read, whether or not the changes up to it are saved';
