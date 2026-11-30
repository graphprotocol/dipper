-- Speeds up finding the agreements made for an indexing request, which every reassessment does.
-- Without this index each lookup read the whole agreements table, which only grows.
SET LOCAL lock_timeout = '5s'; -- a busy table fails this start, rather than hang it
CREATE INDEX idx_agreements_indexing_request
    ON dipper_reg_indexing_agreements (indexing_request_id);
