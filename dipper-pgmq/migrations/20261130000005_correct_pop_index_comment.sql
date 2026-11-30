-- Corrects what the database says about the job queue's index. The migrations that added and
-- reordered it say it keeps pop() index-only, which it doesn't, and an applied migration can't be
-- edited, so the index itself now carries the right note.
COMMENT ON INDEX pgmq_index_on_status_priority_created_at IS
    'Gives pop() the next job in order without a sort. Not index-only: pop() also reads each row it passes, for scheduled_for and to lock it.';
