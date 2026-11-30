-- The migrations that added and reordered this index say it keeps pop() index-only. An applied
-- migration can't be edited, so the index itself now says what it does.
COMMENT ON INDEX pgmq_index_on_status_priority_created_at IS
    'Gives pop() the next job in order without a sort. Not index-only: pop() also reads each row it passes, for scheduled_for and to lock it.';
