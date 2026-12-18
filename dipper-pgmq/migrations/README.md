# Job queue migrations

These files build dipper's job queue, the list of background work it has to do. Dipper runs each of them once, in order, when it starts.

A migration that a database has already run can't be edited, comments included: dipper compares each file with the copy it ran and refuses to start if they differ. So the descriptions of the older files live here, and corrections go in a new migration. Open a new migration with a comment that says what it does and why, and add it to this list. The registry's migrations have a list of their own, but share their version numbers with these, so no version may be used twice.

| Migration | What it does |
|---|---|
| `20241024135033_pgmq_init` | Creates the queue: each job, its status, how often it was tried, and when it is due. |
| `20260625000000_pop_order_by_created_at` | Adds an index for taking jobs in the order they were created, so a job put off until later keeps its place. |
| `20260707000000_add_job_priority` | Gives each job a priority, so work a person is waiting on goes ahead of large batches of background work. |
| `20261130000005_correct_pop_index_comment` | Corrects the note on the queue's index, which says taking a job needs only the index. |
| `20261216200000_add_job_keys` | Keeps a key for each job that must be pushed at most once, so a push tried again after its reply was lost adds no second job. |
