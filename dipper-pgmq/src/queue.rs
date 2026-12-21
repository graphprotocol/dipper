use sqlx::{Pool, Postgres};
use time::{Duration, OffsetDateTime};

use super::{
    id::JobId,
    job::{JobGuard, JobInner},
    postgres,
};
pub use super::{listener::PgQueueListener, postgres::JobPriority};

/// The default maximum number of attempts before a job is considered as failed.
const DEFAULT_MAX_ATTEMPTS: i32 = 3;

/// How long a job this release can't read waits before it is tried again. It stays queued, since
/// it may come from a newer release that was rolled back and will be back.
const UNREADABLE_JOB_WAIT: Duration = Duration::minutes(15);

/// The `event` tag on the error logged for such a job, which dipper alerts on: the same as for any
/// other stored row a release can't read.
const UNREADABLE_JOB_EVENT: &str = "stored_row_unreadable";

/// What [`PgQueue::push_once`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushOnce {
    /// The job was pushed.
    Pushed(JobId),
    /// A job was pushed with the same key before, so nothing was: the earlier job.
    AlreadyPushed(JobId),
}

/// A PostgreSQL message queue
#[derive(Debug, Clone)]
pub struct PgQueue {
    /// The DB connection pool.
    pool: Pool<Postgres>,
    /// The maximum number of attempts before a job is considered failed
    max_attempts: i32,
}

impl PgQueue {
    /// Creates a new PostgreSQL message queue.
    pub fn new(pool: Pool<Postgres>) -> Self {
        Self {
            pool,
            max_attempts: DEFAULT_MAX_ATTEMPTS,
        }
    }

    /// Creates a queue whose jobs are retried `value` times after the first attempt fails, so `0`
    /// runs a job once and `2` runs it up to 3 times.
    pub fn with_max_retries(pool: Pool<Postgres>, value: u32) -> Self {
        let max_attempts = value.saturating_add(1).try_into().unwrap_or(i32::MAX);
        Self { pool, max_attempts }
    }
}

impl PgQueue {
    /// Counts the queue's jobs by state, for monitoring.
    pub async fn depth(&self) -> anyhow::Result<crate::postgres::QueueDepth> {
        crate::postgres::depth(&self.pool).await
    }

    /// Pushes a job into the queue. A job due now is available at once, and a notice goes out on
    /// the `pgmq_jobs_available` channel.
    pub async fn push<J, T>(&self, job: J) -> anyhow::Result<JobId>
    where
        J: Into<JobBuilder<T>>,
        T: serde::Serialize,
    {
        let JobBuilder {
            desc,
            max_attempts,
            scheduled_for,
            priority,
        } = job.into();

        let max_attempts = max_attempts.unwrap_or(self.max_attempts);
        match scheduled_for {
            None => {
                // Push the job and send the notification in a single transaction
                let mut tx = self.pool.begin().await?;
                let id = postgres::push(&mut *tx, desc, max_attempts, priority).await?;
                postgres::send_job_available_notification(&mut *tx, &id).await?;
                tx.commit().await?;
                Ok(id)
            }

            Some(scheduled_for) => {
                postgres::push_scheduled(&self.pool, desc, max_attempts, scheduled_for, priority)
                    .await
            }
        }
    }

    /// Pushes a job unless 1 was pushed with the same `key` before, even 1 that is done. The key
    /// is stored with the job in 1 transaction, so a push retried after its reply was lost finds
    /// it rather than adding a second job.
    pub async fn push_once<J, T>(&self, key: &str, job: J) -> anyhow::Result<PushOnce>
    where
        J: Into<JobBuilder<T>>,
        T: serde::Serialize,
    {
        let JobBuilder {
            desc,
            max_attempts,
            scheduled_for,
            priority,
        } = job.into();

        let max_attempts = max_attempts.unwrap_or(self.max_attempts);
        let mut tx = self.pool.begin().await?;
        let id = match scheduled_for {
            None => postgres::push(&mut *tx, desc, max_attempts, priority).await?,
            Some(scheduled_for) => {
                postgres::push_scheduled(&mut *tx, desc, max_attempts, scheduled_for, priority)
                    .await?
            }
        };
        if !postgres::claim_key(&mut *tx, key, &id).await? {
            tx.rollback().await?;
            let earlier = postgres::job_with_key(&self.pool, key)
                .await?
                .ok_or_else(|| anyhow::anyhow!("the job key {key} was taken and then removed"))?;
            return Ok(PushOnce::AlreadyPushed(earlier));
        }
        if scheduled_for.is_none() {
            postgres::send_job_available_notification(&mut *tx, &id).await?;
        }
        tx.commit().await?;
        Ok(PushOnce::Pushed(id))
    }

    /// Pulls a job from the queue. A job this release can't read is put off, with an alert, and
    /// the next is pulled instead, so it never holds up the jobs behind it.
    #[expect(
        clippy::cast_sign_loss,
        reason = "predates this lint; fix when next touched"
    )]
    pub async fn pop<T>(&self) -> anyhow::Result<Option<JobGuard<'_, T>>>
    where
        T: for<'de> serde::Deserialize<'de> + Send + Unpin + 'static,
    {
        loop {
            let mut tx = self.pool.begin().await?;
            let Some(job) = postgres::pop(tx.as_mut()).await? else {
                return Ok(None);
            };
            let desc = match serde_json::from_str(&job.descriptor) {
                Ok(desc) => desc,
                Err(err) => {
                    let retry_at = OffsetDateTime::now_utc() + UNREADABLE_JOB_WAIT;
                    postgres::reschedule(tx.as_mut(), &job.id, retry_at).await?;
                    tx.commit().await?;
                    tracing::error!(
                        event = UNREADABLE_JOB_EVENT,
                        job = %job.id,
                        error = %err,
                        %retry_at,
                        "this release can't read a queued job, so the job waits; run a release \
                         that can read it, or delete it from pgmq_queue"
                    );
                    continue;
                }
            };
            let job = JobInner {
                id: job.id,
                created_at: job.created_at,
                updated_at: job.updated_at,
                desc,
                max_attempts: job.max_attempts as u32,
                failed_attempts: job.attempt_count as u32,
            };
            return Ok(Some(JobGuard::new(tx, job)));
        }
    }

    /// Subscribes to the `pgmq_jobs_available` channel
    pub async fn subscribe(&self) -> anyhow::Result<PgQueueListener> {
        PgQueueListener::new(&self.pool).await
    }

    /// The serialized descriptor of every job not yet done: queued, waiting to retry, or running.
    pub async fn unfinished_descriptors(&self) -> anyhow::Result<Vec<String>> {
        postgres::unfinished_descriptors(&self.pool).await
    }

    /// Clears the queue
    pub async fn clear(&self) -> anyhow::Result<()> {
        postgres::clear(&self.pool).await
    }
}

pub struct JobBuilder<T> {
    /// The job descriptor
    desc: T,
    /// The maximum number of attempts before a job is considered failed
    max_attempts: Option<i32>,
    /// The scheduled time for the job
    scheduled_for: Option<OffsetDateTime>,
    /// The scheduling priority; defaults to `Background`.
    priority: JobPriority,
}

impl<T> JobBuilder<T> {
    /// Creates a new job input
    pub fn new(desc: T) -> Self {
        Self {
            desc,
            max_attempts: None,
            scheduled_for: None,
            priority: JobPriority::default(),
        }
    }

    /// Sets the scheduling priority; `pop()` serves higher priority first.
    pub fn priority(mut self, priority: JobPriority) -> Self {
        self.priority = priority;
        self
    }

    /// Sets how many times the job is retried after its first attempt fails before it counts as
    /// failed, so `0` runs it once and `2` up to 3 times.
    pub fn max_retries(mut self, value: u32) -> Self {
        self.max_attempts = Some(value.saturating_add(1).try_into().unwrap_or(i32::MAX));
        self
    }

    /// Sets the scheduled time for the job
    pub fn schedule_at(mut self, schedule: OffsetDateTime) -> Self {
        self.scheduled_for = Some(schedule);
        self
    }
}

impl<T> From<T> for JobBuilder<T>
where
    T: serde::Serialize,
{
    fn from(desc: T) -> Self {
        Self::new(desc)
    }
}
