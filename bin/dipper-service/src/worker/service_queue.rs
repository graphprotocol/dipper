use std::collections::HashSet;

use async_trait::async_trait;
use dipper_core::ids::{IndexingAgreementId, IndexingRequestId};
use thegraph_core::{DeploymentId, alloy::primitives::ChainId};
use url::Url;

use super::{
    handlers::{
        CancelRejectedAgreementOnChain, ChainAccept, ReassessIndexingRequest,
        SendIndexingAgreementProposal, SubmitOffer,
    },
    messages::Message,
    queue::{JobId, JobPriority, Queue},
};

#[async_trait]
pub trait WorkerQueue {
    async fn send_indexing_agreement_proposal(
        &self,
        candidate_url: Url,
        agreement_id: IndexingAgreementId,
        indexing_request_id: IndexingRequestId,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        priority: JobPriority,
    ) -> anyhow::Result<JobId>;

    async fn reassess_indexing_request(
        &self,
        indexing_request_id: IndexingRequestId,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        num_candidates: usize,
        priority: JobPriority,
    ) -> anyhow::Result<JobId>;

    /// The requests a reassessment job is queued, waiting to retry or running for.
    /// Default: none, so mocks need not override.
    async fn queued_reassessments(&self) -> anyhow::Result<HashSet<IndexingRequestId>> {
        Ok(HashSet::new())
    }

    /// The agreements an offer submission job is queued, waiting to retry or running for.
    /// Default: none, so mocks need not override.
    async fn queued_offers(&self) -> anyhow::Result<HashSet<IndexingAgreementId>> {
        Ok(HashSet::new())
    }

    /// Check on-chain an agreement dipper rejected or cancelled that was accepted anyway, and
    /// move it back into `Cancelling` if it is live, recording `accept`.
    async fn cancel_rejected_agreement_on_chain(
        &self,
        agreement_id: IndexingAgreementId,
        accept: Option<ChainAccept>,
        priority: JobPriority,
    ) -> anyhow::Result<JobId>;

    /// Submit an RCA offer on-chain as the first step of a new proposal. The
    /// job retries until the indexer's window to accept has closed, so a
    /// provider outage costs one offer only if it outlasts that window.
    async fn submit_offer(
        &self,
        agreement_id: IndexingAgreementId,
        indexing_request_id: IndexingRequestId,
        indexer_url: Url,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        priority: JobPriority,
    ) -> anyhow::Result<JobId>;
}

/// Retries allowed on the jobs whose work has to land before the indexer's window to accept
/// closes, each sized so its budget lasts that long.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct RetryBudgets {
    /// See [`WorkerQueue::submit_offer`].
    pub(super) submit_offer: u32,
    /// See [`WorkerQueue::send_indexing_agreement_proposal`].
    pub(super) proposal: u32,
}

/// The worker that processes messages from the queue.
#[derive(Clone)]
pub struct WorkerQueueHandle<Q> {
    queue: Q,
    retry_budgets: RetryBudgets,
}

impl<Q> WorkerQueueHandle<Q> {
    /// Create a new instance of the worker queue handle
    pub(super) fn new(queue: Q, retry_budgets: RetryBudgets) -> Self {
        Self {
            queue,
            retry_budgets,
        }
    }
}

#[async_trait]
impl<Q> WorkerQueue for WorkerQueueHandle<Q>
where
    Q: Queue<Message> + Send + Sync,
{
    async fn send_indexing_agreement_proposal(
        &self,
        indexer_url: Url,
        agreement_id: IndexingAgreementId,
        indexing_request_id: IndexingRequestId,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        priority: JobPriority,
    ) -> anyhow::Result<JobId> {
        self.queue
            .push_with_max_retries(
                Message::SendIndexingAgreementProposal(SendIndexingAgreementProposal {
                    indexer_url,
                    agreement_id,
                    indexing_request_id,
                    deployment_id,
                    deployment_chain_id,
                }),
                priority,
                self.retry_budgets.proposal,
            )
            .await
    }

    async fn reassess_indexing_request(
        &self,
        indexing_request_id: IndexingRequestId,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        num_candidates: usize,
        priority: JobPriority,
    ) -> anyhow::Result<JobId> {
        self.queue
            .push(
                Message::ReassessIndexingRequest(ReassessIndexingRequest {
                    indexing_request_id,
                    deployment_id,
                    deployment_chain_id,
                    num_candidates,
                }),
                priority,
            )
            .await
    }

    async fn queued_reassessments(&self) -> anyhow::Result<HashSet<IndexingRequestId>> {
        Ok(self
            .queue
            .unfinished()
            .await?
            .into_iter()
            .filter_map(|msg| match msg {
                Message::ReassessIndexingRequest(job) => Some(job.indexing_request_id),
                _ => None,
            })
            .collect())
    }

    async fn queued_offers(&self) -> anyhow::Result<HashSet<IndexingAgreementId>> {
        Ok(self
            .queue
            .unfinished()
            .await?
            .into_iter()
            .filter_map(|msg| match msg {
                Message::SubmitOffer(job) => Some(job.agreement_id),
                _ => None,
            })
            .collect())
    }

    async fn cancel_rejected_agreement_on_chain(
        &self,
        agreement_id: IndexingAgreementId,
        accept: Option<ChainAccept>,
        priority: JobPriority,
    ) -> anyhow::Result<JobId> {
        self.queue
            .push(
                Message::CancelRejectedAgreementOnChain(CancelRejectedAgreementOnChain {
                    agreement_id,
                    accept,
                }),
                priority,
            )
            .await
    }

    async fn submit_offer(
        &self,
        agreement_id: IndexingAgreementId,
        indexing_request_id: IndexingRequestId,
        indexer_url: Url,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        priority: JobPriority,
    ) -> anyhow::Result<JobId> {
        self.queue
            .push_with_max_retries(
                Message::SubmitOffer(SubmitOffer {
                    agreement_id,
                    indexing_request_id,
                    indexer_url,
                    deployment_id,
                    deployment_chain_id,
                }),
                priority,
                self.retry_budgets.submit_offer,
            )
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use thegraph_core::deployment_id;

    use super::*;
    use crate::worker::queue::{JobGuard, JobNotifications};

    /// Records the retry budget each push carried, `None` for a push that took
    /// the queue-wide default.
    #[derive(Default)]
    struct RecordingQueue {
        pushes: Mutex<Vec<Option<u32>>>,
        unfinished: Vec<Message>,
    }

    struct NeverNotifies;

    #[async_trait]
    impl JobNotifications for NeverNotifies {
        async fn wait_for_notification(&mut self) -> anyhow::Result<()> {
            anyhow::bail!("these tests never subscribe")
        }
    }

    #[async_trait]
    impl Queue<Message> for RecordingQueue {
        type Listener = NeverNotifies;

        async fn push(&self, _msg: Message, _priority: JobPriority) -> anyhow::Result<JobId> {
            self.pushes.lock().unwrap().push(None);
            Ok(JobId::default())
        }

        async fn push_with_max_retries(
            &self,
            _msg: Message,
            _priority: JobPriority,
            max_retries: u32,
        ) -> anyhow::Result<JobId> {
            self.pushes.lock().unwrap().push(Some(max_retries));
            Ok(JobId::default())
        }

        async fn pop(&self) -> anyhow::Result<Option<JobGuard<'_, Message>>> {
            Ok(None)
        }

        async fn unfinished(&self) -> anyhow::Result<Vec<Message>> {
            Ok(self
                .unfinished
                .iter()
                .map(|msg| serde_json::from_value(serde_json::to_value(msg).unwrap()).unwrap())
                .collect())
        }

        async fn subscribe(&self) -> anyhow::Result<Self::Listener> {
            anyhow::bail!("these tests never subscribe")
        }
    }

    /// Only reassessment jobs count, whatever else is waiting in the queue.
    #[tokio::test]
    async fn lists_the_requests_a_reassessment_is_queued_for() {
        let deployment = deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv");
        let request = IndexingRequestId::new();
        let other_request = IndexingRequestId::new();
        let queue = WorkerQueueHandle::new(
            RecordingQueue {
                unfinished: vec![
                    Message::ReassessIndexingRequest(ReassessIndexingRequest {
                        indexing_request_id: request,
                        deployment_id: deployment,
                        deployment_chain_id: 421_614,
                        num_candidates: 3,
                    }),
                    Message::SubmitOffer(SubmitOffer {
                        agreement_id: IndexingAgreementId::from_bytes([0; 16]),
                        indexing_request_id: other_request,
                        indexer_url: "https://indexer.example.com".parse().unwrap(),
                        deployment_id: deployment,
                        deployment_chain_id: 421_614,
                    }),
                ],
                ..RecordingQueue::default()
            },
            RetryBudgets::default(),
        );

        let queued = queue.queued_reassessments().await.unwrap();

        assert_eq!(queued, HashSet::from([request]));
    }

    /// Only offer jobs count, whatever else is waiting in the queue.
    #[tokio::test]
    async fn lists_the_agreements_an_offer_is_queued_for() {
        let deployment = deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv");
        let agreement = IndexingAgreementId::from_bytes([1; 16]);
        let queue = WorkerQueueHandle::new(
            RecordingQueue {
                unfinished: vec![
                    Message::SubmitOffer(SubmitOffer {
                        agreement_id: agreement,
                        indexing_request_id: IndexingRequestId::new(),
                        indexer_url: "https://indexer.example.com".parse().unwrap(),
                        deployment_id: deployment,
                        deployment_chain_id: 421_614,
                    }),
                    Message::ReassessIndexingRequest(ReassessIndexingRequest {
                        indexing_request_id: IndexingRequestId::new(),
                        deployment_id: deployment,
                        deployment_chain_id: 421_614,
                        num_candidates: 3,
                    }),
                ],
                ..RecordingQueue::default()
            },
            RetryBudgets::default(),
        );

        let queued = queue.queued_offers().await.unwrap();

        assert_eq!(queued, HashSet::from([agreement]));
    }

    fn handle(max_retries: u32) -> WorkerQueueHandle<RecordingQueue> {
        WorkerQueueHandle::new(
            RecordingQueue::default(),
            RetryBudgets {
                submit_offer: max_retries,
                proposal: max_retries + 1,
            },
        )
    }

    /// The budget the worker sized from the acceptance window has to reach the
    /// job. Falling back to the queue default is the bug this guards: 3 attempts
    /// inside 95 seconds, then nothing for the rest of a 600 second window.
    #[tokio::test]
    async fn an_offer_submission_carries_the_window_sized_retry_budget() {
        //* Arrange
        let queue = handle(4);

        //* Act
        queue
            .submit_offer(
                IndexingAgreementId::from_bytes([0; 16]),
                IndexingRequestId::new(),
                "https://indexer.example.com".parse().unwrap(),
                deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
                1,
                JobPriority::Background,
            )
            .await
            .unwrap();

        //* Assert
        assert_eq!(*queue.queue.pushes.lock().unwrap(), vec![Some(4)]);
    }

    /// A proposal retried after a failed database read is worth sending until its acceptance
    /// window closes, so it carries the budget sized from that window, not the queue default.
    #[tokio::test]
    async fn a_proposal_carries_the_window_sized_retry_budget() {
        //* Arrange
        let queue = handle(4);

        //* Act
        queue
            .send_indexing_agreement_proposal(
                "https://indexer.example.com".parse().unwrap(),
                IndexingAgreementId::from_bytes([0; 16]),
                IndexingRequestId::new(),
                deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
                1,
                JobPriority::Background,
            )
            .await
            .unwrap();

        //* Assert
        assert_eq!(*queue.queue.pushes.lock().unwrap(), vec![Some(5)]);
    }
}
