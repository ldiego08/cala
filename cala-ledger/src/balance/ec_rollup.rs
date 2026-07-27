//! Background job that keeps EC account-set balances up to date.
//!
//! One cluster-wide job (via the `job` crate). Reads outbox balance events
//! and folds each leaf change into the EC sets that own it. Replaces the
//! old `recalculate_balances_*` batch sweep.
//!
//! Split of responsibility:
//! - **this file** — job loop, cursor, fence, batching, when to bootstrap
//! - **`balance/mod.rs`** — bootstrap + fold math (private to that module)
//!
//! Correctness invariants live in the `balance/mod.rs` module docs.

use async_trait::async_trait;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use tracing::instrument;

use std::sync::Arc;

use job::{
    CurrentJob, Job, JobCompletion, JobInitializer, JobRunner, JobSpawner, JobType, RetrySettings,
};
use obix::{out::PersistentOutboxEvent, EventSequence};

use cala_types::outbox::OutboxEventPayload;

use super::{Balances, EcEventPayload, EcStreamEvent};
use crate::outbox::ObixOutbox;

/// Upper bound on raw events drained per fold transaction.
const MAX_BATCH_EVENTS: usize = 1_000;

/// How long the drain waits for the *next* event before closing a batch.
const BATCH_DRAIN_WINDOW: std::time::Duration = std::time::Duration::from_millis(10);

/// Page size for the cold-set startup pass.
const COLD_PASS_PAGE: i64 = 100;

pub(crate) struct EcRollupJobInitializer {
    outbox: ObixOutbox,
    balances: Balances,
}

impl EcRollupJobInitializer {
    pub(crate) fn new(outbox: &ObixOutbox, balances: &Balances) -> Self {
        Self {
            outbox: outbox.clone(),
            balances: balances.clone(),
        }
    }

    pub(crate) fn job_type() -> JobType {
        JobType::new("ec-balance-rollup")
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct EcRollupJobData {}

impl JobInitializer for EcRollupJobInitializer {
    type Config = EcRollupJobData;

    fn job_type(&self) -> JobType {
        Self::job_type()
    }

    fn retry_on_error_settings(&self) -> RetrySettings {
        RetrySettings::repeat_indefinitely()
    }

    fn init(
        &self,
        _job: &Job,
        _spawner: JobSpawner<Self::Config>,
    ) -> Result<Box<dyn JobRunner>, Box<dyn std::error::Error>> {
        Ok(Box::new(EcRollupJobRunner {
            outbox: self.outbox.clone(),
            balances: self.balances.clone(),
        }))
    }
}

#[derive(Debug, Default, Clone, Copy, Serialize, Deserialize)]
struct EcRollupJobState {
    sequence: EventSequence,
}

enum ChunkOutcome {
    Consumed(usize),
    FenceLost,
}

struct EcRollupJobRunner {
    outbox: ObixOutbox,
    balances: Balances,
}

#[async_trait]
impl JobRunner for EcRollupJobRunner {
    async fn run(
        &self,
        mut current_job: CurrentJob,
    ) -> Result<JobCompletion, Box<dyn std::error::Error>> {
        // 1. Resolve the cursor.
        let mut state = match current_job.execution_state::<EcRollupJobState>()? {
            Some(state) => state,
            None => match self.initialize_cursor(&mut current_job).await? {
                Some(state) => state,
                // Fence lost during initialization — a concurrent execution
                // got there first. Reschedule; the next run reads its state.
                None => return Ok(JobCompletion::RescheduleNow),
            },
        };

        // 2. Cold-set pass: bootstrap every EC set that has no bootstrap
        //    row.
        self.bootstrap_cold_sets(&current_job).await?;

        // 3. The consume loop: wait for one event, greedily drain whatever
        //    else is immediately available, process, repeat.
        let mut stream = self.outbox.listen_persisted(Some(state.sequence));
        loop {
            let mut batch: Vec<Arc<PersistentOutboxEvent<OutboxEventPayload>>> = Vec::new();

            tokio::select! {
                biased;
                // Graceful shutdown.
                _ = current_job.shutdown_requested() => {
                    return Ok(JobCompletion::RescheduleNow);
                }
                event = stream.next() => {
                    match event {
                        Some(event) => batch.push(event),
                        // The listener's underlying channel closed (e.g.
                        // outbox shutdown) — reschedule and rebuild the
                        // listener on the next run.
                        None => return Ok(JobCompletion::RescheduleNow),
                    }
                }
            }

            // Drain up to the cap.
            while batch.len() < MAX_BATCH_EVENTS {
                match tokio::time::timeout(BATCH_DRAIN_WINDOW, stream.next()).await {
                    Ok(Some(event)) => batch.push(event),
                    Ok(None) => break,
                    Err(_elapsed) => break,
                }
            }

            // Reduce the raw events to what the fold needs.
            let events: Vec<EcStreamEvent> = batch
                .iter()
                .map(|event| {
                    let seq = u64::from(event.sequence) as i64;
                    let payload = match &event.payload {
                        Some(OutboxEventPayload::BalanceCreated { balance })
                        | Some(OutboxEventPayload::BalanceUpdated { balance }) => {
                            EcEventPayload::Balance(balance.clone())
                        }
                        Some(OutboxEventPayload::EffectiveBalanceCreated { balance })
                        | Some(OutboxEventPayload::EffectiveBalanceUpdated { balance }) => {
                            EcEventPayload::Effective(balance.clone())
                        }
                        _ => EcEventPayload::Ignored,
                    };
                    EcStreamEvent { seq, payload }
                })
                .collect();

            // Process the batch; the fold may split it (fan-out cap), so
            // loop until every event is consumed and the cursor is past the
            // whole batch.
            let mut offset = 0;
            while offset < events.len() {
                match self
                    .process_chunk(&mut current_job, &events[offset..], &mut state)
                    .await?
                {
                    ChunkOutcome::Consumed(n) => offset += n,
                    ChunkOutcome::FenceLost => return Ok(JobCompletion::RescheduleNow),
                }
            }
        }
    }
}

impl EcRollupJobRunner {
    #[instrument(name = "ec_rollup.initialize_cursor", skip_all, err(level = "warn"))]
    async fn initialize_cursor(
        &self,
        current_job: &mut CurrentJob,
    ) -> Result<Option<EcRollupJobState>, Box<dyn std::error::Error>> {
        let mut op =
            es_entity::DbOp::init_with_clock(current_job.pool(), current_job.clock()).await?;
        if !Self::fence(&mut op, uuid::Uuid::from(*current_job.id()), None).await? {
            return Ok(None);
        }
        let high_water = self.balances.outbox_high_water_in_op(&mut op).await?;
        let state = EcRollupJobState {
            sequence: EventSequence::from(high_water as u64),
        };
        current_job
            .update_execution_state_in_op(&mut op, &state)
            .await?;
        op.commit().await?;
        Ok(Some(state))
    }

    #[instrument(
        name = "ec_rollup.bootstrap_cold_sets",
        skip_all,
        fields(bootstrapped = tracing::field::Empty),
        err(level = "warn")
    )]
    async fn bootstrap_cold_sets(
        &self,
        current_job: &CurrentJob,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut bootstrapped = 0usize;
        loop {
            let sets = self
                .balances
                .list_unbootstrapped_ec_sets(COLD_PASS_PAGE)
                .await?;
            if sets.is_empty() {
                break;
            }
            for (account_set_id, journal_id) in sets {
                let mut op =
                    es_entity::DbOp::init_with_clock(current_job.pool(), current_job.clock())
                        .await?;
                if self
                    .balances
                    .bootstrap_account_set_in_op(&mut op, journal_id, account_set_id)
                    .await?
                    .is_some()
                {
                    bootstrapped += 1;
                }
                op.commit().await?;
            }
        }
        tracing::Span::current().record("bootstrapped", bootstrapped);
        Ok(())
    }

    #[instrument(
        name = "ec_rollup.process_chunk",
        skip_all,
        fields(
            batch = events.len(),
            cursor = %state.sequence,
            consumed = tracing::field::Empty,
            snapshots = tracing::field::Empty,
            sets_touched = tracing::field::Empty,
            bootstrapped = tracing::field::Empty,
            lag = tracing::field::Empty,
        ),
        err(level = "warn")
    )]
    async fn process_chunk(
        &self,
        current_job: &mut CurrentJob,
        events: &[EcStreamEvent],
        state: &mut EcRollupJobState,
    ) -> Result<ChunkOutcome, Box<dyn std::error::Error>> {
        let mut journal_ids = Vec::new();
        let mut account_ids = Vec::new();
        for event in events {
            let (journal_id, account_id) = match &event.payload {
                EcEventPayload::Balance(snap) => (snap.journal_id, snap.account_id),
                EcEventPayload::Effective(snap) => (snap.journal_id, snap.account_id),
                EcEventPayload::Ignored => continue,
            };
            journal_ids.push(journal_id);
            account_ids.push(account_id);
        }
        let mappings = self
            .balances
            .fetch_ec_mappings(&journal_ids, &account_ids)
            .await?;

        let mut bootstrapped = 0usize;
        for (account_set_id, journal_id) in &mappings.unbootstrapped {
            let mut op =
                es_entity::DbOp::init_with_clock(current_job.pool(), current_job.clock()).await?;
            if self
                .balances
                .bootstrap_account_set_in_op(&mut op, *journal_id, *account_set_id)
                .await?
                .is_some()
            {
                bootstrapped += 1;
            }
            op.commit().await?;
        }
        tracing::Span::current().record("bootstrapped", bootstrapped);

        let mut op =
            es_entity::DbOp::init_with_clock(current_job.pool(), current_job.clock()).await?;

        if !Self::fence(
            &mut op,
            uuid::Uuid::from(*current_job.id()),
            Some(state.sequence),
        )
        .await?
        {
            return Ok(ChunkOutcome::FenceLost);
        }

        let outcome = self
            .balances
            .fold_ec_events_in_op(&mut op, events, &mappings)
            .await?;

        let last_seq = events[outcome.consumed - 1].seq;
        state.sequence = EventSequence::from(last_seq as u64);
        current_job
            .update_execution_state_in_op(&mut op, state)
            .await?;

        // Observability: how far behind the outbox head this consumer is
        // after this chunk.
        let high_water = self.balances.outbox_high_water_in_op(&mut op).await?;
        tracing::Span::current().record("lag", high_water - last_seq);
        tracing::Span::current().record("consumed", outcome.consumed);
        tracing::Span::current().record("snapshots", outcome.snapshots);
        tracing::Span::current().record("sets_touched", outcome.sets_touched);

        op.commit().await?;
        Ok(ChunkOutcome::Consumed(outcome.consumed))
    }

    async fn fence(
        op: &mut impl es_entity::AtomicOperation,
        job_id: uuid::Uuid,
        expected: Option<EventSequence>,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        let row = sqlx::query!(
            r#"
            SELECT execution_state_json
            FROM job_executions
            WHERE id = $1
            FOR UPDATE
            "#,
            job_id,
        )
        .fetch_optional(op.as_executor())
        .await?;

        let Some(row) = row else { return Ok(false) };

        let db_sequence = row
            .execution_state_json
            .map(serde_json::from_value::<EcRollupJobState>)
            .transpose()?
            .map(|state| state.sequence);

        Ok(db_sequence == expected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use es_entity::AtomicOperation;
    use sqlx::PgPool;

    const CURSOR: u64 = 42;

    async fn test_pool() -> anyhow::Result<PgPool> {
        Ok(PgPool::connect(&std::env::var("PG_CON")?).await?)
    }

    fn new_uuid() -> uuid::Uuid {
        uuid::Uuid::new_v7(uuid::Timestamp::now(uuid::NoContext))
    }

    fn state_json(sequence: u64) -> anyhow::Result<serde_json::Value> {
        Ok(serde_json::to_value(EcRollupJobState {
            sequence: EventSequence::from(sequence),
        })?)
    }

    async fn seed_job(pool: &PgPool, cursor: Option<u64>) -> anyhow::Result<uuid::Uuid> {
        let job_id = new_uuid();
        let job_type = format!("fence-test-{job_id}");
        sqlx::query("INSERT INTO jobs (id, unique_per_type, job_type) VALUES ($1, FALSE, $2)")
            .bind(job_id)
            .bind(&job_type)
            .execute(pool)
            .await?;
        sqlx::query(
            "INSERT INTO job_executions
               (id, job_type, state, execution_state_json, alive_at, created_at)
             VALUES ($1, $2, 'pending', $3, NOW(), NOW())",
        )
        .bind(job_id)
        .bind(&job_type)
        .bind(cursor.map(state_json).transpose()?)
        .execute(pool)
        .await?;
        Ok(job_id)
    }

    async fn write_cursor(
        op: &mut es_entity::DbOp<'_>,
        job_id: uuid::Uuid,
        sequence: u64,
    ) -> anyhow::Result<()> {
        sqlx::query("UPDATE job_executions SET execution_state_json = $2 WHERE id = $1")
            .bind(job_id)
            .bind(state_json(sequence)?)
            .execute(op.as_executor())
            .await?;
        Ok(())
    }

    async fn read_cursor(pool: &PgPool, job_id: uuid::Uuid) -> anyhow::Result<Option<u64>> {
        let json: Option<serde_json::Value> =
            sqlx::query_scalar("SELECT execution_state_json FROM job_executions WHERE id = $1")
                .bind(job_id)
                .fetch_one(pool)
                .await?;
        Ok(json
            .map(serde_json::from_value::<EcRollupJobState>)
            .transpose()?
            .map(|state| u64::from(state.sequence)))
    }

    async fn fence(
        op: &mut es_entity::DbOp<'_>,
        job_id: uuid::Uuid,
        expected: Option<u64>,
    ) -> anyhow::Result<bool> {
        EcRollupJobRunner::fence(op, job_id, expected.map(EventSequence::from))
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))
    }

    #[tokio::test]
    async fn fence_holds_when_cursor_is_unchanged() -> anyhow::Result<()> {
        let pool = test_pool().await?;
        let job_id = seed_job(&pool, Some(CURSOR)).await?;

        let mut op = es_entity::DbOp::init(&pool).await?;
        assert!(fence(&mut op, job_id, Some(CURSOR)).await?);

        Ok(())
    }

    #[tokio::test]
    async fn fence_is_lost_when_cursor_moved() -> anyhow::Result<()> {
        let pool = test_pool().await?;
        let job_id = seed_job(&pool, Some(CURSOR)).await?;

        let mut op = es_entity::DbOp::init(&pool).await?;
        assert!(!fence(&mut op, job_id, Some(CURSOR - 1)).await?);

        Ok(())
    }

    #[tokio::test]
    async fn fence_holds_only_for_none_before_the_cursor_is_seeded() -> anyhow::Result<()> {
        let pool = test_pool().await?;
        let job_id = seed_job(&pool, None).await?;

        let mut op = es_entity::DbOp::init(&pool).await?;
        assert!(fence(&mut op, job_id, None).await?);
        assert!(!fence(&mut op, job_id, Some(0)).await?);

        Ok(())
    }

    #[tokio::test]
    async fn fence_is_lost_when_the_execution_row_is_gone() -> anyhow::Result<()> {
        let pool = test_pool().await?;

        let mut op = es_entity::DbOp::init(&pool).await?;
        assert!(!fence(&mut op, new_uuid(), Some(CURSOR)).await?);

        Ok(())
    }

    #[tokio::test]
    async fn only_one_of_two_executions_advances_the_cursor() -> anyhow::Result<()> {
        let pool = test_pool().await?;
        let job_id = seed_job(&pool, Some(CURSOR)).await?;
        let lock_held = tokio::sync::Notify::new();

        let winner = async {
            let mut op = es_entity::DbOp::init(&pool).await?;
            assert!(fence(&mut op, job_id, Some(CURSOR)).await?);
            write_cursor(&mut op, job_id, CURSOR + 1).await?;

            // Hand over once the row lock is held but before committing, so
            // the loser is guaranteed to contend for it.
            lock_held.notify_one();
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;

            op.commit().await?;
            Ok::<(), anyhow::Error>(())
        };

        let loser = async {
            lock_held.notified().await;
            let mut op = es_entity::DbOp::init(&pool).await?;
            let held = fence(&mut op, job_id, Some(CURSOR)).await?;
            op.commit().await?;
            Ok::<bool, anyhow::Error>(held)
        };

        let (winner, loser) = tokio::join!(winner, loser);
        winner?;
        assert!(!loser?, "second execution must not keep the fence");
        assert_eq!(read_cursor(&pool, job_id).await?, Some(CURSOR + 1));

        Ok(())
    }
}
