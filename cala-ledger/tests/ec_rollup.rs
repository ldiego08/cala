//! Tests for the streaming EC rollup.
//!
//! Covers: concurrent posts, nested sets, membership freeze, journal
//! isolation, and bootstrap (including legacy `latest_seq`).
//!
//! Replaces `ec_recalc_race.rs` — that race was about history watermarks;
//! the stream dedups on the outbox cursor instead.
//!
//! Shared DB caveat: any test process may fold these events. To observe a
//! pre-consumer state, build it in one uncommitted txn so the consumer only
//! sees the final commit.

mod helpers;

use std::sync::Arc;

use rand::distr::{Alphanumeric, SampleString};
use rand::RngExt;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

use cala_ledger::{
    account::*, account_set::error::AccountSetError, account_set::*, balance::error::BalanceError,
    tx_template::*, *,
};

const N_MEMBERS: usize = 8;
const N_WRITERS: usize = 8;
const N_ITERATIONS: usize = 4;
const POSTS_PER_WRITER_PER_ITERATION: usize = 6;
const POST_AMOUNT: Decimal = dec!(7);

fn new_account(name_prefix: &str) -> NewAccount {
    let code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    NewAccount::builder()
        .id(uuid::Uuid::now_v7())
        .name(format!("{name_prefix} {code}"))
        .code(code)
        .build()
        .unwrap()
}

fn new_set(name: &str, journal_id: JournalId, rollup: BalanceRollup) -> NewAccountSet {
    NewAccountSet::builder()
        .id(AccountSetId::new())
        .name(name)
        .journal_id(journal_id)
        .balance_rollup(rollup)
        .build()
        .unwrap()
}

#[tokio::test]
async fn ec_stream_convergence_under_concurrency() -> anyhow::Result<()> {
    let usd: Currency = "USD".parse().unwrap();

    // Larger pool than the default so concurrent writers do not starve on
    // connection acquisition.
    let pool = helpers::init_pool_with(
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(40)
            .acquire_timeout(std::time::Duration::from_secs(60)),
    )
    .await?;

    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala.journals().create(helpers::test_journal()).await?;

    // Sender: a non-EC account that absorbs all the debits.
    let sender = cala
        .accounts()
        .create(new_account("EC stream sender"))
        .await?;

    let mut members: Vec<Account> = Vec::with_capacity(N_MEMBERS);
    for i in 0..N_MEMBERS {
        members.push(
            cala.accounts()
                .create(new_account(&format!("EC stream member {i}")))
                .await?,
        );
    }

    let ec_set = cala
        .account_sets()
        .create(new_set(
            "EC stream set",
            journal.id(),
            BalanceRollup::EventuallyConsistent,
        ))
        .await?;
    for m in &members {
        cala.account_sets().add_member(ec_set.id(), m.id()).await?;
    }

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::simple_template_with_date_default(&tx_code))
        .await?;

    let member_ids: Arc<Vec<AccountId>> = Arc::new(members.iter().map(|a| a.id()).collect());

    // Bursty concurrent posting so the consumer sees interleaved batches of
    // events for the same set from many different leaves.
    for _ in 0..N_ITERATIONS {
        let mut handles = Vec::with_capacity(N_WRITERS);
        for _ in 0..N_WRITERS {
            let cala = cala.clone();
            let member_ids = member_ids.clone();
            let tx_code = tx_code.clone();
            let sender_id = sender.id();
            let journal_id = journal.id();
            handles.push(tokio::spawn(async move {
                for _ in 0..POSTS_PER_WRITER_PER_ITERATION {
                    let recipient_id = {
                        let mut rng = rand::rng();
                        member_ids[rng.random_range(0..member_ids.len())]
                    };
                    let mut params = Params::new();
                    params.insert("journal_id", journal_id.to_string());
                    params.insert("sender", sender_id);
                    params.insert("recipient", recipient_id);
                    params.insert("amount", POST_AMOUNT);
                    cala.post_transaction(TransactionId::new(), &tx_code, params)
                        .await
                        .map_err(|e| anyhow::anyhow!("post_transaction failed: {e}"))?;
                }
                Ok::<_, anyhow::Error>(())
            }));
        }
        for h in handles {
            h.await??;
        }
    }

    let total_posts = N_ITERATIONS * N_WRITERS * POSTS_PER_WRITER_PER_ITERATION;
    let expected_total = POST_AMOUNT * Decimal::from(total_posts);

    helpers::eventually("EC set converges to the sum of all posts", || {
        let cala = cala.clone();
        let journal_id = journal.id();
        let set_id = ec_set.id();
        async move {
            match cala.balances().find(journal_id, set_id, usd).await {
                Ok(bal) => Ok(bal.settled() == expected_total),
                Err(_) => Ok(false),
            }
        }
    })
    .await?;

    let mut sum_members = Decimal::ZERO;
    for m in &members {
        match cala.balances().find(journal.id(), m.id(), usd).await {
            Ok(b) => sum_members += b.settled(),
            Err(BalanceError::NotFound(..)) => {}
            Err(e) => return Err(e.into()),
        }
    }
    assert_eq!(
        sum_members, expected_total,
        "sum of member balances must equal sum of posts",
    );

    let bal = cala.balances().find(journal.id(), ec_set.id(), usd).await?;
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let bal_2 = cala.balances().find(journal.id(), ec_set.id(), usd).await?;
    assert_eq!(bal.settled(), bal_2.settled(), "must stay converged");
    assert_eq!(
        bal.details.version, bal_2.details.version,
        "version must not change without new posts",
    );

    cala.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn ec_stream_hierarchy_convergence() -> anyhow::Result<()> {
    let usd: Currency = "USD".parse().unwrap();

    let pool = helpers::init_pool_with(
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(40)
            .acquire_timeout(std::time::Duration::from_secs(60)),
    )
    .await?;

    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala.journals().create(helpers::test_journal()).await?;
    let sender = cala
        .accounts()
        .create(new_account("EC hierarchy sender"))
        .await?;

    let mut members: Vec<Account> = Vec::with_capacity(N_MEMBERS);
    for i in 0..N_MEMBERS {
        members.push(
            cala.accounts()
                .create(new_account(&format!("EC hierarchy member {i}")))
                .await?,
        );
    }

    let ec_set = cala
        .account_sets()
        .create(new_set(
            "EC hierarchy inner set",
            journal.id(),
            BalanceRollup::EventuallyConsistent,
        ))
        .await?;
    let parent_set = cala
        .account_sets()
        .create(new_set(
            "EC hierarchy parent set",
            journal.id(),
            BalanceRollup::Synchronous,
        ))
        .await?;

    cala.account_sets()
        .add_member(parent_set.id(), ec_set.id())
        .await?;
    for m in &members {
        cala.account_sets().add_member(ec_set.id(), m.id()).await?;
    }

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::simple_template_with_date_default(&tx_code))
        .await?;

    let member_ids: Arc<Vec<AccountId>> = Arc::new(members.iter().map(|a| a.id()).collect());

    for _ in 0..N_ITERATIONS {
        let mut handles = Vec::with_capacity(N_WRITERS);
        for _ in 0..N_WRITERS {
            let cala = cala.clone();
            let member_ids = member_ids.clone();
            let tx_code = tx_code.clone();
            let sender_id = sender.id();
            let journal_id = journal.id();
            handles.push(tokio::spawn(async move {
                for _ in 0..POSTS_PER_WRITER_PER_ITERATION {
                    let recipient_id = {
                        let mut rng = rand::rng();
                        member_ids[rng.random_range(0..member_ids.len())]
                    };
                    let mut params = Params::new();
                    params.insert("journal_id", journal_id.to_string());
                    params.insert("sender", sender_id);
                    params.insert("recipient", recipient_id);
                    params.insert("amount", POST_AMOUNT);
                    cala.post_transaction(TransactionId::new(), &tx_code, params)
                        .await
                        .map_err(|e| anyhow::anyhow!("post_transaction failed: {e}"))?;
                }
                Ok::<_, anyhow::Error>(())
            }));
        }
        for h in handles {
            h.await??;
        }
    }

    let total_posts = N_ITERATIONS * N_WRITERS * POSTS_PER_WRITER_PER_ITERATION;
    let expected_total = POST_AMOUNT * Decimal::from(total_posts);

    let parent_bal = cala
        .balances()
        .find(journal.id(), parent_set.id(), usd)
        .await?;
    assert_eq!(
        parent_bal.settled(),
        expected_total,
        "non-EC parent balance must equal sum of all posts",
    );

    helpers::eventually("inner EC set converges to the parent's total", || {
        let cala = cala.clone();
        let journal_id = journal.id();
        let set_id = ec_set.id();
        async move {
            match cala.balances().find(journal_id, set_id, usd).await {
                Ok(bal) => Ok(bal.settled() == expected_total),
                Err(_) => Ok(false),
            }
        }
    })
    .await?;

    cala.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn add_member_multi_call_no_deadlock_with_posters() -> anyhow::Result<()> {
    const N_TASKS: usize = 6;
    const ADDS_PER_TASK: usize = 4;
    const N_POSTERS: usize = 4;
    const POSTS_PER_POSTER: usize = 8;
    const N_ITERATIONS: usize = 3;

    let usd: Currency = "USD".parse().unwrap();

    let pool = helpers::init_pool_with(
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(40)
            .acquire_timeout(std::time::Duration::from_secs(60)),
    )
    .await?;

    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala.journals().create(helpers::test_journal()).await?;

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::simple_template_with_date_default(&tx_code))
        .await?;

    let sender = cala
        .accounts()
        .create(new_account("Deadlock repro sender"))
        .await?;

    const N_PARENTS: usize = 3;
    let mut parents: Vec<AccountSet> = Vec::with_capacity(N_PARENTS);
    for i in 0..N_PARENTS {
        parents.push(
            cala.account_sets()
                .create(new_set(
                    &format!("Deadlock repro parent {i}"),
                    journal.id(),
                    BalanceRollup::EventuallyConsistent,
                ))
                .await?,
        );
    }

    let hot_leaf = cala
        .accounts()
        .create(new_account("Deadlock repro hot leaf"))
        .await?;
    for parent in &parents {
        cala.account_sets()
            .add_member(parent.id(), hot_leaf.id())
            .await?;
    }

    let parent_ids: Arc<Vec<AccountSetId>> = Arc::new(parents.iter().map(|s| s.id()).collect());
    let hot_leaf_id = hot_leaf.id();

    for iteration in 0..N_ITERATIONS {
        let mut handles = Vec::with_capacity(N_TASKS + N_POSTERS);

        for task_idx in 0..N_TASKS {
            let cala = cala.clone();
            let parent_ids = parent_ids.clone();
            handles.push(tokio::spawn(async move {
                let mut ordering: Vec<AccountSetId> = parent_ids.iter().copied().collect();
                {
                    use rand::seq::SliceRandom as _;
                    let mut rng = rand::rng();
                    ordering.shuffle(&mut rng);
                }
                let mut db = cala
                    .begin_operation()
                    .await
                    .map_err(|e| anyhow::anyhow!("begin_operation: {e}"))?;
                for add_idx in 0..ADDS_PER_TASK {
                    let parent_id = ordering[add_idx % ordering.len()];
                    let code = format!(
                        "dl-{}-{}-{}-{}",
                        iteration,
                        task_idx,
                        add_idx,
                        Alphanumeric.sample_string(&mut rand::rng(), 16)
                    );
                    let new_leaf = NewAccount::builder()
                        .id(uuid::Uuid::now_v7())
                        .name(format!("deadlock leaf {code}"))
                        .code(code)
                        .build()
                        .unwrap();
                    let leaf = cala
                        .accounts()
                        .create_in_op(&mut db, new_leaf)
                        .await
                        .map_err(|e| anyhow::anyhow!("create_in_op: {e}"))?;
                    cala.account_sets()
                        .add_member_in_op(&mut db, parent_id, leaf.id())
                        .await
                        .map_err(|e| anyhow::anyhow!("add_member_in_op: {e}"))?;
                }
                db.commit()
                    .await
                    .map_err(|e| anyhow::anyhow!("commit: {e}"))?;
                Ok::<_, anyhow::Error>(())
            }));
        }

        for _ in 0..N_POSTERS {
            let cala = cala.clone();
            let tx_code = tx_code.clone();
            let sender_id = sender.id();
            let journal_id = journal.id();
            handles.push(tokio::spawn(async move {
                for _ in 0..POSTS_PER_POSTER {
                    let mut params = Params::new();
                    params.insert("journal_id", journal_id.to_string());
                    params.insert("sender", sender_id);
                    params.insert("recipient", hot_leaf_id);
                    params.insert("amount", POST_AMOUNT);
                    cala.post_transaction(TransactionId::new(), &tx_code, params)
                        .await
                        .map_err(|e| anyhow::anyhow!("post_transaction: {e}"))?;
                }
                Ok::<_, anyhow::Error>(())
            }));
        }

        for h in handles {
            h.await??;
        }
    }

    let leaf_bal = cala.balances().find(journal.id(), hot_leaf_id, usd).await?;
    for parent in parents.iter() {
        let expected = leaf_bal.settled();
        helpers::eventually("parent converges to the hot leaf", || {
            let cala = cala.clone();
            let journal_id = journal.id();
            let parent_id = parent.id();
            async move {
                match cala.balances().find(journal_id, parent_id, usd).await {
                    Ok(bal) => Ok(bal.settled() == expected),
                    Err(_) => Ok(false),
                }
            }
        })
        .await?;
    }

    cala.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn add_member_set_rejected_when_leaves_have_history() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .ec_rollup_enabled(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala.journals().create(helpers::test_journal()).await?;
    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::simple_template_with_date_default(&tx_code))
        .await?;

    let mut op = cala.begin_operation().await?;

    let sender = cala
        .accounts()
        .create_in_op(&mut op, new_account("guard sender"))
        .await?;
    let leaf = cala
        .accounts()
        .create_in_op(&mut op, new_account("guard leaf"))
        .await?;

    let child = cala
        .account_sets()
        .create_in_op(
            &mut op,
            new_set(
                "guard child",
                journal.id(),
                BalanceRollup::EventuallyConsistent,
            ),
        )
        .await?;
    let parent = cala
        .account_sets()
        .create_in_op(
            &mut op,
            new_set(
                "guard parent",
                journal.id(),
                BalanceRollup::EventuallyConsistent,
            ),
        )
        .await?;

    cala.account_sets()
        .add_member_in_op(&mut op, child.id(), leaf.id())
        .await?;

    let mut params = Params::new();
    params.insert("journal_id", journal.id().to_string());
    params.insert("sender", sender.id());
    params.insert("recipient", leaf.id());
    params.insert("amount", POST_AMOUNT);
    cala.post_transaction_in_op(&mut op, TransactionId::new(), &tx_code, params)
        .await?;

    let err = cala
        .account_sets()
        .add_member_in_op(&mut op, parent.id(), child.id())
        .await
        .err()
        .expect("adding a child set with leaf history must fail");

    match err {
        AccountSetError::MemberHasBalanceHistory {
            account_set_id,
            member_id,
        } => {
            assert_eq!(account_set_id, parent.id());
            assert_eq!(member_id, AccountId::from(&child.id()));
        }
        other => panic!("expected MemberHasBalanceHistory, got {other}"),
    }

    // Nothing is committed — the scenario leaves no trace in the shared DB.
    Ok(())
}

#[tokio::test]
async fn ec_sets_fold_per_journal() -> anyhow::Result<()> {
    let usd: Currency = "USD".parse().unwrap();
    const AMOUNT_A: Decimal = dec!(7);
    const AMOUNT_B: Decimal = dec!(11);

    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal_a = cala.journals().create(helpers::test_journal()).await?;
    let journal_b = cala.journals().create(helpers::test_journal()).await?;

    let sender = cala
        .accounts()
        .create(new_account("journal iso sender"))
        .await?;
    let leaf = cala
        .accounts()
        .create(new_account("journal iso leaf"))
        .await?;

    let set_a = cala
        .account_sets()
        .create(new_set(
            "journal iso set A",
            journal_a.id(),
            BalanceRollup::EventuallyConsistent,
        ))
        .await?;
    let set_b = cala
        .account_sets()
        .create(new_set(
            "journal iso set B",
            journal_b.id(),
            BalanceRollup::EventuallyConsistent,
        ))
        .await?;

    cala.account_sets()
        .add_member(set_a.id(), leaf.id())
        .await?;
    cala.account_sets()
        .add_member(set_b.id(), leaf.id())
        .await?;

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::simple_template_with_date_default(&tx_code))
        .await?;

    let mut params = Params::new();
    params.insert("journal_id", journal_a.id().to_string());
    params.insert("sender", sender.id());
    params.insert("recipient", leaf.id());
    params.insert("amount", AMOUNT_A);
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await?;

    let mut params = Params::new();
    params.insert("journal_id", journal_b.id().to_string());
    params.insert("sender", sender.id());
    params.insert("recipient", leaf.id());
    params.insert("amount", AMOUNT_B);
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await?;

    for (what, journal_id, set_id, expected) in [
        (
            "set A folds only journal A",
            journal_a.id(),
            set_a.id(),
            AMOUNT_A,
        ),
        (
            "set B folds only journal B",
            journal_b.id(),
            set_b.id(),
            AMOUNT_B,
        ),
    ] {
        helpers::eventually(what, || {
            let cala = cala.clone();
            async move {
                match cala.balances().find(journal_id, set_id, usd).await {
                    Ok(bal) => Ok(bal.settled() == expected),
                    Err(_) => Ok(false),
                }
            }
        })
        .await?;
    }

    // And they stay isolated.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let bal_a = cala
        .balances()
        .find(journal_a.id(), set_a.id(), usd)
        .await?;
    let bal_b = cala
        .balances()
        .find(journal_b.id(), set_b.id(), usd)
        .await?;
    assert_eq!(bal_a.settled(), AMOUNT_A);
    assert_eq!(bal_b.settled(), AMOUNT_B);

    cala.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn bootstrap_folds_preexisting_history() -> anyhow::Result<()> {
    let usd: Currency = "USD".parse().unwrap();

    let pool = helpers::init_pool().await?;

    let cala_off = CalaLedger::init(
        CalaLedgerConfig::builder()
            .pool(pool.clone())
            .exec_migrations(false)
            .ec_rollup_enabled(false)
            .build()?,
    )
    .await?;

    let journal = cala_off.journals().create(helpers::test_journal()).await?;
    let sender = cala_off
        .accounts()
        .create(new_account("bootstrap sender"))
        .await?;
    let leaf = cala_off
        .accounts()
        .create(new_account("bootstrap leaf"))
        .await?;
    let ec_set = cala_off
        .account_sets()
        .create(new_set(
            "bootstrap set",
            journal.id(),
            BalanceRollup::EventuallyConsistent,
        ))
        .await?;
    cala_off
        .account_sets()
        .add_member(ec_set.id(), leaf.id())
        .await?;

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala_off
        .tx_templates()
        .create(helpers::simple_template_with_date_default(&tx_code))
        .await?;

    for _ in 0..3 {
        let mut params = Params::new();
        params.insert("journal_id", journal.id().to_string());
        params.insert("sender", sender.id());
        params.insert("recipient", leaf.id());
        params.insert("amount", POST_AMOUNT);
        cala_off
            .post_transaction(TransactionId::new(), &tx_code, params)
            .await?;
    }

    let cala_on = CalaLedger::init(
        CalaLedgerConfig::builder()
            .pool(pool)
            .exec_migrations(false)
            .build()?,
    )
    .await?;

    let expected = POST_AMOUNT * Decimal::from(3);
    helpers::eventually("bootstrapped set converges on pre-existing history", || {
        let cala = cala_on.clone();
        let journal_id = journal.id();
        let set_id = ec_set.id();
        async move {
            match cala.balances().find(journal_id, set_id, usd).await {
                Ok(bal) => Ok(bal.settled() == expected),
                Err(_) => Ok(false),
            }
        }
    })
    .await?;

    let mut params = Params::new();
    params.insert("journal_id", journal.id().to_string());
    params.insert("sender", sender.id());
    params.insert("recipient", leaf.id());
    params.insert("amount", POST_AMOUNT);
    cala_on
        .post_transaction(TransactionId::new(), &tx_code, params)
        .await?;

    let expected_after = POST_AMOUNT * Decimal::from(4);
    helpers::eventually("post-bootstrap post folds incrementally", || {
        let cala = cala_on.clone();
        let journal_id = journal.id();
        let set_id = ec_set.id();
        async move {
            match cala.balances().find(journal_id, set_id, usd).await {
                Ok(bal) => Ok(bal.settled() == expected_after),
                Err(_) => Ok(false),
            }
        }
    })
    .await?;

    cala_on.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn bootstrap_respects_legacy_watermark() -> anyhow::Result<()> {
    use cala_ledger::es_entity::AtomicOperation;

    let usd: Currency = "USD".parse().unwrap();

    let pool = helpers::init_pool().await?;
    let cala = CalaLedger::init(
        CalaLedgerConfig::builder()
            .pool(pool)
            .exec_migrations(false)
            .build()?,
    )
    .await?;

    let journal = cala.journals().create(helpers::test_journal()).await?;
    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::simple_template_with_date_default(&tx_code))
        .await?;

    let mut op = cala.begin_operation().await?;

    let sender = cala
        .accounts()
        .create_in_op(&mut op, new_account("legacy sender"))
        .await?;
    let leaf = cala
        .accounts()
        .create_in_op(&mut op, new_account("legacy leaf"))
        .await?;
    let ec_set = cala
        .account_sets()
        .create_in_op(
            &mut op,
            new_set(
                "legacy set",
                journal.id(),
                BalanceRollup::EventuallyConsistent,
            ),
        )
        .await?;
    cala.account_sets()
        .add_member_in_op(&mut op, ec_set.id(), leaf.id())
        .await?;

    // Two posts — the history the "legacy recalc" will have folded.
    for _ in 0..2 {
        let mut params = Params::new();
        params.insert("journal_id", journal.id().to_string());
        params.insert("sender", sender.id());
        params.insert("recipient", leaf.id());
        params.insert("amount", POST_AMOUNT);
        cala.post_transaction_in_op(&mut op, TransactionId::new(), &tx_code, params)
            .await?;
    }

    let set_account = AccountId::from(&ec_set.id());
    sqlx::query(
        r#"
        INSERT INTO cala_current_balances
            (journal_id, account_id, currency, latest_version, latest_values, latest_seq)
        SELECT journal_id, $2, currency, version,
               jsonb_set("values", '{account_id}', to_jsonb($2::uuid)), 0
        FROM cala_balance_history
        WHERE account_id = $1 AND journal_id = $3 AND currency = 'USD'
        ORDER BY version DESC
        LIMIT 1
        "#,
    )
    .bind(leaf.id())
    .bind(set_account)
    .bind(journal.id())
    .execute(op.as_executor())
    .await?;
    sqlx::query(
        r#"
        INSERT INTO cala_balance_history
            (journal_id, account_id, currency, version, latest_entry_id, "values")
        SELECT journal_id, $2, currency, version, latest_entry_id,
               jsonb_set("values", '{account_id}', to_jsonb($2::uuid))
        FROM cala_balance_history
        WHERE account_id = $1 AND journal_id = $3 AND currency = 'USD'
        "#,
    )
    .bind(leaf.id())
    .bind(set_account)
    .bind(journal.id())
    .execute(op.as_executor())
    .await?;
    sqlx::query(
        r#"
        UPDATE cala_current_balances
        SET latest_seq = (
            SELECT MAX(seq) FROM cala_balance_history
            WHERE account_id = $1 AND journal_id = $2 AND currency = 'USD'
        )
        WHERE account_id = $3 AND journal_id = $2 AND currency = 'USD'
        "#,
    )
    .bind(leaf.id())
    .bind(journal.id())
    .bind(set_account)
    .execute(op.as_executor())
    .await?;

    op.commit().await?;

    let mut params = Params::new();
    params.insert("journal_id", journal.id().to_string());
    params.insert("sender", sender.id());
    params.insert("recipient", leaf.id());
    params.insert("amount", POST_AMOUNT);
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await?;

    let expected = POST_AMOUNT * Decimal::from(3);
    helpers::eventually("legacy-materialized set converges without doubling", || {
        let cala = cala.clone();
        let journal_id = journal.id();
        let set_id = ec_set.id();
        async move {
            match cala.balances().find(journal_id, set_id, usd).await {
                Ok(bal) => Ok(bal.settled() == expected),
                Err(_) => Ok(false),
            }
        }
    })
    .await?;

    // And it stays there — no late double fold.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let bal = cala.balances().find(journal.id(), ec_set.id(), usd).await?;
    assert_eq!(bal.settled(), expected, "no double-counted legacy history");

    cala.shutdown().await?;
    Ok(())
}
