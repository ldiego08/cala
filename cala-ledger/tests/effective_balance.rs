mod helpers;

use chrono::NaiveDate;
use rand::distr::{Alphanumeric, SampleString};
use rust_decimal_macros::dec;
use std::collections::{HashMap, HashSet};

use cala_ledger::{
    account_set::NewAccountSet,
    balance::{AccountBalance, BalanceRange},
    tx_template::*,
    *,
};

fn assert_balance_amounts_eq(actual: &AccountBalance, expected: &AccountBalance) {
    assert_eq!(actual.settled(), expected.settled());
    assert_eq!(actual.pending(), expected.pending());
    assert_eq!(actual.encumbrance(), expected.encumbrance());
}

fn assert_balance_amounts_sum(
    actual: &AccountBalance,
    first: &AccountBalance,
    second: &AccountBalance,
) {
    assert_eq!(actual.settled(), first.settled() + second.settled());
    assert_eq!(actual.pending(), first.pending() + second.pending());
    assert_eq!(
        actual.encumbrance(),
        first.encumbrance() + second.encumbrance()
    );
}

fn assert_balance_range_details_eq(actual: &BalanceRange, expected: &BalanceRange) {
    assert_eq!(actual.open.balance_type, expected.open.balance_type);
    assert_eq!(actual.open.details, expected.open.details);
    assert_eq!(actual.period.balance_type, expected.period.balance_type);
    assert_eq!(actual.period.details, expected.period.details);
    assert_eq!(actual.close.balance_type, expected.close.balance_type);
    assert_eq!(actual.close.details, expected.close.details);
}

fn assert_balance_range_amounts_eq(actual: &BalanceRange, expected: &BalanceRange) {
    assert_balance_amounts_eq(&actual.open, &expected.open);
    assert_balance_amounts_eq(&actual.period, &expected.period);
    assert_balance_amounts_eq(&actual.close, &expected.close);
}

fn assert_balance_range_amounts_sum(
    actual: &BalanceRange,
    first: &BalanceRange,
    second: &BalanceRange,
) {
    assert_balance_amounts_sum(&actual.open, &first.open, &second.open);
    assert_balance_amounts_sum(&actual.period, &first.period, &second.period);
    assert_balance_amounts_sum(&actual.close, &first.close, &second.close);
}

fn all_balances_query<C: std::fmt::Debug>() -> es_entity::PaginatedQueryArgs<C> {
    es_entity::PaginatedQueryArgs {
        first: 100,
        after: None,
    }
}

fn balances_by_currency<C>(
    balances: es_entity::PaginatedQueryRet<AccountBalance, C>,
) -> HashMap<Currency, AccountBalance> {
    balances
        .entities
        .into_iter()
        .map(|balance| (balance.details.currency, balance))
        .collect()
}

fn balances_by_id<C>(
    balances: es_entity::PaginatedQueryRet<AccountBalance, C>,
) -> HashMap<BalanceId, AccountBalance> {
    balances
        .entities
        .into_iter()
        .map(|balance| {
            (
                (
                    balance.details.journal_id,
                    balance.details.account_id,
                    balance.details.currency,
                ),
                balance,
            )
        })
        .collect()
}

fn ranges_by_currency<C>(
    ranges: es_entity::PaginatedQueryRet<BalanceRange, C>,
) -> HashMap<Currency, BalanceRange> {
    ranges
        .entities
        .into_iter()
        .map(|range| (range.close.details.currency, range))
        .collect()
}

fn ranges_by_id<C>(
    ranges: es_entity::PaginatedQueryRet<BalanceRange, C>,
) -> HashMap<BalanceId, BalanceRange> {
    ranges
        .entities
        .into_iter()
        .map(|range| {
            (
                (
                    range.close.details.journal_id,
                    range.close.details.account_id,
                    range.close.details.currency,
                ),
                range,
            )
        })
        .collect()
}

#[tokio::test]
async fn transaction_post_with_effective_balances() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .ec_rollup_enabled(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let new_journal = helpers::test_journal_with_effective_balances();
    let journal = cala.journals().create(new_journal).await.unwrap();

    let (sender, receiver) = helpers::test_accounts();
    let sender_account = cala.accounts().create(sender).await.unwrap();
    let recipient_account = cala.accounts().create(receiver).await.unwrap();

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    let new_template = helpers::currency_conversion_template(&tx_code);

    cala.tx_templates().create(new_template).await.unwrap();

    let mut params = Params::new();
    params.insert("journal_id", journal.id().to_string());
    params.insert("sender", sender_account.id());
    params.insert("recipient", recipient_account.id());
    let date1 = NaiveDate::from_ymd_opt(2025, 5, 5).unwrap();
    params.insert("effective", date1);

    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await
        .unwrap();

    let recipient_balance = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), recipient_account.id(), Currency::BTC, date1)
        .await?;
    assert_eq!(recipient_balance.settled(), dec!(1290));

    let recipient_balance = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), recipient_account.id(), Currency::USD, date1)
        .await?;
    assert_eq!(recipient_balance.settled(), dec!(100));
    assert_eq!(recipient_balance.pending(), dec!(100));

    let mut params = Params::new();
    params.insert("journal_id", journal.id());
    params.insert("sender", sender_account.id());
    params.insert("recipient", recipient_account.id());
    let date2 = NaiveDate::from_ymd_opt(2025, 5, 4).unwrap();
    params.insert("effective", date2);

    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await
        .unwrap();

    let recipient_balance = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), recipient_account.id(), Currency::BTC, date2)
        .await?;
    assert_eq!(recipient_balance.settled(), dec!(1290));
    let recipient_balance = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), recipient_account.id(), Currency::USD, date2)
        .await?;
    assert_eq!(recipient_balance.settled(), dec!(100));
    assert_eq!(recipient_balance.pending(), dec!(100));

    let recipient_balance = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), recipient_account.id(), Currency::BTC, date1)
        .await?;
    assert_eq!(recipient_balance.settled(), dec!(2580));

    let recipient_balance = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), recipient_account.id(), Currency::USD, date1)
        .await?;
    assert_eq!(recipient_balance.settled(), dec!(200));
    assert_eq!(recipient_balance.pending(), dec!(200));

    let balances = cala
        .balances()
        .effective()
        .find_in_range(
            journal.id(),
            recipient_account.id(),
            Currency::USD,
            date1,
            Some(date1),
        )
        .await?;
    assert_eq!(balances.period.details.version, 2);
    assert_eq!(balances.period.settled(), dec!(100));
    assert_eq!(balances.period.pending(), dec!(100));

    let balances = cala
        .balances()
        .effective()
        .find_in_range(
            journal.id(),
            recipient_account.id(),
            Currency::USD,
            date2,
            None,
        )
        .await?;
    assert_eq!(balances.period.details.version, 4);
    assert_eq!(balances.period.settled(), dec!(200));
    assert_eq!(balances.period.pending(), dec!(200));

    Ok(())
}

#[tokio::test]
async fn list_cumulative_balances_for_account() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .ec_rollup_enabled(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala
        .journals()
        .create(helpers::test_journal_with_effective_balances())
        .await?;

    let (sender, receiver) = helpers::test_accounts();
    let sender_account = cala.accounts().create(sender).await?;
    let recipient_account = cala.accounts().create(receiver).await?;

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code))
        .await?;

    let date = NaiveDate::from_ymd_opt(2025, 6, 10).unwrap();
    let mut params = Params::new();
    params.insert("journal_id", journal.id());
    params.insert("sender", sender_account.id());
    params.insert("recipient", recipient_account.id());
    params.insert("effective", date);
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await?;

    let balances = cala
        .balances()
        .effective()
        .list_cumulative_for_account(
            journal.id(),
            recipient_account.id(),
            date,
            all_balances_query(),
        )
        .await?;
    let balances = balances_by_currency(balances);
    let currencies: HashSet<_> = balances.keys().copied().collect();
    assert_eq!(currencies, HashSet::from([Currency::BTC, Currency::USD]));

    let btc = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), recipient_account.id(), Currency::BTC, date)
        .await?;
    assert_eq!(balances[&Currency::BTC].balance_type, btc.balance_type);
    assert_eq!(balances[&Currency::BTC].details, btc.details);

    let usd = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), recipient_account.id(), Currency::USD, date)
        .await?;
    assert_eq!(balances[&Currency::USD].balance_type, usd.balance_type);
    assert_eq!(balances[&Currency::USD].details, usd.details);

    let fresh = cala.accounts().create(helpers::test_accounts().0).await?;
    let empty = cala
        .balances()
        .effective()
        .list_cumulative_for_account(journal.id(), fresh.id(), date, all_balances_query())
        .await?;
    let empty = balances_by_currency(empty);
    assert!(empty.is_empty());

    Ok(())
}

#[tokio::test]
async fn list_cumulative_balances_for_accounts() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .ec_rollup_enabled(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala
        .journals()
        .create(helpers::test_journal_with_effective_balances())
        .await?;

    let (sender, receiver) = helpers::test_accounts();
    let sender_account = cala.accounts().create(sender).await?;
    let recipient_account = cala.accounts().create(receiver).await?;

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code))
        .await?;

    let date = NaiveDate::from_ymd_opt(2025, 6, 11).unwrap();
    let mut params = Params::new();
    params.insert("journal_id", journal.id());
    params.insert("sender", sender_account.id());
    params.insert("recipient", recipient_account.id());
    params.insert("effective", date);
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await?;

    let expected_ids = [
        (journal.id(), recipient_account.id(), Currency::BTC),
        (journal.id(), recipient_account.id(), Currency::USD),
        (journal.id(), sender_account.id(), Currency::BTC),
        (journal.id(), sender_account.id(), Currency::USD),
    ];
    let expected = cala
        .balances()
        .effective()
        .find_all_cumulative(&expected_ids, date)
        .await?;

    let actual = cala
        .balances()
        .effective()
        .list_cumulative_for_accounts(
            journal.id(),
            &[recipient_account.id(), sender_account.id()],
            date,
            all_balances_query(),
        )
        .await?;
    let actual = balances_by_id(actual);

    assert_eq!(
        actual.keys().copied().collect::<HashSet<_>>(),
        expected.keys().copied().collect::<HashSet<_>>()
    );
    for id in expected.keys() {
        assert_eq!(actual[id].balance_type, expected[id].balance_type);
        assert_eq!(actual[id].details, expected[id].details);
    }

    Ok(())
}

#[tokio::test]
async fn list_cumulative_balances_for_account_sets() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala
        .journals()
        .create(helpers::test_journal_with_effective_balances())
        .await?;

    let (sender, receiver) = helpers::test_accounts();
    let sender_account = cala.accounts().create(sender).await?;
    let recipient_one = cala.accounts().create(receiver).await?;
    let (_, receiver_two) = helpers::test_accounts();
    let recipient_two = cala.accounts().create(receiver_two).await?;

    let inline_set = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("Inline Set")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::Synchronous)
                .build()?,
        )
        .await?;
    let ec_set = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("EC Set")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::EventuallyConsistent)
                .build()?,
        )
        .await?;
    cala.account_sets()
        .add_member(inline_set.id(), recipient_one.id())
        .await?;
    cala.account_sets()
        .add_member(inline_set.id(), recipient_two.id())
        .await?;
    cala.account_sets()
        .add_member(ec_set.id(), recipient_one.id())
        .await?;
    cala.account_sets()
        .add_member(ec_set.id(), recipient_two.id())
        .await?;

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code))
        .await?;

    let date = NaiveDate::from_ymd_opt(2025, 6, 12).unwrap();
    let mut params = Params::new();
    params.insert("journal_id", journal.id());
    params.insert("sender", sender_account.id());
    params.insert("recipient", recipient_one.id());
    params.insert("effective", date);
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await?;

    let mut params = Params::new();
    params.insert("journal_id", journal.id());
    params.insert("sender", sender_account.id());
    params.insert("recipient", recipient_two.id());
    params.insert("effective", date);
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await?;

    let inline_balances = cala
        .balances()
        .effective()
        .list_cumulative_for_account(
            journal.id(),
            AccountId::from(inline_set.id()),
            date,
            all_balances_query(),
        )
        .await?;
    let inline_balances = balances_by_currency(inline_balances);
    let currencies: HashSet<_> = inline_balances.keys().copied().collect();
    assert_eq!(currencies, HashSet::from([Currency::BTC, Currency::USD]));

    let inline_btc = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), inline_set.id(), Currency::BTC, date)
        .await?;
    assert_eq!(
        inline_balances[&Currency::BTC].balance_type,
        inline_btc.balance_type
    );
    assert_eq!(inline_balances[&Currency::BTC].details, inline_btc.details);

    let inline_usd = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), inline_set.id(), Currency::USD, date)
        .await?;
    assert_eq!(
        inline_balances[&Currency::USD].balance_type,
        inline_usd.balance_type
    );
    assert_eq!(inline_balances[&Currency::USD].details, inline_usd.details);

    let recipient_one_btc = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), recipient_one.id(), Currency::BTC, date)
        .await?;
    let recipient_two_btc = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), recipient_two.id(), Currency::BTC, date)
        .await?;
    assert_balance_amounts_sum(
        &inline_balances[&Currency::BTC],
        &recipient_one_btc,
        &recipient_two_btc,
    );

    let recipient_one_usd = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), recipient_one.id(), Currency::USD, date)
        .await?;
    let recipient_two_usd = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), recipient_two.id(), Currency::USD, date)
        .await?;
    assert_balance_amounts_sum(
        &inline_balances[&Currency::USD],
        &recipient_one_usd,
        &recipient_two_usd,
    );

    helpers::eventually("EC set effective balances converge", || {
        let cala = cala.clone();
        let journal_id = journal.id();
        let ec_id = ec_set.id();
        let inline_btc = inline_balances[&Currency::BTC].settled();
        let inline_usd = inline_balances[&Currency::USD].settled();
        async move {
            let btc_ok = matches!(
                cala.balances()
                    .effective()
                    .find_cumulative(journal_id, ec_id, Currency::BTC, date)
                    .await,
                Ok(bal) if bal.settled() == inline_btc
            );
            let usd_ok = matches!(
                cala.balances()
                    .effective()
                    .find_cumulative(journal_id, ec_id, Currency::USD, date)
                    .await,
                Ok(bal) if bal.settled() == inline_usd
            );
            Ok(btc_ok && usd_ok)
        }
    })
    .await?;

    let ec_balances = cala
        .balances()
        .effective()
        .list_cumulative_for_account(
            journal.id(),
            AccountId::from(ec_set.id()),
            date,
            all_balances_query(),
        )
        .await?;
    let ec_balances = balances_by_currency(ec_balances);
    let currencies: HashSet<_> = ec_balances.keys().copied().collect();
    assert_eq!(currencies, HashSet::from([Currency::BTC, Currency::USD]));

    for currency in [Currency::BTC, Currency::USD] {
        assert_balance_amounts_eq(&ec_balances[&currency], &inline_balances[&currency]);
    }

    cala.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn list_range_balances_for_account() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .ec_rollup_enabled(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala
        .journals()
        .create(helpers::test_journal_with_effective_balances())
        .await?;

    let (sender, receiver) = helpers::test_accounts();
    let sender_account = cala.accounts().create(sender).await?;
    let recipient_account = cala.accounts().create(receiver).await?;

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code))
        .await?;

    let from = NaiveDate::from_ymd_opt(2025, 6, 20).unwrap();
    let before_from = NaiveDate::from_ymd_opt(2025, 6, 19).unwrap();

    let mut params = Params::new();
    params.insert("journal_id", journal.id());
    params.insert("sender", sender_account.id());
    params.insert("recipient", recipient_account.id());
    params.insert("effective", before_from);
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await?;

    let mut params = Params::new();
    params.insert("journal_id", journal.id());
    params.insert("sender", sender_account.id());
    params.insert("recipient", recipient_account.id());
    params.insert("effective", from);
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await?;

    let ranges = cala
        .balances()
        .effective()
        .list_in_range_for_account(
            journal.id(),
            recipient_account.id(),
            from,
            Some(from),
            all_balances_query(),
        )
        .await?;
    let ranges = ranges_by_currency(ranges);
    let currencies: HashSet<_> = ranges.keys().copied().collect();
    assert_eq!(currencies, HashSet::from([Currency::BTC, Currency::USD]));

    let btc = cala
        .balances()
        .effective()
        .find_in_range(
            journal.id(),
            recipient_account.id(),
            Currency::BTC,
            from,
            Some(from),
        )
        .await?;
    assert_balance_range_details_eq(&ranges[&Currency::BTC], &btc);

    let usd = cala
        .balances()
        .effective()
        .find_in_range(
            journal.id(),
            recipient_account.id(),
            Currency::USD,
            from,
            Some(from),
        )
        .await?;
    assert_balance_range_details_eq(&ranges[&Currency::USD], &usd);

    let fresh = cala.accounts().create(helpers::test_accounts().0).await?;
    let empty = cala
        .balances()
        .effective()
        .list_in_range_for_account(
            journal.id(),
            fresh.id(),
            from,
            Some(from),
            all_balances_query(),
        )
        .await?;
    let empty = ranges_by_currency(empty);
    assert!(empty.is_empty());

    Ok(())
}

#[tokio::test]
async fn list_range_balances_for_accounts() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .ec_rollup_enabled(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala
        .journals()
        .create(helpers::test_journal_with_effective_balances())
        .await?;

    let (sender, receiver) = helpers::test_accounts();
    let sender_account = cala.accounts().create(sender).await?;
    let recipient_account = cala.accounts().create(receiver).await?;

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code))
        .await?;

    let from = NaiveDate::from_ymd_opt(2025, 6, 21).unwrap();
    let before_from = NaiveDate::from_ymd_opt(2025, 6, 20).unwrap();

    let mut params = Params::new();
    params.insert("journal_id", journal.id());
    params.insert("sender", sender_account.id());
    params.insert("recipient", recipient_account.id());
    params.insert("effective", before_from);
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await?;

    let mut params = Params::new();
    params.insert("journal_id", journal.id());
    params.insert("sender", sender_account.id());
    params.insert("recipient", recipient_account.id());
    params.insert("effective", from);
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await?;

    let expected_ids = [
        (journal.id(), recipient_account.id(), Currency::BTC),
        (journal.id(), recipient_account.id(), Currency::USD),
        (journal.id(), sender_account.id(), Currency::BTC),
        (journal.id(), sender_account.id(), Currency::USD),
    ];
    let expected = cala
        .balances()
        .effective()
        .find_all_in_range(&expected_ids, from, Some(from))
        .await?;

    let actual = cala
        .balances()
        .effective()
        .list_in_range_for_accounts(
            journal.id(),
            &[recipient_account.id(), sender_account.id()],
            from,
            Some(from),
            all_balances_query(),
        )
        .await?;
    let actual = ranges_by_id(actual);

    assert_eq!(
        actual.keys().copied().collect::<HashSet<_>>(),
        expected.keys().copied().collect::<HashSet<_>>()
    );
    for id in expected.keys() {
        assert_balance_range_details_eq(&actual[id], &expected[id]);
    }

    Ok(())
}

#[tokio::test]
async fn list_range_balances_for_account_sets() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala
        .journals()
        .create(helpers::test_journal_with_effective_balances())
        .await?;

    let (sender, receiver) = helpers::test_accounts();
    let sender_account = cala.accounts().create(sender).await?;
    let recipient_one = cala.accounts().create(receiver).await?;
    let (_, receiver_two) = helpers::test_accounts();
    let recipient_two = cala.accounts().create(receiver_two).await?;

    let inline_set = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("Inline Range Set")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::Synchronous)
                .build()?,
        )
        .await?;
    let ec_set = cala
        .account_sets()
        .create(
            NewAccountSet::builder()
                .id(AccountSetId::new())
                .name("EC Range Set")
                .journal_id(journal.id())
                .balance_rollup(BalanceRollup::EventuallyConsistent)
                .build()?,
        )
        .await?;
    cala.account_sets()
        .add_member(inline_set.id(), recipient_one.id())
        .await?;
    cala.account_sets()
        .add_member(inline_set.id(), recipient_two.id())
        .await?;
    cala.account_sets()
        .add_member(ec_set.id(), recipient_one.id())
        .await?;
    cala.account_sets()
        .add_member(ec_set.id(), recipient_two.id())
        .await?;

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code))
        .await?;

    let from = NaiveDate::from_ymd_opt(2025, 6, 22).unwrap();
    let before_from = NaiveDate::from_ymd_opt(2025, 6, 21).unwrap();

    for (recipient, effective) in [
        (recipient_one.id(), before_from),
        (recipient_two.id(), before_from),
        (recipient_one.id(), from),
        (recipient_two.id(), from),
    ] {
        let mut params = Params::new();
        params.insert("journal_id", journal.id());
        params.insert("sender", sender_account.id());
        params.insert("recipient", recipient);
        params.insert("effective", effective);
        cala.post_transaction(TransactionId::new(), &tx_code, params)
            .await?;
    }

    let inline_ranges = cala
        .balances()
        .effective()
        .list_in_range_for_account(
            journal.id(),
            AccountId::from(inline_set.id()),
            from,
            Some(from),
            all_balances_query(),
        )
        .await?;
    let inline_ranges = ranges_by_currency(inline_ranges);
    let currencies: HashSet<_> = inline_ranges.keys().copied().collect();
    assert_eq!(currencies, HashSet::from([Currency::BTC, Currency::USD]));

    let inline_btc = cala
        .balances()
        .effective()
        .find_in_range(
            journal.id(),
            inline_set.id().into(),
            Currency::BTC,
            from,
            Some(from),
        )
        .await?;
    assert_balance_range_details_eq(&inline_ranges[&Currency::BTC], &inline_btc);

    let inline_usd = cala
        .balances()
        .effective()
        .find_in_range(
            journal.id(),
            inline_set.id().into(),
            Currency::USD,
            from,
            Some(from),
        )
        .await?;
    assert_balance_range_details_eq(&inline_ranges[&Currency::USD], &inline_usd);

    let recipient_one_btc = cala
        .balances()
        .effective()
        .find_in_range(
            journal.id(),
            recipient_one.id(),
            Currency::BTC,
            from,
            Some(from),
        )
        .await?;
    let recipient_two_btc = cala
        .balances()
        .effective()
        .find_in_range(
            journal.id(),
            recipient_two.id(),
            Currency::BTC,
            from,
            Some(from),
        )
        .await?;
    assert_balance_range_amounts_sum(
        &inline_ranges[&Currency::BTC],
        &recipient_one_btc,
        &recipient_two_btc,
    );

    let recipient_one_usd = cala
        .balances()
        .effective()
        .find_in_range(
            journal.id(),
            recipient_one.id(),
            Currency::USD,
            from,
            Some(from),
        )
        .await?;
    let recipient_two_usd = cala
        .balances()
        .effective()
        .find_in_range(
            journal.id(),
            recipient_two.id(),
            Currency::USD,
            from,
            Some(from),
        )
        .await?;
    assert_balance_range_amounts_sum(
        &inline_ranges[&Currency::USD],
        &recipient_one_usd,
        &recipient_two_usd,
    );

    helpers::eventually("EC set effective ranges converge", || {
        let cala = cala.clone();
        let journal_id = journal.id();
        let ec_id = AccountId::from(ec_set.id());
        let inline_btc = inline_ranges[&Currency::BTC].close.settled();
        let inline_usd = inline_ranges[&Currency::USD].close.settled();
        async move {
            let ranges = cala
                .balances()
                .effective()
                .list_in_range_for_account(
                    journal_id,
                    ec_id,
                    from,
                    Some(from),
                    all_balances_query(),
                )
                .await?;
            let ranges = ranges_by_currency(ranges);
            let btc_ok =
                matches!(ranges.get(&Currency::BTC), Some(r) if r.close.settled() == inline_btc);
            let usd_ok =
                matches!(ranges.get(&Currency::USD), Some(r) if r.close.settled() == inline_usd);
            Ok(btc_ok && usd_ok)
        }
    })
    .await?;

    let ec_ranges = cala
        .balances()
        .effective()
        .list_in_range_for_account(
            journal.id(),
            AccountId::from(ec_set.id()),
            from,
            Some(from),
            all_balances_query(),
        )
        .await?;
    let ec_ranges = ranges_by_currency(ec_ranges);
    let currencies: HashSet<_> = ec_ranges.keys().copied().collect();
    assert_eq!(currencies, HashSet::from([Currency::BTC, Currency::USD]));

    for currency in [Currency::BTC, Currency::USD] {
        assert_balance_range_amounts_eq(&ec_ranges[&currency], &inline_ranges[&currency]);
    }

    cala.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn ec_account_set_effective_balance_convergence() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let cala_config = CalaLedgerConfig::builder()
        .pool(pool)
        .exec_migrations(false)
        .build()?;
    let cala = CalaLedger::init(cala_config).await?;

    let journal = cala
        .journals()
        .create(helpers::test_journal_with_effective_balances())
        .await
        .unwrap();

    let (sender, receiver) = helpers::test_accounts();
    let sender_account = cala.accounts().create(sender).await.unwrap();
    let recipient_account = cala.accounts().create(receiver).await.unwrap();

    let tx_code = Alphanumeric.sample_string(&mut rand::rng(), 32);
    cala.tx_templates()
        .create(helpers::currency_conversion_template(&tx_code))
        .await
        .unwrap();

    // Inline set — effective balances updated immediately on post
    let inline_set = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("Inline Set")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::Synchronous)
        .build()
        .unwrap();
    let inline_set = cala.account_sets().create(inline_set).await.unwrap();

    // EC set — effective balances only appear after recalculate
    let ec_set = NewAccountSet::builder()
        .id(AccountSetId::new())
        .name("EC Set")
        .journal_id(journal.id())
        .balance_rollup(BalanceRollup::EventuallyConsistent)
        .build()
        .unwrap();
    let ec_set = cala.account_sets().create(ec_set).await.unwrap();

    cala.account_sets()
        .add_member(inline_set.id(), recipient_account.id())
        .await
        .unwrap();
    cala.account_sets()
        .add_member(ec_set.id(), recipient_account.id())
        .await
        .unwrap();

    // --- Post 2 transactions on different effective dates ---
    let date1 = NaiveDate::from_ymd_opt(2025, 3, 10).unwrap();
    let date2 = NaiveDate::from_ymd_opt(2025, 3, 20).unwrap();

    let mut params = Params::new();
    params.insert("journal_id", journal.id());
    params.insert("sender", sender_account.id());
    params.insert("recipient", recipient_account.id());
    params.insert("effective", date1);
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await
        .unwrap();

    let mut params = Params::new();
    params.insert("journal_id", journal.id());
    params.insert("sender", sender_account.id());
    params.insert("recipient", recipient_account.id());
    params.insert("effective", date2);
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await
        .unwrap();

    // Inline set should already have effective balances
    let inline_d1 = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), inline_set.id(), Currency::BTC, date1)
        .await?;
    assert_eq!(inline_d1.settled(), dec!(1290));

    let inline_d2 = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), inline_set.id(), Currency::BTC, date2)
        .await?;
    assert_eq!(inline_d2.settled(), dec!(2580));

    let await_btc_at = |date: NaiveDate, expected: rust_decimal::Decimal, what: &'static str| {
        let cala = cala.clone();
        let journal_id = journal.id();
        let ec_id = ec_set.id();
        helpers::eventually(what, move || {
            let cala = cala.clone();
            async move {
                Ok(matches!(
                    cala.balances()
                        .effective()
                        .find_cumulative(journal_id, ec_id, Currency::BTC, date)
                        .await,
                    Ok(bal) if bal.settled() == expected
                ))
            }
        })
    };

    await_btc_at(date1, inline_d1.settled(), "EC BTC at date1 converges").await?;
    await_btc_at(date2, inline_d2.settled(), "EC BTC at date2 converges").await?;

    let ec_d2 = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), ec_set.id(), Currency::BTC, date2)
        .await?;
    assert_eq!(
        ec_d2.settled(),
        inline_d2.settled(),
        "BTC at date2 mismatch"
    );

    // Also verify USD settled + pending
    let inline_usd_d2 = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), inline_set.id(), Currency::USD, date2)
        .await?;
    helpers::eventually("EC USD at date2 converges", || {
        let cala = cala.clone();
        let journal_id = journal.id();
        let ec_id = ec_set.id();
        let expected_settled = inline_usd_d2.settled();
        let expected_pending = inline_usd_d2.pending();
        async move {
            Ok(matches!(
                cala.balances()
                    .effective()
                    .find_cumulative(journal_id, ec_id, Currency::USD, date2)
                    .await,
                Ok(bal) if bal.settled() == expected_settled
                    && bal.pending() == expected_pending
            ))
        }
    })
    .await?;

    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let ec_d2_again = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), ec_set.id(), Currency::BTC, date2)
        .await?;
    assert_eq!(
        ec_d2.settled(),
        ec_d2_again.settled(),
        "should stay converged"
    );

    // --- Backdated increment: post a transaction between date1 and date2.
    // The consumer must rebuild the EC set's effective suffix from date3
    // onward (date3's event carries the date), leaving date1 intact and
    // rolling date3's amount into date2's cumulative balance.
    let date3 = NaiveDate::from_ymd_opt(2025, 3, 15).unwrap();
    let mut params = Params::new();
    params.insert("journal_id", journal.id());
    params.insert("sender", sender_account.id());
    params.insert("recipient", recipient_account.id());
    params.insert("effective", date3);
    cala.post_transaction(TransactionId::new(), &tx_code, params)
        .await
        .unwrap();

    // date3 cumulative should be 2580 (date1 + date3)
    let inline_d3 = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), inline_set.id(), Currency::BTC, date3)
        .await?;
    await_btc_at(date3, inline_d3.settled(), "EC BTC at date3 converges").await?;

    // date1 cumulative should still be 1290 (only 1 tx at or before date1)
    let ec_d1_after = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), ec_set.id(), Currency::BTC, date1)
        .await?;
    let inline_d1_after = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), inline_set.id(), Currency::BTC, date1)
        .await?;
    assert_eq!(ec_d1_after.settled(), inline_d1_after.settled());

    // date2 cumulative should be 3870 (all 3 txs)
    let ec_d2_final = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), ec_set.id(), Currency::BTC, date2)
        .await?;
    let inline_d2_final = cala
        .balances()
        .effective()
        .find_cumulative(journal.id(), inline_set.id(), Currency::BTC, date2)
        .await?;
    assert_eq!(ec_d2_final.settled(), inline_d2_final.settled());

    cala.shutdown().await?;
    Ok(())
}
