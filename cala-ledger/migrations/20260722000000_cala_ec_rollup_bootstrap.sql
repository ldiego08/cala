-- Tracks which EC account sets have been bootstrapped for the streaming
-- rollup.
--
-- One row per EC set that has been caught up once from member balance
-- history. `outbox_seq` (`S_b`) is the outbox MAX(sequence) recorded under
-- that set's exclusive lock — the handoff to the stream:
--
--   * sequence <= outbox_seq → already in the bootstrap; skip
--   * sequence >  outbox_seq → fold incrementally
--
-- No row means the set is not bootstrapped yet and must not be folded.
CREATE TABLE cala_account_set_bootstraps (
  account_set_id UUID PRIMARY KEY REFERENCES cala_account_sets(id),
  outbox_seq BIGINT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Lets the EC rollup quickly find every set that contains a leaf account.
CREATE INDEX idx_cala_account_set_member_accounts_member
  ON cala_account_set_member_accounts (member_account_id, account_set_id);
