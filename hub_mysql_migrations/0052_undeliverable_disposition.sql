-- applied-if: SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='lane_inbox' AND column_name='undeliverable_job_id'
-- hk 7578: the inbox row owns the undeliverable decision and both retryable
-- follow-up steps. The hub writes the stage and this marker in one transaction.
ALTER TABLE lane_inbox
  ADD COLUMN undeliverable_job_id VARCHAR(255) NOT NULL DEFAULT '',
  ADD COLUMN undeliverable_closed_at BIGINT NOT NULL DEFAULT 0,
  ADD COLUMN undeliverable_reason VARCHAR(64) NOT NULL DEFAULT '',
  ADD COLUMN undeliverable_source_lane VARCHAR(255) NOT NULL DEFAULT '',
  ADD COLUMN undeliverable_owner_lane VARCHAR(255) NOT NULL DEFAULT '',
  ADD COLUMN undeliverable_no_relay TINYINT NOT NULL DEFAULT 0,
  ADD COLUMN undeliverable_notices_filed TINYINT NOT NULL DEFAULT 0,
  ADD COLUMN undeliverable_relay_retired TINYINT NOT NULL DEFAULT 0;
