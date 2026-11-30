-- hk 7578: the inbox row owns the undeliverable decision and both retryable
-- follow-up steps. The hub writes the stage and this marker in one transaction.
ALTER TABLE lane_inbox ADD COLUMN IF NOT EXISTS undeliverable_job_id TEXT NOT NULL DEFAULT '';
ALTER TABLE lane_inbox ADD COLUMN IF NOT EXISTS undeliverable_closed_at BIGINT NOT NULL DEFAULT 0;
ALTER TABLE lane_inbox ADD COLUMN IF NOT EXISTS undeliverable_reason TEXT NOT NULL DEFAULT '';
ALTER TABLE lane_inbox ADD COLUMN IF NOT EXISTS undeliverable_source_lane TEXT NOT NULL DEFAULT '';
ALTER TABLE lane_inbox ADD COLUMN IF NOT EXISTS undeliverable_owner_lane TEXT NOT NULL DEFAULT '';
ALTER TABLE lane_inbox ADD COLUMN IF NOT EXISTS undeliverable_no_relay INTEGER NOT NULL DEFAULT 0;
ALTER TABLE lane_inbox ADD COLUMN IF NOT EXISTS undeliverable_notices_filed INTEGER NOT NULL DEFAULT 0;
ALTER TABLE lane_inbox ADD COLUMN IF NOT EXISTS undeliverable_relay_retired INTEGER NOT NULL DEFAULT 0;
