-- hk 7319: park_reason_since_ms is when the request's current park reason set
-- started (the wait start on the first park, then the moment the stored set
-- changed). The fleet page's "since" and the needs-person class read it, so it
-- is stored with the row and survives a hub restart. 0 means no park. Additive
-- only: an older hub neither reads nor writes the column.
ALTER TABLE spawn_operations ADD COLUMN IF NOT EXISTS park_reason_since_ms BIGINT NOT NULL DEFAULT 0;
