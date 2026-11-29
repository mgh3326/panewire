-- hk 7320: a needs-person park's operator-desk notice is judged once per
-- request and reason set. The stable lane-event id handles a restart between
-- delivery and this marker; 0/empty means no set was delivered yet.
ALTER TABLE spawn_operations ADD COLUMN IF NOT EXISTS park_desk_notice_reason TEXT NOT NULL DEFAULT '';
