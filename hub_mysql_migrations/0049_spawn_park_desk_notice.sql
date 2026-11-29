-- hk 7320: a needs-person park's operator-desk notice is judged once per
-- request and reason set. The stable lane-event id handles a restart between
-- delivery and this marker; empty means no set was delivered yet.
-- applied-if: SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='spawn_operations' AND column_name='park_desk_notice_reason'
ALTER TABLE spawn_operations ADD COLUMN park_desk_notice_reason VARCHAR(1024) NOT NULL DEFAULT '';
