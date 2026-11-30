-- hk 7517: the owed ladder step's reason holds the end text of the step as
-- well as the closed reason set. Migration 0050 sized it VARCHAR(32), which a
-- job-id-bearing end text overflows; under strict mode the write fails and the
-- step never reaches its owner notice. The width matches
-- ladderDeferralReasonLimit (text_bounds.go), and the Postgres column is TEXT.
-- applied-if: SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='ladder_deferred_steps' AND column_name='reason' AND character_maximum_length=1024
ALTER TABLE ladder_deferred_steps MODIFY reason VARCHAR(1024) NOT NULL DEFAULT '';
