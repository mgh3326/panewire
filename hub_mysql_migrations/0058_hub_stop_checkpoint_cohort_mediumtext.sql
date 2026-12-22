-- hk 9732: the cohort is a JSON array of machine ids with no node-count cap,
-- and 993 ids of 63 bytes overflow TEXT, so under strict mode the stop
-- checkpoint write fails. The Postgres and SQLite TEXT columns have no such
-- limit.
-- applied-if: SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='hub_stop_checkpoints' AND column_name='cohort' AND data_type='mediumtext'
ALTER TABLE hub_stop_checkpoints MODIFY cohort MEDIUMTEXT NOT NULL;
