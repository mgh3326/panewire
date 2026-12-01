-- applied-if: SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='hub_stop_checkpoints'
CREATE TABLE hub_stop_checkpoints (
    instance_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    cohort TEXT NOT NULL
);
