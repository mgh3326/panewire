-- applied-if: SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='hub_stop_nodes'
CREATE TABLE IF NOT EXISTS hub_stop_nodes (
    machine_id VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    last_seen BIGINT NOT NULL
);
