-- applied-if: SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='hub_running_instance'
CREATE TABLE hub_running_instance (
    slot VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    instance_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL
);
