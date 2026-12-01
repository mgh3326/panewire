-- applied-if: SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='hub_deploy_operations'
CREATE TABLE hub_deploy_operations (
    operation_id VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    instance_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    pinned BIGINT NOT NULL
);
