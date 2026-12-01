CREATE TABLE hub_deploy_operations (
    operation_id VARCHAR(16) PRIMARY KEY,
    instance_id VARCHAR(36) NOT NULL,
    pinned BIGINT NOT NULL
);
