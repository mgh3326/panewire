-- Ends the hub still owes a predecessor's assignment after a quota replacement
-- (hk 9734). Open debts only: a finished row is deleted.
-- applied-if: SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='quota_settlements'
CREATE TABLE quota_settlements (
 job VARCHAR(255) NOT NULL,
 node VARCHAR(255) NOT NULL,
 epoch BIGINT NOT NULL,
 successor VARCHAR(255) NOT NULL,
 successor_request VARCHAR(255) NOT NULL,
 end_reason MEDIUMTEXT NOT NULL,
 data MEDIUMTEXT NOT NULL,
 confirmed INT NOT NULL DEFAULT 0,
 created_ms BIGINT NOT NULL,
 updated_ms BIGINT NOT NULL,
 PRIMARY KEY (job, node, epoch),
 CHECK (epoch>0),
 CHECK (confirmed IN (0,1))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
