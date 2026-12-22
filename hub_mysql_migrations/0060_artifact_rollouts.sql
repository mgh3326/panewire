-- Artifact heads the hub has seen, with the lanes told and still owed, so a
-- restart continues the rollout (hk 9735).
-- applied-if: SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='artifact_rollouts'
CREATE TABLE artifact_rollouts (
 artifact VARCHAR(255) NOT NULL,
 head VARCHAR(255) NOT NULL,
 observed_ms BIGINT NOT NULL,
 installed_ms BIGINT NOT NULL,
 notice TEXT NOT NULL,
 parents MEDIUMTEXT NOT NULL,
 lanes MEDIUMTEXT NOT NULL,
 settled BIGINT NOT NULL,
 PRIMARY KEY (artifact, head)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
