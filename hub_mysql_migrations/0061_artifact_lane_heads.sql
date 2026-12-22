-- The last artifact head told to each lane, so a restart does not announce an
-- older one (hk 9735).
-- applied-if: SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='artifact_lane_heads'
CREATE TABLE artifact_lane_heads (
 artifact VARCHAR(255) NOT NULL,
 lane VARCHAR(255) NOT NULL,
 head VARCHAR(255) NOT NULL,
 told_ms BIGINT NOT NULL,
 PRIMARY KEY (artifact, lane)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
