-- Artifact rollout state, so a hub restart continues where it stopped
-- (hk 9735): every seen head with its lanes, and the last head told per lane.
CREATE TABLE artifact_rollouts (
    artifact TEXT NOT NULL,
    head TEXT NOT NULL,
    observed_ms BIGINT NOT NULL,
    installed_ms BIGINT NOT NULL,
    notice TEXT NOT NULL,
    parents TEXT NOT NULL,
    lanes TEXT NOT NULL,
    settled BIGINT NOT NULL,
    PRIMARY KEY (artifact, head)
);
CREATE TABLE artifact_lane_heads (
    artifact TEXT NOT NULL,
    lane TEXT NOT NULL,
    head TEXT NOT NULL,
    told_ms BIGINT NOT NULL,
    PRIMARY KEY (artifact, lane)
);
