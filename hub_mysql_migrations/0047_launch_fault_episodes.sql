-- hk 7321: persist one retryable lane event per host/reason episode.
-- applied-if: SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='launch_fault_episodes'
CREATE TABLE launch_fault_episodes (
    machine VARCHAR(255) NOT NULL,
    reason VARCHAR(255) NOT NULL,
    generation BIGINT NOT NULL,
    active INTEGER NOT NULL,
    event_id VARCHAR(255) NOT NULL,
    payload TEXT NOT NULL,
    delivered INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(machine, reason, generation)
);
