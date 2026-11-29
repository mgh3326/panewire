-- hk 7321: durable host/reason episode generations keep a launch-fault notice
-- stable across relay retries and hub restarts, and reopen only after recovery.
CREATE TABLE IF NOT EXISTS launch_fault_episodes (
    machine TEXT NOT NULL,
    reason TEXT NOT NULL,
    generation BIGINT NOT NULL,
    active INTEGER NOT NULL,
    event_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    delivered INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(machine, reason, generation)
);
