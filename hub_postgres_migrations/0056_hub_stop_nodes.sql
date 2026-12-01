CREATE TABLE IF NOT EXISTS hub_stop_nodes (
    machine_id TEXT PRIMARY KEY,
    last_seen BIGINT NOT NULL
);
