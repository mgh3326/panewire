-- hk 7401: serialize launch-fault opens and recovery across store handles.
CREATE TABLE IF NOT EXISTS launch_fault_episode_locks (
    machine TEXT PRIMARY KEY
);
