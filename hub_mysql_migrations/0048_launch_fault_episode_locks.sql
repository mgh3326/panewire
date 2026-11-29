-- hk 7401: serialize launch-fault opens and recovery across store handles.
-- applied-if: SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='launch_fault_episode_locks'
CREATE TABLE launch_fault_episode_locks (
    machine VARCHAR(255) NOT NULL PRIMARY KEY
);
