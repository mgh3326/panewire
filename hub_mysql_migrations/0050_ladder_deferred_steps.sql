-- applied-if: SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='ladder_deferred_steps'
-- hk 7483: a round-5 ladder step whose author is busy, dirty, unpushed or
-- waiting is owed, not refused. One row per (task, PR) holds the owed request;
-- it is not a stage and holds no reservation. Timestamps are unix milliseconds,
-- as spawn_operations keeps them.
CREATE TABLE IF NOT EXISTS ladder_deferred_steps (
  task_id VARCHAR(64) NOT NULL,
  pr VARCHAR(255) NOT NULL,
  job VARCHAR(255) NOT NULL,
  round INT NOT NULL,
  request MEDIUMTEXT NOT NULL,
  state VARCHAR(16) NOT NULL,
  final_code VARCHAR(64) NOT NULL DEFAULT '',
  reason VARCHAR(32) NOT NULL DEFAULT '',
  first_ms BIGINT NOT NULL,
  last_ms BIGINT NOT NULL,
  prompt_ms BIGINT NOT NULL DEFAULT 0,
  prompted_round INT NOT NULL DEFAULT 0,
  PRIMARY KEY (task_id, pr)
);
