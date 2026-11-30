-- hk 7483: a round-5 ladder step whose author is busy, dirty, unpushed or
-- waiting is owed, not refused. One row per (task, PR) holds the owed request;
-- it is not a stage and holds no reservation. Timestamps are unix milliseconds,
-- as spawn_operations keeps them.
CREATE TABLE IF NOT EXISTS ladder_deferred_steps (task_id TEXT NOT NULL, pr TEXT NOT NULL, job TEXT NOT NULL, round INTEGER NOT NULL, request TEXT NOT NULL, state TEXT NOT NULL, final_code TEXT NOT NULL DEFAULT '', reason TEXT NOT NULL DEFAULT '', first_ms BIGINT NOT NULL, last_ms BIGINT NOT NULL, prompt_ms BIGINT NOT NULL DEFAULT 0, prompted_round INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (task_id, pr));
