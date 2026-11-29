-- hk 7381: cleaned launch faults can end a predecessor as lost before its
-- successor is accepted.
DROP INDEX IF EXISTS spawn_operations_terminal;
CREATE INDEX spawn_operations_terminal ON spawn_operations(terminal_ms) WHERE status IN ('succeeded','failed','refused','given_up','cancelled','lost');
