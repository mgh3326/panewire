-- Preserve the complete selection stamp on the durable consult row so a
-- same-family fallback is visible through the consult record.
ALTER TABLE consult_requests ADD COLUMN consult_stamp TEXT NOT NULL DEFAULT ('');
