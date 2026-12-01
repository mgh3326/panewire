-- Preserve the complete selection stamp on the durable consult row so a
-- same-family fallback is visible through the consult record.
-- applied-if: SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='consult_requests' AND column_name='consult_stamp'
ALTER TABLE consult_requests ADD COLUMN consult_stamp TEXT NOT NULL DEFAULT ('');
