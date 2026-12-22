-- The machine that relayed a row and the producer's event id, for the
-- ack-state lookup. Rows from before keep an empty sender; their event id is
-- read back from the stored payload.
ALTER TABLE lane_inbox ADD COLUMN sender TEXT NOT NULL DEFAULT '';
ALTER TABLE lane_inbox ADD COLUMN event_id TEXT NOT NULL DEFAULT '';
-- Postgres text cannot hold U+0000, and both -> and ->> decode every string of
-- the document, so an escaped NUL in any field would abort the statement. Each
-- cast therefore reads a copy of the payload with the six characters of that
-- escape rewritten to the escape of U+0001: the same length, and an escaped
-- backslash followed by u0000 stays valid JSON. A row whose raw event_id then
-- holds that escape is skipped; -> keeps the value as written, which is what
-- the check reads.
-- CASE keeps the cast from running on a payload that is not a JSON object (the
-- hub only writes objects, so this guards hand-edited rows). The patterns use
-- bracket classes and chr(92), the backslash, so no string-literal escaping
-- decides what they match.
UPDATE lane_inbox SET event_id=COALESCE(replace(payload, chr(92) || 'u0000', chr(92) || 'u0001')::json->>'event_id','') WHERE CASE WHEN payload ~ '^[[:space:]]*[{]' THEN position(chr(92) || 'u0001' IN (replace(payload, chr(92) || 'u0000', chr(92) || 'u0001')::json->'event_id')::text) = 0 ELSE false END;
CREATE INDEX lane_inbox_event_id ON lane_inbox(event_id) WHERE event_id<>'';
