-- The machine that relayed a row and the producer's event id, for the
-- ack-state lookup. Rows from before keep an empty sender; their event id is
-- read back from the stored payload.
ALTER TABLE lane_inbox ADD COLUMN sender TEXT NOT NULL DEFAULT '';
ALTER TABLE lane_inbox ADD COLUMN event_id TEXT NOT NULL DEFAULT '';
-- Postgres text cannot hold U+0000, and both -> and ->> decode every string of
-- the document, so an escaped NUL in any field would abort the statement. Each
-- cast therefore reads a rewritten copy of the payload. The inner replace()
-- writes every escaped backslash (two backslashes) as the escape of U+005C,
-- the same character; after that the six characters of the NUL escape can only
-- be a real one. The outer replace() turns it into the escape of U+0001 in one
-- copy and U+0002 in the other. A row whose raw event_id differs between the
-- two held a NUL there and is left empty; every other event_id is read as sent.
-- CASE keeps the cast from running on a payload that is not a JSON object (the
-- hub only writes objects, so this guards hand-edited rows). The patterns use
-- bracket classes and chr(92), the backslash, so no string-literal escaping
-- decides what they match.
UPDATE lane_inbox SET event_id=COALESCE(replace(replace(payload, chr(92) || chr(92), chr(92) || 'u005c'), chr(92) || 'u0000', chr(92) || 'u0001')::json->>'event_id','') WHERE CASE WHEN payload ~ '^[[:space:]]*[{]' THEN (replace(replace(payload, chr(92) || chr(92), chr(92) || 'u005c'), chr(92) || 'u0000', chr(92) || 'u0001')::json->'event_id')::text = (replace(replace(payload, chr(92) || chr(92), chr(92) || 'u005c'), chr(92) || 'u0000', chr(92) || 'u0002')::json->'event_id')::text ELSE false END;
CREATE INDEX lane_inbox_event_id ON lane_inbox(event_id) WHERE event_id<>'';
