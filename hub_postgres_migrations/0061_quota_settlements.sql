-- Ends the hub still owes a predecessor's assignment after a quota replacement
-- (hk 9734). Open debts only: a finished row is deleted.
CREATE TABLE quota_settlements (
    job TEXT NOT NULL,
    node TEXT NOT NULL,
    epoch BIGINT NOT NULL CHECK(epoch>0),
    successor TEXT NOT NULL,
    successor_request TEXT NOT NULL,
    end_reason TEXT NOT NULL,
    data TEXT NOT NULL,
    confirmed INTEGER NOT NULL DEFAULT 0 CHECK(confirmed IN (0,1)),
    created_ms BIGINT NOT NULL,
    updated_ms BIGINT NOT NULL,
    PRIMARY KEY (job, node, epoch)
);
