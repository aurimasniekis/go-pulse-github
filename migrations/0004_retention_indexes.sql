-- Indexes for the retention sweep.
-- Deleting a webhook_inbox row runs the ON DELETE SET NULL action on observations.inbox_id. Without an index on the
-- child column every deleted inbox row scanned all observations. An operator may create observations_inbox by hand as a
-- stopgap, so it keeps this exact name and every statement here is IF NOT EXISTS.
CREATE INDEX IF NOT EXISTS observations_inbox ON observations (inbox_id);

-- The sweep drops the body of processed and unrouted deliveries first, then deletes the bodiless rows later. Each
-- partial index holds only the rows one of the two statements is looking for, so a batch never re-reads rows the
-- other step owns (bodiless rows waiting for deletion would otherwise be scanned by every body-dropping batch).
CREATE INDEX IF NOT EXISTS webhook_inbox_body_expiry ON webhook_inbox (state, processed_at) WHERE body IS NOT NULL;
CREATE INDEX IF NOT EXISTS webhook_inbox_expired ON webhook_inbox (state, processed_at) WHERE body IS NULL;
