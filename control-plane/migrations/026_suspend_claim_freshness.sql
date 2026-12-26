-- A successful suspend claim is the freshness boundary for suspend tool
-- snapshots. Capture and stale-marker writes can both fail, so the read path
-- must be able to reject history from before the current claim without them.
ALTER TABLE vela.aggregate_bindings
    ADD COLUMN suspend_claimed_at timestamptz;
