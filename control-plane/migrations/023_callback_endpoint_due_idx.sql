-- Speed up callback endpoint claiming: candidate selection, in-flight counts
-- and MIN(next_attempt_at) ordering all filter one endpoint's pending or
-- delivering rows. Keep the existing endpoint_id index for general joins and
-- add a partial (endpoint_id, next_attempt_at) index for the claim path.
CREATE INDEX callback_deliveries_endpoint_due_idx
    ON vela.callback_deliveries (endpoint_id, next_attempt_at)
    WHERE status IN ('pending', 'delivering')
      AND endpoint_id IS NOT NULL;
