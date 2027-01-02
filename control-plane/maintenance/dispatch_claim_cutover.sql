-- One-time offline A2 cutover. Keep the deadline sweep off. Pause ingress
-- and relay, stop all old dispatchers, cancelers and reconcilers, and drain
-- in-flight RPCs before running with ON_ERROR_STOP. Never mix generations.
-- A missing publish receipt cannot prove non-delivery (XADD may have won).
-- Dedicated workers always marked possible Submit before RPC. Leave unstarted
-- dedicated requests available for normal wake or local cancellation.
-- Treat remaining unclaimed rows as unknown except pins that old workers
-- could never Submit (run budget and tool policy are gated before admission).
-- On error alert on the request ID, keep workers stopped and investigate
-- the original route. Never substitute a newer binding or delete a claim.
-- After success start only upgraded workers. Replay checks pinned runtime
-- identity without waking before Submit. Monitor unknown Submit errors and
-- outstanding claims before enabling A5. Do not roll back to old workers.
DO $$
DECLARE
    bad uuid;
BEGIN
    LOCK TABLE vela.agent_requests, vela.dispatch_claims IN SHARE ROW EXCLUSIVE MODE;

    SELECT r.id INTO bad FROM vela.agent_requests r
    LEFT JOIN vela.actor_bindings b ON b.id = r.binding_id AND b.tenant_id = r.tenant_id
        AND b.agent_id = r.agent_id AND b.harness_id = r.harness_id
    LEFT JOIN vela.dispatch_claims c ON c.request_id = r.id
    WHERE r.status = 'queued' AND (
        b.id IS NULL OR b.actor_uid = '' OR b.harness_id = '' OR b.cluster_id = ''
        OR b.atespace = '' OR b.actor_name = '' OR c.binding_id <> r.binding_id
        OR (b.aggregate_id IS NULL) <> (c.fence_epoch = -1)
        OR (b.aggregate_id IS NOT NULL AND NOT EXISTS (
            SELECT FROM vela.aggregate_bindings a WHERE a.active_binding_id = b.id
                AND a.tenant_id = r.tenant_id AND a.agent_id = r.agent_id
                AND a.aggregate_id = r.aggregate_id AND b.aggregate_id = r.aggregate_id))
    ) LIMIT 1;
    IF bad IS NOT NULL THEN
        RAISE EXCEPTION 'Unverified queued dispatch route for request %', bad;
    END IF;

    WITH claimed AS (
        INSERT INTO vela.dispatch_claims (request_id, binding_id, owner, fence_epoch, expires_at)
        SELECT r.id, r.binding_id, gen_random_uuid(), COALESCE(a.config_fence_epoch, -1), clock_timestamp()
        FROM vela.agent_requests r
        JOIN vela.actor_bindings b ON b.id = r.binding_id
        LEFT JOIN vela.aggregate_bindings a ON a.active_binding_id = b.id AND b.aggregate_id IS NOT NULL
        WHERE r.status = 'queued'
          AND (b.aggregate_id IS NULL OR r.dedicated_dispatch_started)
          AND NOT EXISTS (SELECT FROM vela.request_run_budgets WHERE request_id = r.id)
          AND NOT EXISTS (SELECT FROM vela.request_tool_call_pins WHERE request_id = r.id)
        ON CONFLICT (request_id) DO NOTHING
        RETURNING request_id
    )
    UPDATE vela.agent_requests SET dedicated_dispatch_started = true
    WHERE id IN (SELECT request_id FROM claimed);
END $$;
