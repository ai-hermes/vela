DROP INDEX vela.request_waits_pending_uq;
CREATE UNIQUE INDEX request_waits_pending_uq ON vela.request_waits (request_uuid, pending_id)
    WHERE subject_type = 'submission_input' AND state <> 'void';
