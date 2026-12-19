-- Publish request row changes so each API process can wake SSE streams
-- instead of polling the database per connection.
CREATE OR REPLACE FUNCTION vela.notify_agent_request() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('vela_requests', NEW.id::text);
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS agent_requests_notify ON vela.agent_requests;
CREATE TRIGGER agent_requests_notify
    AFTER INSERT OR UPDATE ON vela.agent_requests
    FOR EACH ROW
    EXECUTE FUNCTION vela.notify_agent_request();
