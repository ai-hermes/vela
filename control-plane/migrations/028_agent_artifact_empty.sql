-- D3a/D3b permit publishing zero-byte regular files. Keep tenant uploads
-- nonempty while allowing the measured empty object for Agent imports.
ALTER TABLE vela.artifacts DROP CONSTRAINT artifacts_size_check;
ALTER TABLE vela.artifacts
    ADD CONSTRAINT artifacts_size_check CHECK (
        size IS NULL OR size > 0 OR (source = 'agent' AND size = 0)
    );
