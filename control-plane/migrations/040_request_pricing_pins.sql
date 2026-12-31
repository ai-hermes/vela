ALTER TABLE vela.pricing_versions
    ADD CONSTRAINT pricing_versions_version_digest_key UNIQUE (version, digest);

CREATE TABLE vela.request_pricing_pins (
    request_id uuid PRIMARY KEY REFERENCES vela.agent_requests (id) ON DELETE CASCADE,
    version text NOT NULL,
    digest text NOT NULL,
    FOREIGN KEY (version, digest) REFERENCES vela.pricing_versions (version, digest)
);
