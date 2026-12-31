CREATE SEQUENCE vela.pricing_version_seq START WITH 1;

CREATE TABLE vela.pricing_versions (
    version text PRIMARY KEY DEFAULT ('p-' || nextval('vela.pricing_version_seq')),
    table_jcs bytea NOT NULL CHECK (octet_length(table_jcs) <= 65536),
    digest text NOT NULL,
    published_by text NOT NULL,
    published_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
ALTER SEQUENCE vela.pricing_version_seq OWNED BY vela.pricing_versions.version;

CREATE TABLE vela.pricing_current (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version text NOT NULL REFERENCES vela.pricing_versions (version)
);

CREATE TABLE vela.pricing_publications (
    version text PRIMARY KEY REFERENCES vela.pricing_versions (version),
    previous_version text REFERENCES vela.pricing_versions (version),
    digest text NOT NULL,
    published_by text NOT NULL,
    published_at timestamptz NOT NULL
);

WITH seed AS (
    INSERT INTO vela.pricing_versions (table_jcs, digest, published_by)
    VALUES (convert_to('{"providers":{},"schemaVersion":1}', 'UTF8'),
            'sha256:6b369ca6433ec4620d53359b49e4e98099251ca86273155ca8d13e95dbe0e18a', 'migration')
    RETURNING version, digest, published_by, published_at
), set_current AS (
    INSERT INTO vela.pricing_current (version) SELECT version FROM seed
)
INSERT INTO vela.pricing_publications (version, digest, published_by, published_at)
SELECT version, digest, published_by, published_at FROM seed;
