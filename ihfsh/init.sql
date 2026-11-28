CREATE TABLE IF NOT EXISTS received_data (
    id        UUID PRIMARY KEY,
    name      TEXT             NOT NULL,
    value     DOUBLE PRECISION NOT NULL,
    timestamp TIMESTAMP        NOT NULL,
    saved_at  TIMESTAMPTZ      NOT NULL DEFAULT now()
);
