-- Cluster-wide API rate limiter state: one row per limiter holds the next free call slot (leaky bucket with fixed spacing).
CREATE TABLE finedge_rate_limiter (
    limiter_id TEXT PRIMARY KEY,
    next_slot  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO finedge_rate_limiter (limiter_id) VALUES ('finedge-api');
