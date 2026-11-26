-- Unified time-series store for the D4 Hub demo.
CREATE TABLE IF NOT EXISTS measurements (
    ts           timestamptz NOT NULL,
    tag          text        NOT NULL,
    source       text        NOT NULL,
    value_double double precision,
    value_bool   boolean,
    quality      text
);

CREATE INDEX IF NOT EXISTS measurements_tag_ts_idx
    ON measurements (tag, ts DESC);

-- Convenience view: latest sample per tag.
CREATE OR REPLACE VIEW latest_measurements AS
SELECT DISTINCT ON (tag)
       tag, source, value_double, value_bool, quality, ts
FROM measurements
ORDER BY tag, ts DESC;
