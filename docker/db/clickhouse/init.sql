-- Local Streaming: analytics schema (ClickHouse)

CREATE DATABASE IF NOT EXISTS streaming;

CREATE TABLE IF NOT EXISTS streaming.events (
  ts DateTime64(3, 'UTC'),
  stream_id String,
  event_type String,
  engine String,
  payload String
) ENGINE = MergeTree
ORDER BY (stream_id, ts);
