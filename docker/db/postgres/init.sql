-- Local Streaming: control-plane schema
-- Stores stream sessions, worker jobs, and recording artifacts.

CREATE TABLE IF NOT EXISTS stream_sessions (
  stream_id      TEXT PRIMARY KEY,
  app            TEXT NOT NULL DEFAULT 'live',
  input_url      TEXT,
  status         TEXT NOT NULL,
  active_engine  TEXT NOT NULL,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  started_at     TIMESTAMPTZ,
  ended_at       TIMESTAMPTZ,
  meta           JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_stream_sessions_created_at ON stream_sessions (created_at);

CREATE TABLE IF NOT EXISTS worker_jobs (
  job_id      TEXT NOT NULL,
  engine      TEXT NOT NULL,
  stream_id   TEXT NOT NULL,
  status      TEXT NOT NULL,
  message     TEXT,
  started_at  TIMESTAMPTZ,
  stopped_at  TIMESTAMPTZ,
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (job_id, engine),
  CONSTRAINT fk_worker_jobs_stream FOREIGN KEY (stream_id) REFERENCES stream_sessions(stream_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_worker_jobs_stream_id ON worker_jobs (stream_id);

-- Recordings / artifacts (S3 URIs or local paths)
CREATE TABLE IF NOT EXISTS recording_artifacts (
  id            BIGSERIAL PRIMARY KEY,
  stream_id     TEXT NOT NULL REFERENCES stream_sessions(stream_id) ON DELETE CASCADE,
  artifact_type TEXT NOT NULL,
  uri           TEXT NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  meta          JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_recording_artifacts_stream_id ON recording_artifacts (stream_id);
