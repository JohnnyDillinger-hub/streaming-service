package statestore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"local-streaming/internal/common"
)

func upsertStreamSession(ctx context.Context, db *sql.DB, req common.StreamRequest) error {
	if db == nil {
		return nil
	}
	streamID := req.StreamID
	if streamID == "" {
		return fmt.Errorf("missing stream_id")
	}

	// Small metadata payload. Extend it later with AWS (MediaLive/MediaPackage/S3 URIs etc.).
	meta := map[string]any{
		"webrtc_stream_ffmpeg":    fmt.Sprintf("%s_%s", streamID, common.EngineFFmpeg),
		"webrtc_stream_gstreamer": fmt.Sprintf("%s_%s", streamID, common.EngineGStreamer),
	}
	metaB, _ := json.Marshal(meta)

	switch req.Type {
	case common.StreamRequestStart:
		eng := string(req.DesiredEngine)
		if eng == "" {
			eng = string(common.EngineGStreamer)
		}
		_, err := db.ExecContext(ctx, `
			INSERT INTO stream_sessions (stream_id, app, input_url, status, active_engine, created_at, updated_at, started_at, meta)
			VALUES ($1, $2, $3, 'running', $4, now(), now(), $5, $6)
			ON CONFLICT (stream_id) DO UPDATE SET
			  app=EXCLUDED.app,
			  input_url=EXCLUDED.input_url,
			  status=EXCLUDED.status,
			  active_engine=EXCLUDED.active_engine,
			  updated_at=now(),
			  started_at=COALESCE(stream_sessions.started_at, EXCLUDED.started_at),
			  meta=EXCLUDED.meta
		`, streamID, nonEmpty(req.App, "live"), req.InputURL, eng, req.Timestamp.UTC(), metaB)
		return err

	case common.StreamRequestStop:
		res, err := db.ExecContext(ctx, `
			UPDATE stream_sessions
			SET status='stopped', updated_at=now(), ended_at=$1
			WHERE stream_id=$2
		`, req.Timestamp.UTC(), streamID)
		if err != nil {
			return err
		}
		rows, _ := res.RowsAffected()
		if rows == 0 {
			// If we missed the start event, create a minimal row.
			_, err := db.ExecContext(ctx, `
				INSERT INTO stream_sessions (stream_id, app, input_url, status, active_engine, created_at, updated_at, started_at, ended_at, meta)
				VALUES ($1, $2, $3, 'stopped', $4, now(), now(), $5, $6, $7)
				ON CONFLICT (stream_id) DO UPDATE SET status='stopped', updated_at=now(), ended_at=EXCLUDED.ended_at
			`, streamID, nonEmpty(req.App, "live"), req.InputURL, string(req.DesiredEngine), req.Timestamp.UTC(), req.Timestamp.UTC(), metaB)
			return err
		}
		return nil

	case common.StreamRequestSwitch:
		eng := string(req.DesiredEngine)
		if eng == "" {
			return nil
		}
		res, err := db.ExecContext(ctx, `
			UPDATE stream_sessions
			SET active_engine=$1, updated_at=now()
			WHERE stream_id=$2
		`, eng, streamID)
		if err != nil {
			return err
		}
		rows, _ := res.RowsAffected()
		if rows == 0 {
			_, err := db.ExecContext(ctx, `
				INSERT INTO stream_sessions (stream_id, app, input_url, status, active_engine, created_at, updated_at, meta)
				VALUES ($1, $2, $3, 'unknown', $4, now(), now(), $5)
				ON CONFLICT (stream_id) DO UPDATE SET active_engine=EXCLUDED.active_engine, updated_at=now()
			`, streamID, nonEmpty(req.App, "live"), req.InputURL, eng, metaB)
			return err
		}
		return nil
	default:
		return nil
	}
}

func upsertWorkerJob(ctx context.Context, db *sql.DB, st common.WorkerStatus) error {
	if db == nil {
		return nil
	}
	if st.JobID == "" {
		return fmt.Errorf("missing job_id")
	}
	if st.Engine == "" {
		return fmt.Errorf("missing engine")
	}
	streamID := st.StreamID
	if streamID == "" {
		streamID = st.JobID
	}

	var startedAt *time.Time
	var stoppedAt *time.Time
	status := "unknown"
	switch st.Type {
	case common.WorkerStatusStarted:
		status = "running"
		t := st.Timestamp.UTC()
		startedAt = &t
	case common.WorkerStatusStopped:
		status = "stopped"
		t := st.Timestamp.UTC()
		stoppedAt = &t
	case common.WorkerStatusError:
		status = "failed"
	default:
		status = string(st.Type)
	}

	// Ensure session exists (best-effort). This avoids FK errors.
	_, _ = db.ExecContext(ctx, `
		INSERT INTO stream_sessions (stream_id, app, status, active_engine, created_at, updated_at, meta)
		VALUES ($1, 'live', 'unknown', 'unknown', now(), now(), '{}'::jsonb)
		ON CONFLICT (stream_id) DO NOTHING
	`, streamID)

	_, err := db.ExecContext(ctx, `
		INSERT INTO worker_jobs (job_id, engine, stream_id, status, message, started_at, stopped_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, now())
		ON CONFLICT (job_id, engine) DO UPDATE SET
		  status=EXCLUDED.status,
		  message=EXCLUDED.message,
		  started_at=COALESCE(worker_jobs.started_at, EXCLUDED.started_at),
		  stopped_at=COALESCE(EXCLUDED.stopped_at, worker_jobs.stopped_at),
		  updated_at=now()
	`, st.JobID, string(st.Engine), streamID, status, st.Message, startedAt, stoppedAt)
	return err
}

func listSessions(ctx context.Context, db *sql.DB, limit int) ([]sessionView, error) {
	if db == nil {
		return nil, fmt.Errorf("postgres not configured")
	}
	rows, err := db.QueryContext(ctx, `
		SELECT stream_id, app, input_url, status, active_engine, created_at, updated_at, started_at, ended_at, meta
		FROM stream_sessions
		ORDER BY created_at DESC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]sessionView, 0, limit)
	for rows.Next() {
		var (
			id, app, inputURL, status, active string
			createdAt, updatedAt              time.Time
			startedAt, endedAt                sql.NullTime
			metaRaw                           []byte
		)
		if err := rows.Scan(&id, &app, &inputURL, &status, &active, &createdAt, &updatedAt, &startedAt, &endedAt, &metaRaw); err != nil {
			return nil, err
		}
		m := map[string]any{}
		_ = json.Unmarshal(metaRaw, &m)
		var sa *time.Time
		if startedAt.Valid {
			t := startedAt.Time
			sa = &t
		}
		var ea *time.Time
		if endedAt.Valid {
			t := endedAt.Time
			ea = &t
		}
		out = append(out, sessionView{
			StreamID:     id,
			App:          app,
			InputURL:     inputURL,
			Status:       status,
			ActiveEngine: active,
			CreatedAt:    createdAt,
			UpdatedAt:    updatedAt,
			StartedAt:    sa,
			EndedAt:      ea,
			Meta:         m,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func getSession(ctx context.Context, db *sql.DB, streamID string) (sessionView, error) {
	if db == nil {
		return sessionView{}, fmt.Errorf("postgres not configured")
	}
	var (
		id, app, inputURL, status, active string
		createdAt, updatedAt              time.Time
		startedAt, endedAt                sql.NullTime
		metaRaw                           []byte
	)
	err := db.QueryRowContext(ctx, `
		SELECT stream_id, app, input_url, status, active_engine, created_at, updated_at, started_at, ended_at, meta
		FROM stream_sessions
		WHERE stream_id=$1
	`, streamID).Scan(&id, &app, &inputURL, &status, &active, &createdAt, &updatedAt, &startedAt, &endedAt, &metaRaw)
	if err != nil {
		return sessionView{}, err
	}
	m := map[string]any{}
	_ = json.Unmarshal(metaRaw, &m)
	var sa *time.Time
	if startedAt.Valid {
		t := startedAt.Time
		sa = &t
	}
	var ea *time.Time
	if endedAt.Valid {
		t := endedAt.Time
		ea = &t
	}
	return sessionView{
		StreamID:     id,
		App:          app,
		InputURL:     inputURL,
		Status:       status,
		ActiveEngine: active,
		CreatedAt:    createdAt,
		UpdatedAt:    updatedAt,
		StartedAt:    sa,
		EndedAt:      ea,
		Meta:         m,
	}, nil
}

func nonEmpty(v, def string) string {
	if strings.TrimSpace(v) == "" {
		return def
	}
	return v
}
