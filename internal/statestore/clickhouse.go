package statestore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type chClient struct {
	baseURL string
	db      string
	table   string

	http *http.Client
}

func newCHClient(baseURL, db, table string) *chClient {
	return &chClient{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		db:      strings.TrimSpace(db),
		table:   strings.TrimSpace(table),
		http:    &http.Client{Timeout: 5 * time.Second},
	}
}

// insertEvent appends a single event row into ClickHouse.
// It uses HTTP + FORMAT JSONEachRow to avoid extra dependencies.
func (c *chClient) insertEvent(ctx context.Context, ts time.Time, streamID, eventType, engine, payload string) error {
	if c == nil || c.baseURL == "" {
		return nil
	}
	if streamID == "" {
		return fmt.Errorf("missing stream_id")
	}
	if c.db == "" || c.table == "" {
		return fmt.Errorf("clickhouse db/table not set")
	}

	row := map[string]any{
		"ts":         ts.UTC().Format("2006-01-02 15:04:05.000"),
		"stream_id":  streamID,
		"event_type": eventType,
		"engine":     engine,
		"payload":    payload,
	}
	b, _ := json.Marshal(row)
	b = append(b, '\n')

	query := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", c.db, c.table)
	u := c.baseURL + "/?query=" + url.QueryEscape(query)

	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("clickhouse insert failed: status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}
