package kafkarest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Minimal Kafka client implementation using Confluent Kafka REST Proxy.
//
// Why REST Proxy:
// - Works with stdlib only (no extra Go deps in this repo)
// - Still uses Kafka as the broker (topics, partitions, consumer groups)
// - Easy to run both locally (Docker) and in Kubernetes

type Client struct {
	BaseURL    string
	HTTPClient *http.Client
}

func New(baseURL string) *Client {
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		HTTPClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// ProduceJSON publishes a JSON value (already marshaled) to a Kafka topic.
// Key can be empty.
func (c *Client) ProduceJSON(ctx context.Context, topic string, key string, jsonValue []byte) error {
	if strings.TrimSpace(c.BaseURL) == "" {
		return errors.New("kafka rest: missing BaseURL")
	}
	if strings.TrimSpace(topic) == "" {
		return errors.New("kafka rest: missing topic")
	}
	// REST Proxy expects the value to be a JSON object/array/etc, not a quoted string.
	var raw json.RawMessage = jsonValue

	type rec struct {
		Key   *string         `json:"key,omitempty"`
		Value json.RawMessage `json:"value"`
	}
	reqBody := struct {
		Records []rec `json:"records"`
	}{Records: []rec{{Value: raw}}}

	if strings.TrimSpace(key) != "" {
		k := key
		reqBody.Records[0].Key = &k
	}

	b, _ := json.Marshal(reqBody)
	u := c.BaseURL + "/topics/" + url.PathEscape(topic)

	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/vnd.kafka.json.v2+json")

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("kafka rest produce failed: status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

type ConsumerConfig struct {
	Group      string
	Instance   string
	AutoOffset string // earliest|latest
	Format     string // json
	Topics     []string
}

type Consumer struct {
	client   *Client
	group    string
	instance string
	baseURI  string
}

type Record struct {
	Topic     string          `json:"topic"`
	Key       interface{}     `json:"key"`
	Value     json.RawMessage `json:"value"`
	Partition int             `json:"partition"`
	Offset    int64           `json:"offset"`
}

// CreateConsumer creates and subscribes a REST Proxy consumer.
// The caller should Close() it when done.
func (c *Client) CreateConsumer(ctx context.Context, cfg ConsumerConfig) (*Consumer, error) {
	if strings.TrimSpace(cfg.Group) == "" {
		return nil, errors.New("kafka rest: missing group")
	}
	if strings.TrimSpace(cfg.Instance) == "" {
		return nil, errors.New("kafka rest: missing instance")
	}
	if cfg.AutoOffset == "" {
		cfg.AutoOffset = "latest"
	}
	if cfg.Format == "" {
		cfg.Format = "json"
	}

	// 1) create instance
	createURL := fmt.Sprintf("%s/consumers/%s", c.BaseURL, url.PathEscape(cfg.Group))
	body := map[string]string{
		"name":              cfg.Instance,
		"format":            cfg.Format,
		"auto.offset.reset": cfg.AutoOffset,
	}
	b, _ := json.Marshal(body)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, createURL, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/vnd.kafka.v2+json")
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		bb, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("kafka rest create consumer failed: status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(bb)))
	}
	var out struct {
		InstanceID string `json:"instance_id"`
		BaseURI    string `json:"base_uri"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	cons := &Consumer{client: c, group: cfg.Group, instance: cfg.Instance, baseURI: strings.TrimRight(out.BaseURI, "/")}

	// 2) subscribe
	if len(cfg.Topics) > 0 {
		subURL := cons.baseURI + "/subscription"
		sb, _ := json.Marshal(map[string][]string{"topics": cfg.Topics})
		sreq, _ := http.NewRequestWithContext(ctx, http.MethodPost, subURL, bytes.NewReader(sb))
		sreq.Header.Set("Content-Type", "application/vnd.kafka.v2+json")
		sresp, err := c.HTTPClient.Do(sreq)
		if err != nil {
			_ = cons.Close(context.Background())
			return nil, err
		}
		sresp.Body.Close()
		if sresp.StatusCode < 200 || sresp.StatusCode >= 300 {
			_ = cons.Close(context.Background())
			return nil, fmt.Errorf("kafka rest subscribe failed: status=%d", sresp.StatusCode)
		}
	}

	return cons, nil
}

// Poll returns up to max records. If max==0, server default is used.
func (c *Consumer) Poll(ctx context.Context, max int) ([]Record, error) {
	u := c.baseURI + "/records"
	if max > 0 {
		u += "?max_bytes=" + fmt.Sprint(max) // not perfect; REST proxy uses max_bytes, not max records.
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	req.Header.Set("Accept", "application/vnd.kafka.json.v2+json")
	resp, err := c.client.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		bb, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("kafka rest poll failed: status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(bb)))
	}
	var recs []Record
	if err := json.NewDecoder(resp.Body).Decode(&recs); err != nil {
		return nil, err
	}
	return recs, nil
}

func (c *Consumer) Close(ctx context.Context) error {
	if c.baseURI == "" {
		return nil
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodDelete, c.baseURI, nil)
	resp, err := c.client.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	c.baseURI = ""
	return nil
}
