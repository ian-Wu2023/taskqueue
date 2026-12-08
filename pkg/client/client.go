// Package client is a Go SDK for the taskqueue REST API.
//
//	c := client.New("http://localhost:8080", client.WithToken(os.Getenv("TQ_API_TOKEN")))
//	j, err := c.Enqueue(ctx, apiv1.EnqueueRequest{Type: "email:send", Payload: payload})
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/ian-Wu2023/taskqueue/pkg/apiv1"
)

// Client talks to the taskqueue API. It is safe for concurrent use.
type Client struct {
	base  string
	token string
	http  *http.Client
}

// Option configures a Client.
type Option func(*Client)

// WithToken sends "Authorization: Bearer <token>" on every request.
func WithToken(token string) Option { return func(c *Client) { c.token = token } }

// WithHTTPClient replaces the default *http.Client (10s timeout).
func WithHTTPClient(h *http.Client) Option { return func(c *Client) { c.http = h } }

// New creates a Client for the API at baseURL (e.g. "http://localhost:8080").
func New(baseURL string, opts ...Option) *Client {
	c := &Client{
		base: strings.TrimRight(baseURL, "/"),
		http: &http.Client{Timeout: 10 * time.Second},
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

// APIError is returned for any non-2xx response.
type APIError struct {
	StatusCode int
	Message    string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("taskqueue api: %d %s: %s", e.StatusCode, http.StatusText(e.StatusCode), e.Message)
}

// IsNotFound reports whether err is a 404 from the API.
func IsNotFound(err error) bool { return statusIs(err, http.StatusNotFound) }

// IsConflict reports whether err is a 409 (duplicate job ID) from the API.
func IsConflict(err error) bool { return statusIs(err, http.StatusConflict) }

func statusIs(err error, code int) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.StatusCode == code
}

// Health calls GET /health. A 503 is returned as the body with an *APIError.
func (c *Client) Health(ctx context.Context) (apiv1.Health, error) {
	var h apiv1.Health
	err := c.do(ctx, http.MethodGet, "/health", nil, &h)
	return h, err
}

// Stats calls GET /stats.
func (c *Client) Stats(ctx context.Context) (apiv1.Stats, error) {
	var s apiv1.Stats
	err := c.do(ctx, http.MethodGet, "/stats", nil, &s)
	return s, err
}

// Workers calls GET /workers.
func (c *Client) Workers(ctx context.Context) ([]apiv1.Worker, error) {
	var w apiv1.Workers
	err := c.do(ctx, http.MethodGet, "/workers", nil, &w)
	return w.Workers, err
}

// ListDLQ calls GET /dlq. An empty queue lists every queue's DLQ.
// A zero limit uses the server default.
func (c *Client) ListDLQ(ctx context.Context, queue string, offset, limit int) (apiv1.DLQ, error) {
	q := url.Values{}
	if queue != "" {
		q.Set("queue", queue)
	}
	if offset > 0 {
		q.Set("offset", strconv.Itoa(offset))
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	path := "/dlq"
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	var d apiv1.DLQ
	err := c.do(ctx, http.MethodGet, path, nil, &d)
	return d, err
}

// RetryDLQ calls POST /dlq/{id}/retry.
func (c *Client) RetryDLQ(ctx context.Context, id string) (apiv1.RetryResult, error) {
	var r apiv1.RetryResult
	err := c.do(ctx, http.MethodPost, "/dlq/"+url.PathEscape(id)+"/retry", nil, &r)
	return r, err
}

// Enqueue calls POST /jobs.
func (c *Client) Enqueue(ctx context.Context, req apiv1.EnqueueRequest) (*apiv1.Job, error) {
	var j apiv1.Job
	if err := c.do(ctx, http.MethodPost, "/jobs", req, &j); err != nil {
		return nil, err
	}
	return &j, nil
}

// GetJob calls GET /jobs/{id}.
func (c *Client) GetJob(ctx context.Context, id string) (*apiv1.Job, error) {
	var j apiv1.Job
	if err := c.do(ctx, http.MethodGet, "/jobs/"+url.PathEscape(id), nil, &j); err != nil {
		return nil, err
	}
	return &j, nil
}

func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	var rd io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("taskqueue api: encode request: %w", err)
		}
		rd = bytes.NewReader(buf)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return fmt.Errorf("taskqueue api: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("taskqueue api: %s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return fmt.Errorf("taskqueue api: read response: %w", err)
	}

	if resp.StatusCode/100 != 2 {
		apiErr := &APIError{StatusCode: resp.StatusCode, Message: strings.TrimSpace(string(data))}
		var e apiv1.Error
		if json.Unmarshal(data, &e) == nil && e.Error != "" {
			apiErr.Message = e.Error
		}
		// Still decode the body when it has a useful shape (e.g. /health 503).
		if out != nil {
			_ = json.Unmarshal(data, out)
		}
		return apiErr
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			return fmt.Errorf("taskqueue api: decode response: %w", err)
		}
	}
	return nil
}
