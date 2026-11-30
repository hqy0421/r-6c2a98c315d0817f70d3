package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"metricferry/aggregate"
	"metricferry/history"
	"metricferry/identity"
	"metricferry/sampler"
	"metricferry/service"
)

type HTTPError struct {
	Status    int
	ErrorText string
	Detail    string
	Body      string
}

func (e *HTTPError) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("metricferry http %d: %s", e.Status, e.Detail)
	}
	return fmt.Sprintf("metricferry http %d: %s", e.Status, e.ErrorText)
}

type Client struct {
	base        *url.URL
	http        *http.Client
	maxResponse int64
	userAgent   string
}

func NewClient(rawURL string, transport *http.Client) (*Client, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, errors.New("metricferry url must use http or https")
	}
	if parsed.Host == "" {
		return nil, errors.New("metricferry url requires host")
	}
	if transport == nil {
		transport = &http.Client{Timeout: 15 * time.Second}
	}
	return &Client{base: parsed, http: transport, maxResponse: 16 << 20, userAgent: "metricferry-go-client/1"}, nil
}

func (c *Client) endpoint(parts ...string) *url.URL {
	copy := *c.base
	items := append([]string{copy.Path}, parts...)
	copy.Path = path.Join(items...)
	return &copy
}

func (c *Client) do(ctx context.Context, method string, target *url.URL, input, output any) (int, error) {
	var body io.Reader
	if input != nil {
		payload, err := json.Marshal(input)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, target.String(), body)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	response, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(response.Body, c.maxResponse))
	if err != nil {
		return response.StatusCode, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		var apiErr struct {
			Error  string `json:"error"`
			Detail string `json:"detail"`
		}
		_ = json.Unmarshal(payload, &apiErr)
		return response.StatusCode, &HTTPError{Status: response.StatusCode, ErrorText: apiErr.Error, Detail: apiErr.Detail, Body: string(payload)}
	}
	if output != nil && len(bytes.TrimSpace(payload)) > 0 {
		if err := json.Unmarshal(payload, output); err != nil {
			return response.StatusCode, err
		}
	}
	return response.StatusCode, nil
}

func (c *Client) Health(ctx context.Context) (map[string]any, error) {
	var result map[string]any
	_, err := c.do(ctx, http.MethodGet, c.endpoint("healthz"), nil, &result)
	return result, err
}
func (c *Client) RegisterClock(ctx context.Context, anchor sampler.ClockAnchor) (sampler.ClockAnchor, error) {
	var out sampler.ClockAnchor
	_, err := c.do(ctx, http.MethodPost, c.endpoint("v1", "clock-anchors"), anchor, &out)
	return out, err
}
func (c *Client) RegisterInstance(ctx context.Context, in identity.Instance) (identity.Instance, error) {
	var out identity.Instance
	_, err := c.do(ctx, http.MethodPost, c.endpoint("v1", "instances"), in, &out)
	return out, err
}
func (c *Client) Ingest(ctx context.Context, batch sampler.Batch) (service.IngestReport, error) {
	var out service.IngestReport
	_, err := c.do(ctx, http.MethodPost, c.endpoint("v1", "samples:ingest"), batch, &out)
	return out, err
}
func (c *Client) Checkpoint(ctx context.Context) (history.Manifest, error) {
	var out history.Manifest
	_, err := c.do(ctx, http.MethodPost, c.endpoint("v1", "checkpoints"), struct{}{}, &out)
	return out, err
}
func (c *Client) Diagnostics(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	_, err := c.do(ctx, http.MethodGet, c.endpoint("v1", "diagnostics"), nil, &out)
	return out, err
}
func (c *Client) Frames(ctx context.Context) ([]sampler.Frame, error) {
	var out []sampler.Frame
	_, err := c.do(ctx, http.MethodGet, c.endpoint("v1", "log"), nil, &out)
	return out, err
}

func (c *Client) Metric(ctx context.Context, query aggregate.Query) (aggregate.Result, error) {
	target := c.endpoint("v1", "metrics", string(query.Kind), url.PathEscape(query.UID))
	values := target.Query()
	values.Set("start", query.Start.Format(time.RFC3339Nano))
	values.Set("end", query.End.Format(time.RFC3339Nano))
	values.Set("min_coverage", strconv.FormatFloat(query.MinCoverage, 'f', -1, 64))
	target.RawQuery = values.Encode()
	var result aggregate.Result
	_, err := c.do(ctx, http.MethodGet, target, nil, &result)
	var httpErr *HTTPError
	if errors.As(err, &httpErr) && httpErr.Status == http.StatusUnprocessableEntity {
		if jsonErr := json.Unmarshal([]byte(httpErr.Body), &result); jsonErr == nil {
			return result, err
		}
	}
	return result, err
}

func IsCoverageError(err error) bool {
	var httpErr *HTTPError
	return errors.As(err, &httpErr) && httpErr.Status == http.StatusUnprocessableEntity
}
func IsNotFound(err error) bool {
	var httpErr *HTTPError
	return errors.As(err, &httpErr) && httpErr.Status == http.StatusNotFound
}
func (c *Client) SetUserAgent(value string) {
	if strings.TrimSpace(value) != "" {
		c.userAgent = value
	}
}
func (c *Client) SetMaxResponse(bytes int64) {
	if bytes > 0 {
		c.maxResponse = bytes
	}
}
