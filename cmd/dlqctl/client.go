package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/secrets"
)

type adminClient struct {
	base   *url.URL
	http   *http.Client
	token  string
	apiKey string
}

type partialRedriveError struct {
	status int
}

func (e *partialRedriveError) Error() string {
	return fmt.Sprintf("API administrativa respondió HTTP %d (%s)", e.status, http.StatusText(e.status))
}

func newAdminClient(rawURL string) (*adminClient, error) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Path != "" && u.Path != "/") || (u.Scheme != "https" && u.Scheme != "http") {
		return nil, fmt.Errorf("DLQ_API_URL debe ser una URL HTTP(S) sin ruta ni credenciales")
	}
	if u.Scheme == "http" {
		host := u.Hostname()
		ip := net.ParseIP(host)
		if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return nil, fmt.Errorf("HTTP sin TLS solo está permitido para localhost")
		}
	}
	token, err := (secrets.Environment{}).Get("DLQ_TOKEN")
	if err != nil {
		return nil, err
	}
	key, err := (secrets.Environment{}).Get("DLQ_API_KEY")
	if err != nil {
		return nil, err
	}
	if token != "" && key != "" {
		return nil, fmt.Errorf("configura DLQ_TOKEN o DLQ_API_KEY, no ambos")
	}
	return &adminClient{
		base: u,
		http: &http.Client{
			Timeout: 135 * time.Second,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return fmt.Errorf("redirecciones administrativas no permitidas")
			},
		},
		token: token, apiKey: key,
	}, nil
}

func (c *adminClient) request(ctx context.Context, method, path string, query url.Values, body any, out any) error {
	u := *c.base
	u.Path = path
	u.RawQuery = query.Encode()
	var data io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("serializar solicitud: %w", err)
		}
		data = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), data)
	if err != nil {
		return fmt.Errorf("crear solicitud: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("solicitud administrativa: %w", err)
	}
	defer resp.Body.Close()
	success := resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusMultiStatus
	if !success && !(resp.StatusCode == http.StatusInternalServerError && path == "/api/dlq/redrive") {
		return fmt.Errorf("API administrativa respondió HTTP %d (%s)", resp.StatusCode, http.StatusText(resp.StatusCode))
	}
	const maxResponse = 16 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return fmt.Errorf("leer respuesta administrativa: %w", err)
	}
	if len(raw) > maxResponse {
		return fmt.Errorf("respuesta administrativa supera %d bytes", maxResponse)
	}
	if !success {
		var partial struct {
			Result json.RawMessage `json:"result"`
		}
		if err := json.Unmarshal(raw, &partial); err == nil && len(partial.Result) > 0 {
			if err := json.Unmarshal(partial.Result, out); err != nil {
				return fmt.Errorf("API administrativa respondió HTTP %d; resultado parcial inválido: %w", resp.StatusCode, err)
			}
			return &partialRedriveError{status: resp.StatusCode}
		}
		return fmt.Errorf("API administrativa respondió HTTP %d (%s)", resp.StatusCode, http.StatusText(resp.StatusCode))
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("interpretar respuesta administrativa: %w", err)
	}
	return nil
}

func (c *adminClient) list(ctx context.Context, reason string, after uint64, limit int) (domain.DLQStats, []domain.DeadLetter, error) {
	query := url.Values{"limit": {strconv.Itoa(limit)}, "after": {strconv.FormatUint(after, 10)}}
	if reason != "" {
		query.Set("reason", reason)
	}
	var response struct {
		Stats    domain.DLQStats     `json:"stats"`
		Messages []domain.DeadLetter `json:"messages"`
	}
	err := c.request(ctx, http.MethodGet, "/api/dlq", query, nil, &response)
	return response.Stats, response.Messages, err
}

func (c *adminClient) get(ctx context.Context, seq uint64) (*domain.DeadLetter, error) {
	var message domain.DeadLetter
	err := c.request(ctx, http.MethodGet, "/api/dlq", url.Values{"seq": {strconv.FormatUint(seq, 10)}}, nil, &message)
	return &message, err
}

func (c *adminClient) redrive(ctx context.Context, f domain.DLQFilter, limit int, dry bool) (domain.RedriveResult, error) {
	body := struct {
		Seqs   []uint64 `json:"seqs,omitempty"`
		Reason string   `json:"reason,omitempty"`
		All    bool     `json:"all,omitempty"`
		Limit  int      `json:"limit"`
		DryRun bool     `json:"dry_run"`
	}{Seqs: f.Seqs, Reason: f.Reason, All: len(f.Seqs) == 0 && strings.TrimSpace(f.Reason) == "", Limit: limit, DryRun: dry}
	var result domain.RedriveResult
	err := c.request(ctx, http.MethodPost, "/api/dlq/redrive", nil, body, &result)
	return result, err
}
