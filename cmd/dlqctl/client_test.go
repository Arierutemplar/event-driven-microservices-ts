package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
)

func TestAdminClientUsesHTTPAndBearer(t *testing.T) {
	t.Setenv("DLQ_TOKEN", "test-token")
	t.Setenv("DLQ_TOKEN_FILE", "")
	t.Setenv("DLQ_API_KEY", "")
	t.Setenv("DLQ_API_KEY_FILE", "")
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Errorf("missing bearer token")
		}
		switch {
		case r.URL.Path == "/api/dlq" && r.URL.Query().Get("seq") == "9":
			_ = json.NewEncoder(w).Encode(domain.DeadLetter{Seq: 9})
		case r.URL.Path == "/api/dlq":
			_ = json.NewEncoder(w).Encode(map[string]any{"stats": domain.DLQStats{Messages: 1}, "messages": []domain.DeadLetter{{Seq: 9}}})
		case r.URL.Path == "/api/dlq/redrive":
			var body struct {
				Seqs   []uint64 `json:"seqs"`
				DryRun bool     `json:"dry_run"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Seqs) != 1 || body.Seqs[0] != 9 || !body.DryRun {
				t.Errorf("unexpected request: %+v %v", body, err)
			}
			w.WriteHeader(http.StatusMultiStatus)
			_ = json.NewEncoder(w).Encode(domain.RedriveResult{Matched: 1, Failed: 1})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	c, err := newAdminClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	stats, messages, err := c.list(context.Background(), "", 0, 10)
	if err != nil || stats.Messages != 1 || len(messages) != 1 {
		t.Fatalf("list: %+v %+v %v", stats, messages, err)
	}
	message, err := c.get(context.Background(), 9)
	if err != nil || message.Seq != 9 {
		t.Fatalf("get: %+v %v", message, err)
	}
	result, err := c.redrive(context.Background(), domain.DLQFilter{Seqs: []uint64{9}}, 10, true)
	if err != nil || result.Failed != 1 || calls != 3 {
		t.Fatalf("redrive: %+v calls=%d err=%v", result, calls, err)
	}
}

func TestAdminClientRejectsInsecureAndRedirects(t *testing.T) {
	t.Setenv("DLQ_TOKEN", "test-token")
	t.Setenv("DLQ_TOKEN_FILE", "")
	t.Setenv("DLQ_API_KEY", "")
	t.Setenv("DLQ_API_KEY_FILE", "")
	if _, err := newAdminClient("http://remote.example"); err == nil {
		t.Fatal("non-loopback plaintext must be rejected")
	}

	targetCalled := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetCalled = true
	}))
	defer target.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer server.Close()
	c, err := newAdminClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = c.list(context.Background(), "", 0, 1)
	if err == nil || !strings.Contains(err.Error(), "redirecciones") || targetCalled || strings.Contains(err.Error(), "test-token") {
		t.Fatalf("redirect err=%v targetCalled=%v", err, targetCalled)
	}
}

func TestAdminClientPreservesPartialRedriveResult(t *testing.T) {
	t.Setenv("DLQ_TOKEN", "test-token")
	t.Setenv("DLQ_TOKEN_FILE", "")
	t.Setenv("DLQ_API_KEY", "")
	t.Setenv("DLQ_API_KEY_FILE", "")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error":  "broker error",
			"result": domain.RedriveResult{Matched: 3, Republished: 2, Failed: 1},
		})
	}))
	defer server.Close()
	c, err := newAdminClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}

	result, err := c.redrive(context.Background(), domain.DLQFilter{Reason: "reason"}, 10, false)
	if err == nil || result.Matched != 3 || result.Republished != 2 || result.Failed != 1 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if strings.Contains(err.Error(), "broker error") || strings.Contains(err.Error(), "test-token") {
		t.Fatalf("unexpected error detail: %v", err)
	}
}

func TestAdminClientReadsTokenFileAndRejectsConflictingCredentials(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("file-token\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DLQ_TOKEN", "")
	t.Setenv("DLQ_TOKEN_FILE", path)
	t.Setenv("DLQ_API_KEY", "")
	t.Setenv("DLQ_API_KEY_FILE", "")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer file-token" {
			t.Error("token file was not used")
		}
		_, _ = w.Write([]byte(`{"stats":{},"messages":[]}`))
	}))
	defer server.Close()
	c, err := newAdminClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.list(context.Background(), "", 0, 1); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DLQ_API_KEY", "another-secret")
	if _, err := newAdminClient(server.URL); err == nil {
		t.Fatal("conflicting credentials must be rejected")
	}
}
