package github_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	githubclient "github.com/githubpulse/kafka/internal/github"
)

func TestFetchEvents(t *testing.T) {
	events := []map[string]any{
		{"id": "3", "type": "WatchEvent", "actor": map[string]any{"login": "alice"}, "created_at": "2024-01-01T00:00:00Z"},
		{"id": "2", "type": "ForkEvent", "actor": map[string]any{"login": "bob"}, "created_at": "2024-01-01T00:00:00Z"},
		{"id": "1", "type": "PushEvent", "actor": map[string]any{"login": "carol"}, "created_at": "2024-01-01T00:00:00Z"},
	}
	body, _ := json.Marshal(events)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(body)
	}))
	defer srv.Close()

	client := githubclient.NewClient("", srv.URL)
	fetched, err := client.FetchEvents("kubernetes/kubernetes")
	if err != nil {
		t.Fatal(err)
	}
	if len(fetched) != 3 {
		t.Fatalf("expected 3 events, got %d", len(fetched))
	}
	if fetched[0].ID != "3" {
		t.Errorf("expected first event ID 3, got %s", fetched[0].ID)
	}
}

func TestFilterNewEvents(t *testing.T) {
	events := []githubclient.GitHubEvent{
		{ID: "5", Type: "WatchEvent"},
		{ID: "4", Type: "ForkEvent"},
		{ID: "3", Type: "PushEvent"},
	}

	// lastSeenID "4" means only ID "5" is new
	newEvents := githubclient.FilterNewEvents(events, "4")
	if len(newEvents) != 1 {
		t.Fatalf("expected 1 new event, got %d", len(newEvents))
	}
	if newEvents[0].ID != "5" {
		t.Errorf("expected ID 5, got %s", newEvents[0].ID)
	}

	// empty lastSeenID means all events are new
	allNew := githubclient.FilterNewEvents(events, "")
	if len(allNew) != 3 {
		t.Fatalf("expected 3 events, got %d", len(allNew))
	}
}
