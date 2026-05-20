package store_test

import (
	"testing"
	"time"

	"github.com/githubpulse/kafka/internal/store"
)

func TestInsertAndQueryEvents(t *testing.T) {
	db, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	err = db.InsertEvent(store.Event{
		Repo:      "kubernetes/kubernetes",
		GroupName: "cnc",
		EventType: "WatchEvent",
		Actor:     "alice",
		Payload:   `{"id":"1"}`,
		CreatedAt: time.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}

	rows, err := db.QueryLeaderboard("cnc", "stars")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}
	if rows[0].Repo != "kubernetes/kubernetes" {
		t.Errorf("expected kubernetes/kubernetes, got %s", rows[0].Repo)
	}
	if rows[0].Count != 1 {
		t.Errorf("expected count 1, got %d", rows[0].Count)
	}
}

func TestProducerState(t *testing.T) {
	db, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// no state yet — should return empty string, no error
	id, err := db.GetLastEventID("kubernetes/kubernetes")
	if err != nil {
		t.Fatal(err)
	}
	if id != "" {
		t.Errorf("expected empty string, got %s", id)
	}

	err = db.SetLastEventID("kubernetes/kubernetes", "abc123")
	if err != nil {
		t.Fatal(err)
	}

	id, err = db.GetLastEventID("kubernetes/kubernetes")
	if err != nil {
		t.Fatal(err)
	}
	if id != "abc123" {
		t.Errorf("expected abc123, got %s", id)
	}
}

func TestQueryLeaderboardRankBy(t *testing.T) {
	db, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	now := time.Now()
	events := []store.Event{
		{Repo: "helm/helm", GroupName: "cnc", EventType: "WatchEvent", Actor: "a", Payload: "{}", CreatedAt: now},
		{Repo: "helm/helm", GroupName: "cnc", EventType: "WatchEvent", Actor: "b", Payload: "{}", CreatedAt: now},
		{Repo: "kubernetes/kubernetes", GroupName: "cnc", EventType: "ForkEvent", Actor: "c", Payload: "{}", CreatedAt: now},
	}
	for _, e := range events {
		if err := db.InsertEvent(e); err != nil {
			t.Fatal(err)
		}
	}

	// rank by stars: helm/helm has 2, kubernetes/kubernetes has 0
	rows, err := db.QueryLeaderboard("cnc", "stars")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) == 0 {
		t.Fatal("expected rows")
	}
	if rows[0].Repo != "helm/helm" {
		t.Errorf("expected helm/helm first, got %s", rows[0].Repo)
	}

	// rank by forks: kubernetes/kubernetes has 1, helm/helm has 0
	rows, err = db.QueryLeaderboard("cnc", "forks")
	if err != nil {
		t.Fatal(err)
	}
	if rows[0].Repo != "kubernetes/kubernetes" {
		t.Errorf("expected kubernetes/kubernetes first, got %s", rows[0].Repo)
	}
}
