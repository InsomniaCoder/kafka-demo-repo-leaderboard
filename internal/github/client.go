package github

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

type GitHubEvent struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	Actor     Actor           `json:"actor"`
	Repo      Repo            `json:"repo"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

type Actor struct {
	Login string `json:"login"`
}

type Repo struct {
	Name string `json:"name"`
}

type Client struct {
	token   string
	baseURL string
	http    *http.Client
}

func NewClient(token, baseURL string) *Client {
	if baseURL == "" {
		baseURL = "https://api.github.com"
	}
	return &Client{
		token:   token,
		baseURL: baseURL,
		http:    &http.Client{Timeout: 10 * time.Second},
	}
}

func (c *Client) FetchEvents(repo string) ([]GitHubEvent, error) {
	url := fmt.Sprintf("%s/repos/%s/events?per_page=100", c.baseURL, repo)
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("github API returned %d for %s", resp.StatusCode, repo)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var events []GitHubEvent
	if err := json.Unmarshal(body, &events); err != nil {
		return nil, err
	}
	return events, nil
}

// FilterNewEvents returns events with ID greater than lastSeenID.
// GitHub returns events newest-first; IDs are numeric strings that sort lexicographically.
// We keep all events whose ID > lastSeenID, stopping at the first seen event.
func FilterNewEvents(events []GitHubEvent, lastSeenID string) []GitHubEvent {
	if lastSeenID == "" {
		return events
	}
	var newEvents []GitHubEvent
	for _, e := range events {
		if e.ID <= lastSeenID {
			break
		}
		newEvents = append(newEvents, e)
	}
	return newEvents
}
