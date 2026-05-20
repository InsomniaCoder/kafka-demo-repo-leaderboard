package store

import "time"

type Event struct {
	Repo      string
	GroupName string
	EventType string
	Actor     string
	Payload   string
	CreatedAt time.Time
}

type LeaderboardRow struct {
	Repo  string
	Count int64
}

type SummaryRow struct {
	Repo     string
	Stars    int64
	Forks    int64
	PRs      int64
	Comments int64
	Activity int64
}

// rankByToEventType maps rank_by query params to GitHub event type strings.
var rankByToEventType = map[string]string{
	"stars":    "WatchEvent",
	"forks":    "ForkEvent",
	"prs":      "PullRequestEvent",
	"releases": "ReleaseEvent",
	"comments": "IssueCommentEvent",
}

func (d *DB) InsertEvent(e Event) error {
	_, err := d.sql.Exec(
		`INSERT INTO events (repo, group_name, event_type, actor, payload, created_at)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		e.Repo, e.GroupName, e.EventType, e.Actor, e.Payload, e.CreatedAt,
	)
	return err
}

func (d *DB) QueryLeaderboard(group, rankBy string) ([]LeaderboardRow, error) {
	var query string
	var args []any

	if rankBy == "activity" {
		if group == "all" {
			query = `SELECT repo, COUNT(*) as cnt FROM events GROUP BY repo ORDER BY cnt DESC`
		} else {
			query = `SELECT repo, COUNT(*) as cnt FROM events WHERE group_name = ? GROUP BY repo ORDER BY cnt DESC`
			args = []any{group}
		}
	} else {
		eventType, ok := rankByToEventType[rankBy]
		if !ok {
			eventType = rankByToEventType["stars"]
		}
		if group == "all" {
			query = `SELECT repo, COUNT(*) as cnt FROM events WHERE event_type = ? GROUP BY repo ORDER BY cnt DESC`
			args = []any{eventType}
		} else {
			query = `SELECT repo, COUNT(*) as cnt FROM events WHERE group_name = ? AND event_type = ? GROUP BY repo ORDER BY cnt DESC`
			args = []any{group, eventType}
		}
	}

	rows, err := d.sql.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []LeaderboardRow
	for rows.Next() {
		var r LeaderboardRow
		if err := rows.Scan(&r.Repo, &r.Count); err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, rows.Err()
}

func (d *DB) QueryAllMetrics(group string) ([]SummaryRow, error) {
	rows, err := d.sql.Query(`
		SELECT
		  repo,
		  COUNT(CASE WHEN event_type = 'WatchEvent' THEN 1 END)        AS stars,
		  COUNT(CASE WHEN event_type = 'ForkEvent' THEN 1 END)         AS forks,
		  COUNT(CASE WHEN event_type = 'PullRequestEvent' THEN 1 END)  AS prs,
		  COUNT(CASE WHEN event_type = 'IssueCommentEvent' THEN 1 END) AS comments,
		  COUNT(*)                                                      AS activity
		FROM events
		WHERE (group_name = ? OR ? = 'all')
		GROUP BY repo
		ORDER BY activity DESC`,
		group, group)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []SummaryRow
	for rows.Next() {
		var r SummaryRow
		if err := rows.Scan(&r.Repo, &r.Stars, &r.Forks, &r.PRs, &r.Comments, &r.Activity); err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, rows.Err()
}

func (d *DB) CountEvents(group string) (int64, error) {
	var n int64
	var err error
	if group == "all" {
		err = d.sql.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&n)
	} else {
		err = d.sql.QueryRow(`SELECT COUNT(*) FROM events WHERE group_name = ?`, group).Scan(&n)
	}
	return n, err
}
