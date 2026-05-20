# GitHub Pulse Dashboard — Design Spec

## Goal

Replace the existing minimal leaderboard template in `cmd/api/main.go` with a richer dashboard that shows a summary table of all metrics side-by-side and a horizontal bar chart for the selected metric. No new dependencies beyond Chart.js loaded from CDN. No separate build step.

## Architecture

Server-rendered Go HTML template, same pattern as today. Two data sources per page load:

1. `QueryAllMetrics(group)` — new store method, returns one row per repo with all five event-type counts plus total activity in a single SQL query.
2. `QueryLeaderboard(group, rankBy)` — existing method, drives the bar chart for the selected metric.

Both are called in the `/` handler and passed to the template as a single `templateData` struct. Chart.js receives the leaderboard data as a JSON blob injected into a `<script>` tag.

## Data Layer

**New struct in `internal/store/events.go`:**

```go
type SummaryRow struct {
    Repo     string
    Stars    int64
    Forks    int64
    PRs      int64
    Comments int64
    Activity int64
}
```

**New method:**

```go
func (d *DB) QueryAllMetrics(group string) ([]SummaryRow, error)
```

SQL (single pass, conditional aggregation):

```sql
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
ORDER BY activity DESC
```

## UI Layout

```
┌─────────────────────────────────────────────────┐
│  GitHub Pulse                       [↻ Refresh] │
├─────────────────────────────────────────────────┤
│  Group: [All ▼]                                 │
├─────────────────────────────────────────────────┤
│  SUMMARY TABLE                                  │
│  Repo                │ ★ Stars │ ⑂ Forks │ PRs │ 💬 Comments │ ∑ Activity │
│  kubernetes/kubernetes│   142   │   38    │  21 │      67     │    268     │
│  ...                  │   ...   │   ...   │ ... │     ...     │    ...     │
├─────────────────────────────────────────────────┤
│  Chart metric: [Total Activity ▼]               │
│                                                 │
│  BAR CHART (horizontal, Chart.js)               │
│  kubernetes/kubernetes ████████████████  268    │
│  helm/helm             ████████          142    │
│  ...                                            │
└─────────────────────────────────────────────────┘
```

## Colour palette

Consistent with existing dark theme:

| Token | Value | Usage |
|---|---|---|
| Background | `#0d1117` | Page |
| Surface | `#161b22` | Table rows on hover, inputs |
| Border | `#30363d` | Table headers, input borders |
| Text primary | `#c9d1d9` | Body text |
| Text muted | `#8b949e` | Rank numbers, timestamps |
| Accent blue | `#58a6ff` | Headings, cnc group bars |
| Accent green | `#3fb950` | ai group bars |
| Accent mixed | `#a371f7` | Bars when group = all |

## Template data struct

```go
type templateData struct {
    Group          string
    RankBy         string
    Summary        []store.SummaryRow
    ChartRows      []store.LeaderboardRow
    RefreshSeconds int
    UpdatedAt      string
}
```

## Files changed

| File | Change |
|---|---|
| `internal/store/events.go` | Add `SummaryRow` struct and `QueryAllMetrics` method |
| `cmd/api/main.go` | Replace template, update `/` handler to call both queries, extend `templateData` |

No other files need changing. Metrics, config, consumer, producer are untouched.

## What is explicitly out of scope

- No JavaScript framework (React, Vue, etc.)
- No build tooling (webpack, vite, etc.)
- No websockets or server-sent events (manual refresh button only)
- No per-event activity feed or event detail view
- No pagination
