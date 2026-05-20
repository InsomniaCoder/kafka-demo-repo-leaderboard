package main

import (
	"encoding/json"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/githubpulse/kafka/internal/config"
	"github.com/githubpulse/kafka/internal/metrics"
	"github.com/githubpulse/kafka/internal/store"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var dashboardTmpl = template.Must(template.New("dash").Funcs(template.FuncMap{
	"add": func(a, b int) int { return a + b },
}).Parse(`<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <meta http-equiv="refresh" content="{{.RefreshSeconds}}">
  <title>GitHub Pulse</title>
  <style>
    body { font-family: monospace; max-width: 900px; margin: 40px auto; padding: 0 20px; background: #0d1117; color: #c9d1d9; }
    h1 { color: #58a6ff; }
    .controls { margin: 16px 0; }
    select { background: #161b22; color: #c9d1d9; border: 1px solid #30363d; padding: 4px 8px; border-radius: 4px; }
    table { width: 100%; border-collapse: collapse; margin-top: 16px; }
    th { text-align: left; color: #8b949e; border-bottom: 1px solid #30363d; padding: 8px 4px; }
    td { padding: 8px 4px; border-bottom: 1px solid #21262d; }
    tr:hover td { background: #161b22; }
    .rank { color: #8b949e; width: 40px; }
    .count { color: #58a6ff; text-align: right; }
    .updated { color: #8b949e; font-size: 0.85em; margin-top: 24px; }
  </style>
</head>
<body>
  <h1>GitHub Pulse</h1>
  <div class="controls">
    <form method="get">
      Group: <select name="group" onchange="this.form.submit()">
        <option value="all"{{if eq .Group "all"}} selected{{end}}>All</option>
        <option value="cnc"{{if eq .Group "cnc"}} selected{{end}}>CNCF / Kubernetes</option>
        <option value="ai"{{if eq .Group "ai"}} selected{{end}}>AI / LLM</option>
      </select>
      &nbsp;
      Rank by: <select name="rank_by" onchange="this.form.submit()">
        <option value="activity"{{if eq .RankBy "activity"}} selected{{end}}>Total Activity</option>
        <option value="stars"{{if eq .RankBy "stars"}} selected{{end}}>Stars (WatchEvent)</option>
        <option value="forks"{{if eq .RankBy "forks"}} selected{{end}}>Forks</option>
        <option value="prs"{{if eq .RankBy "prs"}} selected{{end}}>Pull Requests</option>
        <option value="releases"{{if eq .RankBy "releases"}} selected{{end}}>Releases</option>
        <option value="comments"{{if eq .RankBy "comments"}} selected{{end}}>Comments</option>
      </select>
    </form>
  </div>
  <table>
    <tr><th class="rank">#</th><th>Repository</th><th class="count">Count</th></tr>
    {{range $i, $r := .Rows}}
    <tr>
      <td class="rank">{{add $i 1}}</td>
      <td>{{$r.Repo}}</td>
      <td class="count">{{$r.Count}}</td>
    </tr>
    {{end}}
  </table>
  <p class="updated">Updated: {{.UpdatedAt}} &mdash; refreshes every {{.RefreshSeconds}}s</p>
</body>
</html>`))

type templateData struct {
	Group          string
	RankBy         string
	Rows           []store.LeaderboardRow
	RefreshSeconds int
	UpdatedAt      string
}

func main() {
	cfgPath := os.Getenv("CONFIG_PATH")
	if cfgPath == "" {
		cfgPath = "config.yaml"
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	metrics.RegisterAll()

	db, err := store.Open("github_pulse.db")
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()

	go func() {
		for range time.Tick(30 * time.Second) {
			for _, g := range []string{"cnc", "ai"} {
				n, _ := db.CountEvents(g)
				metrics.APIEventsInStore.WithLabelValues(g).Set(float64(n))
			}
		}
	}()

	mux := http.NewServeMux()

	mux.HandleFunc("/leaderboard", func(w http.ResponseWriter, r *http.Request) {
		group := r.URL.Query().Get("group")
		if group == "" {
			group = "all"
		}
		rankBy := r.URL.Query().Get("rank_by")
		if rankBy == "" {
			rankBy = "activity"
		}

		timer := prometheus.NewTimer(metrics.APIRequestDuration.WithLabelValues("/leaderboard"))
		defer timer.ObserveDuration()

		rows, err := db.QueryLeaderboard(group, rankBy)
		statusCode := http.StatusOK
		if err != nil {
			statusCode = http.StatusInternalServerError
			http.Error(w, err.Error(), statusCode)
			metrics.APIRequests.WithLabelValues("/leaderboard", strconv.Itoa(statusCode)).Inc()
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(rows)
		metrics.APIRequests.WithLabelValues("/leaderboard", strconv.Itoa(statusCode)).Inc()
	})

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		group := r.URL.Query().Get("group")
		if group == "" {
			group = "all"
		}
		rankBy := r.URL.Query().Get("rank_by")
		if rankBy == "" {
			rankBy = "activity"
		}

		timer := prometheus.NewTimer(metrics.APIRequestDuration.WithLabelValues("/"))
		defer timer.ObserveDuration()

		rows, err := db.QueryLeaderboard(group, rankBy)
		statusCode := http.StatusOK
		if err != nil {
			statusCode = http.StatusInternalServerError
			http.Error(w, err.Error(), statusCode)
			metrics.APIRequests.WithLabelValues("/", strconv.Itoa(statusCode)).Inc()
			return
		}

		data := templateData{
			Group:          group,
			RankBy:         rankBy,
			Rows:           rows,
			RefreshSeconds: cfg.API.RefreshIntervalSeconds,
			UpdatedAt:      time.Now().Format(time.RFC3339),
		}
		w.Header().Set("Content-Type", "text/html")
		if err := dashboardTmpl.Execute(w, data); err != nil {
			log.Printf("template execute: %v", err)
		}
		metrics.APIRequests.WithLabelValues("/", strconv.Itoa(statusCode)).Inc()
	})

	addr := fmt.Sprintf(":%d", cfg.API.Port)
	log.Printf("API on %s, metrics on :%d/metrics", addr, cfg.Monitor.APIMetricsPort)

	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.Handler())
	go http.ListenAndServe(fmt.Sprintf(":%d", cfg.Monitor.APIMetricsPort), metricsMux)

	log.Fatal(http.ListenAndServe(addr, mux))
}
