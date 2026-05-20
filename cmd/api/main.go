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
	"json": func(v any) template.JS {
		b, _ := json.Marshal(v)
		return template.JS(b)
	},
}).Parse(`<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>GitHub Pulse</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
  <style>
    *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }

    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif;
      font-size: 14px;
      background: #0d1117;
      color: #c9d1d9;
      padding: 32px 24px;
    }

    .page { max-width: 1100px; margin: 0 auto; }

    .header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      margin-bottom: 24px;
    }
    .header h1 { font-size: 22px; color: #58a6ff; font-weight: 600; }
    .header .subtitle { font-size: 12px; color: #8b949e; margin-top: 2px; }

    .controls {
      display: flex;
      align-items: center;
      gap: 16px;
      margin-bottom: 24px;
      flex-wrap: wrap;
    }
    .control-group { display: flex; align-items: center; gap: 8px; }
    .control-group label { color: #8b949e; font-size: 13px; }
    select, button {
      background: #161b22;
      color: #c9d1d9;
      border: 1px solid #30363d;
      padding: 6px 12px;
      border-radius: 6px;
      font-size: 13px;
      cursor: pointer;
    }
    select:hover, button:hover { border-color: #58a6ff; }
    button { color: #58a6ff; }

    .section-title {
      font-size: 13px;
      font-weight: 600;
      color: #8b949e;
      text-transform: uppercase;
      letter-spacing: 0.05em;
      margin-bottom: 12px;
    }

    .table-wrap { overflow-x: auto; margin-bottom: 40px; }
    table { width: 100%; border-collapse: collapse; }
    th {
      text-align: right;
      color: #8b949e;
      font-weight: 500;
      font-size: 12px;
      border-bottom: 1px solid #30363d;
      padding: 8px 12px;
      white-space: nowrap;
    }
    th:first-child { text-align: left; }
    td {
      padding: 9px 12px;
      border-bottom: 1px solid #21262d;
      text-align: right;
      font-variant-numeric: tabular-nums;
    }
    td:first-child { text-align: left; }
    tr:hover td { background: #161b22; }
    .repo-name { font-family: "SFMono-Regular", Consolas, monospace; font-size: 13px; }
    .zero { color: #484f58; }
    .num { color: #c9d1d9; }
    .num-highlight { color: #58a6ff; font-weight: 600; }

    .chart-controls {
      display: flex;
      align-items: center;
      gap: 16px;
      margin-bottom: 16px;
      flex-wrap: wrap;
    }
    .chart-wrap {
      background: #161b22;
      border: 1px solid #30363d;
      border-radius: 8px;
      padding: 20px;
    }

    .footer { margin-top: 32px; font-size: 12px; color: #484f58; }
  </style>
</head>
<body>
<div class="page">

  <div class="header">
    <div>
      <h1>GitHub Pulse</h1>
      <div class="subtitle">GitHub activity across CNCF and AI repos</div>
    </div>
    <form method="get" id="main-form">
      <input type="hidden" name="rank_by" value="{{.RankBy}}">
      <input type="hidden" name="group" value="{{.Group}}">
      <button type="submit">↻ Refresh</button>
    </form>
  </div>

  <div class="controls">
    <div class="control-group">
      <label for="group">Group</label>
      <select id="group" name="group" form="main-form" onchange="document.getElementById('main-form').submit()">
        <option value="all"{{if eq .Group "all"}} selected{{end}}>All repos</option>
        <option value="cnc"{{if eq .Group "cnc"}} selected{{end}}>CNCF / Kubernetes</option>
        <option value="ai"{{if eq .Group "ai"}} selected{{end}}>AI / LLM</option>
      </select>
    </div>
  </div>

  <div class="section-title">All metrics</div>
  <div class="table-wrap">
    <table>
      <thead>
        <tr>
          <th>Repository</th>
          <th>★ Stars</th>
          <th>⑂ Forks</th>
          <th>⤴ PRs</th>
          <th>💬 Comments</th>
          <th>∑ Activity</th>
        </tr>
      </thead>
      <tbody>
        {{range .Summary}}
        <tr>
          <td class="repo-name">{{.Repo}}</td>
          <td class="{{if eq .Stars 0}}zero{{else}}num{{end}}">{{if eq .Stars 0}}—{{else}}{{.Stars}}{{end}}</td>
          <td class="{{if eq .Forks 0}}zero{{else}}num{{end}}">{{if eq .Forks 0}}—{{else}}{{.Forks}}{{end}}</td>
          <td class="{{if eq .PRs 0}}zero{{else}}num{{end}}">{{if eq .PRs 0}}—{{else}}{{.PRs}}{{end}}</td>
          <td class="{{if eq .Comments 0}}zero{{else}}num{{end}}">{{if eq .Comments 0}}—{{else}}{{.Comments}}{{end}}</td>
          <td class="num-highlight">{{.Activity}}</td>
        </tr>
        {{end}}
      </tbody>
    </table>
  </div>

  <div class="chart-controls">
    <div class="section-title" style="margin-bottom:0">Chart</div>
    <div class="control-group">
      <label for="rank_by">Metric</label>
      <select id="rank_by" name="rank_by" form="main-form" onchange="document.getElementById('main-form').submit()">
        <option value="activity"{{if eq .RankBy "activity"}} selected{{end}}>Total Activity</option>
        <option value="stars"{{if eq .RankBy "stars"}} selected{{end}}>Stars</option>
        <option value="forks"{{if eq .RankBy "forks"}} selected{{end}}>Forks</option>
        <option value="prs"{{if eq .RankBy "prs"}} selected{{end}}>Pull Requests</option>
        <option value="comments"{{if eq .RankBy "comments"}} selected{{end}}>Comments</option>
        <option value="releases"{{if eq .RankBy "releases"}} selected{{end}}>Releases</option>
      </select>
    </div>
  </div>

  <div class="chart-wrap">
    <canvas id="chart"></canvas>
  </div>

  <div class="footer">Updated {{.UpdatedAt}}</div>

</div>
<script>
(function() {
  var rows  = {{json .ChartRows}};
  var group = {{json .Group}};
  var colorMap = { cnc: "#58a6ff", ai: "#3fb950" };
  var color = colorMap[group] || "#a371f7";

  var labels = rows ? rows.map(function(r){ return r.Repo; }) : [];
  var data   = rows ? rows.map(function(r){ return r.Count; }) : [];

  new Chart(document.getElementById("chart"), {
    type: "bar",
    data: {
      labels: labels,
      datasets: [{ data: data, backgroundColor: color, borderRadius: 4, borderSkipped: false }]
    },
    options: {
      indexAxis: "y",
      responsive: true,
      plugins: { legend: { display: false }, tooltip: { callbacks: { label: function(c){ return " " + c.parsed.x; } } } },
      scales: {
        x: { grid: { color: "#21262d" }, ticks: { color: "#8b949e" } },
        y: { grid: { display: false }, ticks: { color: "#c9d1d9", font: { family: "monospace", size: 12 } } }
      }
    }
  });
})();
</script>
</body>
</html>`))

type templateData struct {
	Group     string
	RankBy    string
	Summary   []store.SummaryRow
	ChartRows []store.LeaderboardRow
	UpdatedAt string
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

		summary, err := db.QueryAllMetrics(group)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			metrics.APIRequests.WithLabelValues("/", "500").Inc()
			return
		}

		chartRows, err := db.QueryLeaderboard(group, rankBy)
		statusCode := http.StatusOK
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			metrics.APIRequests.WithLabelValues("/", "500").Inc()
			return
		}

		data := templateData{
			Group:     group,
			RankBy:    rankBy,
			Summary:   summary,
			ChartRows: chartRows,
			UpdatedAt: time.Now().Format("2006-01-02 15:04:05"),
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
