// Package ui serves Sable's web console.
//
// The assets are embedded in the binary with go:embed and written as plain HTML,
// CSS and JavaScript. There is no build step: a frontend toolchain would add a
// second language, a second lockfile and a second CI job to a project whose value
// is in the storage engine and the query planner. The pages are small enough that
// a virtual DOM would cost more than it saved.
//
// The UI is a thin client over the search-head API. It renders whatever the API
// returns, including partial-failure lists, rather than assuming success: a
// dashboard that hides a failed shard is worse than one that shows an error.
package ui

import (
	"bytes"
	"embed"
	"html/template"
	"io/fs"
	"net/http"
	"strings"
	"time"
)

//go:embed assets/*
var assets embed.FS

// Config configures the handler.
type Config struct {
	// Version is shown in the footer and the header badge.
	Version string
	// HeadAPI is the base path of the search API, e.g. "/api/v1".
	HeadAPI string
	// ClusterAPI is the base path of the cluster status endpoint.
	ClusterAPI string
	// Title overrides the page title. Default "Sable".
	Title string
}

// Handler returns an http.Handler serving the console at / and the assets under
// /assets/. Any other path returns the index document so a client-side route
// reloads cleanly instead of 404ing.
func Handler(cfg Config) http.Handler {
	if cfg.HeadAPI == "" {
		cfg.HeadAPI = "/api/v1"
	}
	if cfg.ClusterAPI == "" {
		cfg.ClusterAPI = "/api/v1/cluster"
	}
	if cfg.Title == "" {
		cfg.Title = "Sable"
	}
	if cfg.Version == "" {
		cfg.Version = "dev"
	}

	mux := http.NewServeMux()
	// The embedded FS is rooted at the assets directory, so the "/assets/"
	// prefix is stripped before the file server sees the path.
	mux.Handle("/assets/", cacheControl(http.StripPrefix("/assets/", http.FileServer(http.FS(mustSub(assets, "assets"))))))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" && r.URL.Path != "/index.html" {
			// A client-side route: serve the app shell so a bookmarked URL
			// like /search?q=... opens the same page the browser built.
			if !strings.HasPrefix(r.URL.Path, "/api/") {
				serveIndex(w, r, cfg)
				return
			}
			http.NotFound(w, r)
			return
		}
		serveIndex(w, r, cfg)
	})
	return mux
}

// cacheControl marks assets cacheable. They are embedded, so a binary upgrade
// changes them, and the version query string the page appends busts the cache.
func cacheControl(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=3600")
		next.ServeHTTP(w, r)
	})
}

func mustSub(fsys fs.FS, dir string) fs.FS {
	sub, err := fs.Sub(fsys, dir)
	if err != nil {
		panic("ui: embedded assets missing: " + err.Error())
	}
	return sub
}

// indexTemplate injects the API base paths so one binary can be mounted under a
// prefix without rebuilding the JavaScript.
//
// The markup is the whole skeleton of the app: every view is present in the
// document and shown or hidden by the router, which keeps a tab switch instant
// and lets the browser keep each pane's scroll position.
var indexTemplate = template.Must(template.New("index").Parse(`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="dark">
<title>{{.Title}} · Search &amp; Reporting</title>
<link rel="stylesheet" href="/assets/style.css?v={{.Version}}">
</head>
<body>
<div class="shell">

  <header class="topbar">
    <div class="brand"><span class="logo">◆</span> {{.Title}} <span class="ver">v{{.Version}}</span></div>
    <nav class="nav-tabs" role="tablist" aria-label="workspace">
      <button class="nav-tab" data-nav="search" role="tab">Search</button>
      <button class="nav-tab" data-nav="dashboards" role="tab">Dashboards</button>
      <button class="nav-tab" data-nav="alerts" role="tab">Alerts</button>
      <button class="nav-tab" data-nav="cluster" role="tab">Indexes &amp; Cluster</button>
      <button class="nav-tab" data-nav="settings" role="tab">Settings</button>
    </nav>
    <div class="topbar-right">
      <button class="head-status" id="head-status" title="cluster health">
        <span class="dot" id="head-dot"></span><span class="lbl" id="head-label">connecting…</span>
      </button>
    </div>
  </header>

  <!-- ============================ SEARCH ============================ -->
  <section class="view" id="view-search">
    <form class="querybar" id="query-form" autocomplete="off">
      <div class="editor-wrap" id="editor-wrap">
        <div class="editor-highlight" id="editor-highlight" aria-hidden="true"></div>
        <textarea id="query" name="q" rows="2" spellcheck="false" autocapitalize="off"
                  aria-label="search query"
                  placeholder="index=main status>=500 | stats count by host"></textarea>
      </div>
      <div class="query-actions">
        <button type="submit" class="btn btn-primary" id="run">▶ Search</button>
        <div class="range-row">
          <select id="range" aria-label="time range">
            <option value="900000">Last 15 minutes</option>
            <option value="3600000">Last 60 minutes</option>
            <option value="86400000" selected>Last 24 hours</option>
            <option value="604800000">Last 7 days</option>
            <option value="0">All time</option>
            <option value="custom">Custom range…</option>
          </select>
          <button type="button" class="btn btn-icon" id="save-search" title="save this search">☆</button>
        </div>
        <div class="range-row" id="custom-range" hidden>
          <input type="datetime-local" id="range-from" aria-label="from">
          <input type="datetime-local" id="range-to" aria-label="to">
        </div>
      </div>
    </form>

    <div class="status-line" id="status-line">
      <span id="status-text">Ready. Enter a search and press Enter.</span>
    </div>

    <div class="search-body" id="search-body">
      <aside class="sidebar" id="sidebar" aria-label="fields">
        <div class="side-section">
          <div class="side-title">Selected Fields <span class="count" id="selected-count"></span></div>
          <div id="selected-fields"></div>
        </div>
        <div class="side-section">
          <div class="side-title">Interesting Fields <span class="count" id="interesting-count"></span></div>
          <div id="interesting-fields"><div class="side-empty">run a search to discover fields</div></div>
        </div>
      </aside>

      <div class="main-pane">
        <div class="timeline" id="timeline" hidden>
          <div class="timeline-hint" id="timeline-hint">click or drag a bar to filter time</div>
          <canvas id="timeline-canvas" height="76"></canvas>
          <div class="timeline-axis"><span id="axis-start"></span><span id="axis-mid"></span><span id="axis-end"></span></div>
        </div>

        <div class="result-tabs" id="result-tabs" role="tablist">
          <button class="result-tab active" data-rtab="events" role="tab">Events <span class="badge" id="badge-events">0</span></button>
          <button class="result-tab" data-rtab="patterns" role="tab">Patterns <span class="badge" id="badge-patterns">0</span></button>
          <button class="result-tab" data-rtab="statistics" role="tab" hidden>Statistics</button>
          <button class="result-tab" data-rtab="visualization" role="tab">Visualization</button>
          <div class="tabs-spacer">
            <span class="hint" id="tabs-hint"></span>
            <button class="btn btn-sm btn-ghost" id="toggle-sidebar" title="show or hide the field sidebar">Fields</button>
          </div>
        </div>

        <div class="pane events" id="pane-events" role="tabpanel"></div>
        <div class="pane" id="pane-patterns" role="tabpanel" hidden></div>
        <div class="pane" id="pane-statistics" role="tabpanel" hidden></div>
        <div class="pane" id="pane-visualization" role="tabpanel" hidden></div>
      </div>
    </div>
  </section>

  <!-- ========================== DASHBOARDS ========================== -->
  <section class="view" id="view-dashboards">
    <div class="page">
      <div class="page-head">
        <h1>Dashboards</h1>
        <span class="sub">saved searches, ready to run</span>
        <div class="spacer"></div>
        <button class="btn btn-sm" id="dash-new">+ New dashboard</button>
      </div>
      <div class="section">
        <h2>Saved searches</h2>
        <div class="table-scroll" id="saved-list"><div class="boot">loading…</div></div>
      </div>
      <div class="section" id="dash-preview-section" hidden>
        <h2 id="dash-preview-title">Preview</h2>
        <div class="table-scroll" style="max-height:40vh" id="dash-preview"></div>
      </div>
    </div>
  </section>

  <!-- ============================ ALERTS ============================ -->
  <section class="view" id="view-alerts">
    <div class="page">
      <div class="page-head">
        <h1>Alerts</h1>
        <span class="sub">scheduled searches that fire on a condition</span>
        <div class="spacer"></div>
        <button class="btn btn-sm btn-accent" id="alert-new">+ New alert</button>
      </div>
      <div class="section">
        <h2>Alert rules</h2>
        <div class="table-scroll" id="alert-list"><div class="boot">loading…</div></div>
      </div>
      <div class="section" id="alert-form-section" hidden>
        <h2 id="alert-form-title">New alert</h2>
        <div class="card">
          <div class="form-grid">
            <div class="field"><label for="alert-name">Name</label><input type="text" id="alert-name" placeholder="error rate spike"></div>
            <div class="field"><label for="alert-interval">Run every</label>
              <select id="alert-interval">
                <option value="60000">1 minute</option>
                <option value="300000" selected>5 minutes</option>
                <option value="900000">15 minutes</option>
                <option value="3600000">1 hour</option>
              </select>
            </div>
            <div class="field"><label for="alert-comparator">Condition</label>
              <select id="alert-comparator">
                <option value="&gt;=" selected>row count ≥</option>
                <option value="&gt;">row count &gt;</option>
                <option value="&lt;">row count &lt;</option>
                <option value="&lt;=">row count ≤</option>
                <option value="==">row count =</option>
                <option value="!=">row count ≠</option>
              </select>
            </div>
            <div class="field"><label for="alert-threshold">Threshold</label><input type="number" id="alert-threshold" value="1" min="0"></div>
            <div class="field"><label for="alert-window">Search window</label>
              <select id="alert-window">
                <option value="900000">Last 15 minutes</option>
                <option value="3600000" selected>Last hour</option>
                <option value="86400000">Last 24 hours</option>
              </select>
            </div>
            <div class="field"><label for="alert-enabled">State</label>
              <div class="check"><input type="checkbox" id="alert-enabled" checked><span>enabled</span></div>
            </div>
            <div class="field wide"><label for="alert-query">SPL query</label>
              <textarea id="alert-query" spellcheck="false" placeholder="index=main status>=500 | stats count"></textarea>
              <span class="hint">The condition counts returned rows. End the query in <code>| stats count</code> to test event volume.</span>
            </div>
          </div>
          <div style="display:flex;gap:8px;margin-top:12px">
            <button class="btn btn-primary" id="alert-save">Save alert</button>
            <button class="btn btn-ghost" id="alert-cancel">Cancel</button>
            <span class="hint" id="alert-form-error" style="color:var(--red);font-size:11.5px"></span>
          </div>
        </div>
      </div>
    </div>
  </section>

  <!-- ============================ CLUSTER ============================ -->
  <section class="view" id="view-cluster">
    <div class="page">
      <div class="page-head">
        <h1>Indexes &amp; Cluster</h1>
        <span class="sub">monitoring console</span>
        <div class="spacer"></div>
        <button class="btn btn-sm" id="cluster-refresh">↻ Refresh</button>
        <span class="hint" id="cluster-updated" style="font-family:var(--mono);font-size:11px;color:var(--muted)"></span>
      </div>
      <div class="banner" id="cluster-banner" hidden></div>
      <div class="cards" id="cluster-cards"></div>
      <div class="section">
        <h2>Bucket states</h2>
        <div class="card" id="cluster-states"></div>
      </div>
      <div class="section">
        <h2>Indexes</h2>
        <div class="table-scroll" id="cluster-indexes"></div>
      </div>
      <div class="section">
        <h2>Indexer nodes</h2>
        <div class="cards" id="cluster-nodes"></div>
      </div>
      <div class="section">
        <h2>Buckets</h2>
        <div class="table-scroll" id="cluster-buckets"></div>
      </div>
    </div>
  </section>

  <!-- ============================ SETTINGS =========================== -->
  <section class="view" id="view-settings">
    <div class="page">
      <div class="page-head">
        <h1>Settings</h1>
        <span class="sub">deployment preferences</span>
      </div>
      <div class="card" style="max-width:720px">
        <div class="form-grid">
          <div class="field"><label for="set-theme">Theme</label>
            <select id="set-theme"><option value="dark">Dark (analyst)</option><option value="light">Light</option></select>
          </div>
          <div class="field"><label for="set-range">Default time range</label>
            <select id="set-range">
              <option value="900000">Last 15 minutes</option>
              <option value="3600000">Last 60 minutes</option>
              <option value="86400000">Last 24 hours</option>
              <option value="604800000">Last 7 days</option>
              <option value="0">All time</option>
            </select>
          </div>
          <div class="field"><label for="set-maxrows">Max result rows</label><input type="number" id="set-maxrows" min="1" max="100000"></div>
          <div class="field"><label for="set-autorefresh">Autorefresh (ms, 0 = off)</label><input type="number" id="set-autorefresh" min="0"></div>
          <div class="field wide"><label for="set-pinned">Pinned fields</label>
            <input type="text" id="set-pinned" placeholder="host, source, sourcetype, status">
            <span class="hint">Comma separated. These are always shown under Selected Fields.</span>
          </div>
        </div>
        <div style="display:flex;gap:8px;margin-top:12px;align-items:center">
          <button class="btn btn-primary" id="set-save">Save settings</button>
          <span class="hint" id="set-status" style="font-family:var(--mono);font-size:11px;color:var(--muted)"></span>
        </div>
      </div>
      <div class="section" style="margin-top:22px;max-width:720px">
        <h2>About</h2>
        <div class="card">
          <div class="kv" style="display:grid;grid-template-columns:auto 1fr;gap:4px 18px;font-family:var(--mono);font-size:12px">
            <span style="color:var(--muted)">Version</span><span>{{.Version}}</span>
            <span style="color:var(--muted)">API</span><span>{{.HeadAPI}}</span>
            <span style="color:var(--muted)">Search head</span><span id="about-head">—</span>
          </div>
        </div>
      </div>
    </div>
  </section>

</div>

<div class="popover" id="field-popover" hidden></div>
<div class="toast" id="toast"></div>

<script>
window.SABLE = {
  headAPI: {{.HeadAPI}},
  clusterAPI: {{.ClusterAPI}},
  version: {{.Version}}
};
</script>
<script src="/assets/app.js?v={{.Version}}"></script>
</body>
</html>
`))

func serveIndex(w http.ResponseWriter, _ *http.Request, cfg Config) {
	var buf bytes.Buffer
	err := indexTemplate.Execute(&buf, map[string]any{
		"Title":      cfg.Title,
		"Version":    cfg.Version,
		"HeadAPI":    cfg.HeadAPI,
		"ClusterAPI": cfg.ClusterAPI,
	})
	if err != nil {
		http.Error(w, "template error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	// The shell is rewritten per binary but not per request, so it is safe to
	// cache briefly; a longer TTL would show a stale version after an upgrade.
	w.Header().Set("Cache-Control", "no-cache")
	_, _ = w.Write(buf.Bytes())
}

// Version returns the build version stamped into the assets, so a caller can
// report what the UI is serving without importing the assets.
func Version() string { return assetVersion }

const assetVersion = "0.6.0"

// assetList returns the embedded asset names. Used by tests to assert the embed
// actually contains what the page references.
func assetList() ([]string, error) {
	var out []string
	err := fs.WalkDir(assets, "assets", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			out = append(out, strings.TrimPrefix(path, "assets/"))
		}
		return nil
	})
	return out, err
}

// JSONTimeFormat is the timestamp shape the API emits, kept next to the UI so a
// test can assert the page parses what the head produces.
func JSONTimeFormat(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}
