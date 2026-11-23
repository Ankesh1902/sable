/* Sable console client.
 *
 * Vanilla JavaScript, no build step, one module for the whole application.
 * The design rule is that the URL is the state: every visible choice — the
 * query, the time range, the active tab, the pinned fields — is written to the
 * query string so a search can be bookmarked, shared, and reloaded exactly.
 * Rendering is a pure function of that state plus the last API response.
 */
'use strict';

(function () {
  const API = (window.SABLE && window.SABLE.headAPI) || '/api/v1';
  const CLUSTER_API = (window.SABLE && window.SABLE.clusterAPI) || '/api/v1/cluster';
  const VERSION = (window.SABLE && window.SABLE.version) || 'dev';

  const MAX_EVENTS_RENDERED = 200;

  // Application state. Everything here is mirrored in the URL except the
  // response payloads, which are derived.
  const state = {
    view: 'search',
    q: 'index=main',
    range: 86400000,
    from: '',
    to: '',
    rtab: 'events',
    pinned: ['host', 'source', 'sourcetype', 'status'],
    // Result of the last run, kept so a tab switch or a re-render does not
    // re-run the search.
    result: null,
    error: null,
    running: false,
    isCustom: false,
    expanded: new Set(),
  };

  // ------------------------------------------------------------------ utils

  const $ = (id) => document.getElementById(id);
  const el = (tag, cls, text) => {
    const n = document.createElement(tag);
    if (cls) n.className = cls;
    if (text !== undefined && text !== null) n.textContent = text;
    return n;
  };
  const esc = (s) =>
    String(s === undefined || s === null ? '' : s).replace(/[&<>"']/g, (c) => ({
      '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
    }[c]));

  const fmtInt = (n) => {
    const v = Number(n) || 0;
    return v.toLocaleString('en-US');
  };

  const fmtBytes = (n) => {
    const v = Number(n) || 0;
    if (v < 1024) return v + ' B';
    const units = ['KB', 'MB', 'GB', 'TB'];
    let x = v / 1024, i = 0;
    while (x >= 1024 && i < units.length - 1) { x /= 1024; i++; }
    return x.toFixed(x < 10 ? 1 : 0) + ' ' + units[i];
  };

  const fmtTime = (ms) => {
    if (!ms) return '—';
    const d = new Date(ms);
    const pad = (x) => String(x).padStart(2, '0');
    return pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds());
  };
  const fmtDay = (ms) => {
    if (!ms) return '';
    const d = new Date(ms);
    const pad = (x) => String(x).padStart(2, '0');
    return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate());
  };
  const fmtStamp = (ms) => {
    if (!ms) return '—';
    const d = new Date(ms);
    const pad = (x) => String(x).padStart(2, '0');
    return fmtDay(ms) + ' ' + pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds());
  };
  const fmtAgo = (iso) => {
    if (!iso) return 'never';
    const t = new Date(iso).getTime();
    if (!t) return 'never';
    const s = Math.max(0, Math.floor((Date.now() - t) / 1000));
    if (s < 60) return s + 's ago';
    if (s < 3600) return Math.floor(s / 60) + 'm ago';
    if (s < 86400) return Math.floor(s / 3600) + 'h ago';
    return Math.floor(s / 86400) + 'd ago';
  };

  const toastTimer = { id: 0 };
  function toast(msg) {
    const t = $('toast');
    t.textContent = msg;
    t.classList.add('show');
    clearTimeout(toastTimer.id);
    toastTimer.id = setTimeout(() => t.classList.remove('show'), 2200);
  }

  // api performs a request and normalises failures into an Error with the
  // server's own message, because "search failed" is useless to an analyst.
  async function api(path, opts) {
    opts = opts || {};
    const init = { method: opts.method || 'GET', headers: {} };
    if (opts.body !== undefined) {
      init.headers['Content-Type'] = 'application/json';
      init.body = JSON.stringify(opts.body);
    }
    const res = await fetch(path, init);
    let data = null;
    try { data = await res.json(); } catch (e) { /* empty body is fine */ }
    if (!res.ok) {
      const msg = data && data.error ? data.error : res.status + ' ' + res.statusText;
      throw new Error(msg);
    }
    return data;
  }

  // -------------------------------------------------------------- url state

  // writeURL replaces the address bar without adding a history entry for every
  // keystroke. A query is committed to history when it is run.
  function writeURL(push) {
    const p = new URLSearchParams();
    if (state.view !== 'search') p.set('view', state.view);
    if (state.q) p.set('q', state.q);
    if (state.range) p.set('range', String(state.range));
    if (state.range === 'custom' || state.isCustom) {
      p.set('range', 'custom');
      if (state.from) p.set('from', state.from);
      if (state.to) p.set('to', state.to);
    }
    if (state.rtab !== 'events') p.set('tab', state.rtab);
    if (state.pinned.length) p.set('fields', state.pinned.join(','));
    const url = p.toString() ? '/search?' + p.toString() : '/';
    if (push) history.pushState({}, '', url);
    else history.replaceState({}, '', url);
  }

  function readURL() {
    const p = new URLSearchParams(location.search);
    const view = p.get('view');
    if (view) state.view = view;
    const q = p.get('q');
    if (q) state.q = q;
    const r = p.get('range');
    if (r) {
      if (r === 'custom') {
        state.range = 'custom';
        state.isCustom = true;
        state.from = p.get('from') || '';
        state.to = p.get('to') || '';
      } else {
        state.range = Number(r) || 0;
      }
    }
    const tab = p.get('tab');
    if (tab) state.rtab = tab;
    const f = p.get('fields');
    if (f !== null) state.pinned = f ? f.split(',').filter(Boolean) : [];
  }

  // rangeBounds converts the picker selection into absolute milliseconds.
  // "All time" is zero bounds, which the head expands to each shard's range.
  function rangeBounds() {
    if (state.range === 'custom' || state.isCustom) {
      const from = state.from ? new Date(state.from).getTime() : 0;
      const to = state.to ? new Date(state.to).getTime() : 0;
      return { earliest_ms: from || 0, latest_ms: to || 0 };
    }
    const span = Number(state.range) || 0;
    if (!span) return { earliest_ms: 0, latest_ms: 0 };
    const now = Date.now();
    return { earliest_ms: now - span, latest_ms: now };
  }

  function rangeLabel() {
    if (state.range === 'custom' || state.isCustom) {
      return (state.from ? fmtStamp(new Date(state.from).getTime()) : 'beginning') +
        ' → ' + (state.to ? fmtStamp(new Date(state.to).getTime()) : 'now');
    }
    const map = {
      900000: 'Last 15 minutes', 3600000: 'Last 60 minutes', 86400000: 'Last 24 hours',
      604800000: 'Last 7 days', 0: 'All time',
    };
    return map[Number(state.range)] || 'Last 24 hours';
  }

  // ------------------------------------------------------------ highlighting

  // COMMANDS are the stages the backend can actually execute. The highlighter
  // uses this list so it never colours a command the parser would reject.
  const COMMANDS = new Set(['search', 'stats', 'timechart', 'top', 'sort', 'head', 'tail',
    'table', 'fields', 'where', 'eval', 'rex', 'dedup', 'rename']);

  // highlightSPL emits the query with span classes. It is a tokenizer, not a
  // parser: it colours what it recognises and leaves everything else plain,
  // which is what a live editor needs — no error states while typing.
  // isBreak reports whether a character ends a bare word in SPL.
  function isBreak(ch) {
    return ch === ' ' || ch === '\n' || ch === '\t' || ch === '|' ||
      ch === '=' || ch === '"' || ch === "'" || ch === ',';
  }

  function highlightSPL(src) {
    let out = '';
    let i = 0;
    let atStageStart = true;
    while (i < src.length) {
      const c = src[i];
      if (c === '|') {
        out += '<span class="tok-pipe">|</span>';
        i++;
        atStageStart = true;
        continue;
      }
      if (c === ' ' || c === '\n' || c === '\t') { out += c; i++; continue; }
      if (c === '"' || c === "'") {
        let j = i + 1;
        while (j < src.length && src[j] !== c) { if (src[j] === '\\') j++; j++; }
        if (j < src.length) j++;
        out += '<span class="tok-str">' + esc(src.slice(i, j)) + '</span>';
        i = j;
        atStageStart = false;
        continue;
      }
      // A word: command, field, or bare search term.
      let j = i;
      while (j < src.length && !isBreak(src[j])) j++;
      const word = src.slice(i, j);
      const lower = word.toLowerCase();
      if (atStageStart && COMMANDS.has(lower)) {
        out += '<span class="tok-cmd">' + esc(word) + '</span>';
        atStageStart = false;
        i = j;
        continue;
      }
      atStageStart = false;
      // key=value: colour the key, then let the loop colour the value.
      if (src[j] === '=') {
        out += '<span class="tok-key">' + esc(word) + '</span>';
        out += '<span class="tok-op">=</span>';
        i = j + 1;
        continue;
      }
      if (/^-?\d+(\.\d+)?$/.test(word)) out += '<span class="tok-num">' + esc(word) + '</span>';
      else out += esc(word);
      i = j;
    }
    return out;
  }

  // applyHighlight repaints the layer behind the textarea and keeps the
  // scroll positions in step, which is the only tricky part of the technique.
  function applyHighlight() {
    const ta = $('query');
    const hl = $('editor-highlight');
    const text = ta.value;
    // A trailing newline needs a following character or the layer is one line
    // short and the caret drifts.
    hl.innerHTML = highlightSPL(text) + (text.endsWith('\n') ? ' ' : '');
    hl.scrollTop = ta.scrollTop;
    hl.scrollLeft = ta.scrollLeft;
    autoGrow();
  }

  function autoGrow() {
    const ta = $('query');
    ta.style.height = 'auto';
    const h = Math.min(190, Math.max(54, ta.scrollHeight));
    ta.style.height = h + 'px';
  }

  // ------------------------------------------------------------- query edit

  function setQuery(q, opts) {
    const ta = $('query');
    if (ta.value !== q) ta.value = q;
    state.q = q;
    applyHighlight();
    if (!opts || opts.persist !== false) writeURL(false);
  }

  function wireEditor() {
    const ta = $('query');
    ta.value = state.q;
    applyHighlight();
    ta.addEventListener('input', () => {
      state.q = ta.value;
      applyHighlight();
      writeURL(false);
    });
    ta.addEventListener('scroll', () => {
      const hl = $('editor-highlight');
      hl.scrollTop = ta.scrollTop;
      hl.scrollLeft = ta.scrollLeft;
    });
    // Enter runs; Shift+Enter inserts a newline. A search box that swallows
    // Enter for a newline is a search box that never runs.
    ta.addEventListener('keydown', (e) => {
      if (e.key === 'Enter' && !e.shiftKey) {
        e.preventDefault();
        runSearch();
        return;
      }
      // Auto-indent after a pipe: a multi-stage query is read top to bottom
      // and an unindented stage after a pipe is the one thing that makes a
      // long SPL block unreadable.
      if (e.key === 'Enter') {
        const start = ta.selectionStart;
        const before = ta.value.slice(0, start);
        const lastPipe = Math.max(before.lastIndexOf('|'), before.lastIndexOf('['));
        if (lastPipe !== -1) {
          const lineStart = before.lastIndexOf('\n', lastPipe) + 1;
          const indent = before.slice(lineStart, lastPipe).match(/^\s*/)[0];
          const insert = '\n' + indent + '  ';
          e.preventDefault();
          ta.value = ta.value.slice(0, start) + insert + ta.value.slice(ta.selectionEnd);
          ta.selectionStart = ta.selectionEnd = start + insert.length;
          state.q = ta.value;
          applyHighlight();
          writeURL(false);
        }
      }
      if (e.key === 'Escape') closePopover();
    });
  }

  // -------------------------------------------------------------- run search

  let runToken = 0;

  async function runSearch() {
    const q = $('query').value.trim();
    if (!q) { toast('enter a query'); return; }
    if (state.isCustom || state.range === 'custom') {
      state.from = $('range-from').value;
      state.to = $('range-to').value;
    }
    state.q = q;
    writeURL(true);

    const token = ++runToken;
    state.running = true;
    state.error = null;
    setStatus('<span class="spin"></span> searching…');

    const bounds = rangeBounds();
    const body = { q: q, max_rows: 1000 };
    if (bounds.earliest_ms) body.earliest_ms = bounds.earliest_ms;
    if (bounds.latest_ms) body.latest_ms = bounds.latest_ms;

    try {
      const res = await api(API + '/search', { method: 'POST', body: body });
      if (token !== runToken) return; // a later run superseded this one
      state.result = res;
      state.expanded.clear();
      renderResults();
      renderStatus(res);
      renderFields();
      renderTimeline();
      renderTabs();
      if (state.rtab === 'statistics' && !res.aggregated) selectResultTab('events');
    } catch (err) {
      if (token !== runToken) return;
      state.result = null;
      state.error = err.message;
      setStatus('<span class="err">✕ ' + esc(err.message) + '</span>');
      $('pane-events').innerHTML = '';
      const box = el('div', 'empty');
      box.innerHTML = '<div class="big">Search failed</div><div class="mono">' + esc(err.message) + '</div>';
      $('pane-events').appendChild(box);
      renderFields();
      $('timeline').hidden = true;
      renderTabs();
    } finally {
      if (token === runToken) state.running = false;
    }
  }

  function setStatus(html) {
    $('status-text').innerHTML = html;
  }

  function renderStatus(res) {
    const n = res.rows ? res.rows.length : 0;
    const secs = ((res.elapsed_ms || 0) / 1000).toFixed(2);
    const parts = [];
    if (res.aggregated) {
      parts.push('<strong>' + fmtInt(n) + '</strong> rows');
      parts.push('in <strong>' + secs + 's</strong>');
    } else {
      parts.push('<strong>' + fmtInt(n) + '</strong> events matched');
      parts.push('in <strong>' + secs + 's</strong>');
    }
    if (res.scanned) parts.push('scanned <span>' + fmtInt(res.scanned) + '</span>');
    parts.push('<span>' + res.shards + ' shard' + (res.shards === 1 ? '' : 's') + '</span>');
    parts.push('<span>' + esc(rangeLabel()) + '</span>');
    let html = parts.join(' <span class="sep">·</span> ');
    if (res.failures && res.failures.length) {
      html += ' <span class="err">· ' + res.failures.length + ' shard(s) failed</span>';
    } else if (n) {
      html += ' <span class="ok">· ok</span>';
    }
    setStatus(html);
    const hint = [];
    if (res.aggregated) hint.push('aggregated');
    $('tabs-hint').textContent = hint.join(' ');
  }

  // ---------------------------------------------------------------- results

  // searchTerms extracts the literal terms a query is looking for, so the raw
  // event view can mark them. Only bare terms and simple key=value values are
  // used: highlighting an operator or a field name would light up everything.
  function searchTerms(q) {
    const terms = [];
    // Strip stage commands and their arguments that are not filters by keeping
    // only the text before the first pipe plus `where`/search-stage literals.
    let head = q.split('|')[0];
    head = head.replace(/^\s*search\s+/i, '');
    const re = /([A-Za-z_][\w.]*)\s*(=|!=|>=|<=|>|<)\s*("[^"]*"|'[^']*'|[^\s|]+)|("[^"]*"|'[^']*'|[^\s|=<>()]+)/g;
    let m;
    while ((m = re.exec(head)) !== null) {
      if (m[1]) {
        if (m[3]) terms.push(m[3].replace(/^["']|["']$/g, ''));
      } else if (m[4] && !/^(AND|OR|NOT)$/i.test(m[4])) {
        terms.push(m[4].replace(/^["']|["']$/g, ''));
      }
    }
    return terms.filter((t) => t.length >= 2 && !/^index$/i.test(t)).slice(0, 12);
  }

  // markRaw escapes the raw text, then wraps occurrences of the terms. Doing it
  // in one pass over an escaped string is safe: the terms are escaped too, so a
  // term containing "<" cannot inject markup.
  function markRaw(raw, terms) {
    let html = esc(raw);
    if (!terms.length) return html;
    const sorted = terms.slice().sort((a, b) => b.length - a.length);
    for (const t of sorted) {
      const needle = esc(t);
      if (needle.length < 2) continue;
      const re = new RegExp(escapeRe(needle), 'gi');
      html = html.replace(re, (match) => '<span class="mark">' + match + '</span>');
    }
    return html;
  }

  function escapeRe(s) {
    return s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  }

  function renderResults() {
    const res = state.result;
    const pane = $('pane-events');
    pane.innerHTML = '';
    if (!res) return;
    const rows = res.rows || [];
    if (!rows.length) {
      pane.appendChild(emptyState('No events matched', 'Widen the time range or remove a filter.'));
      return;
    }
    if (res.aggregated) {
      // An aggregated query has no raw events to show; the honest answer in the
      // Events tab is to point at the table that does have them.
      pane.appendChild(emptyState('This query is aggregated',
        'Switch to Statistics to see the result table, or remove the aggregation to see raw events.'));
      return;
    }
    const terms = searchTerms(state.q);
    const shown = rows.slice(0, MAX_EVENTS_RENDERED);
    for (const row of shown) pane.appendChild(eventRow(row, terms));
    if (rows.length > shown.length) {
      const more = el('div', 'empty');
      more.innerHTML = '<div class="mono">showing ' + fmtInt(shown.length) + ' of ' +
        fmtInt(rows.length) + ' events — refine the query to see the rest</div>';
      pane.appendChild(more);
    }
  }

  function emptyState(title, sub) {
    const box = el('div', 'empty');
    box.innerHTML = '<div class="big">' + esc(title) + '</div>' +
      (sub ? '<div class="mono">' + esc(sub) + '</div>' : '');
    return box;
  }

  function rowKey(row, idx) {
    return (row.bucket || '') + '/' + (row.doc_id || idx);
  }

  function eventRow(row, terms) {
    const f = row.fields || {};
    const raw = f._raw || '';
    const ms = row.time_ms || (f._time ? new Date(f._time).getTime() : 0);
    const key = rowKey(row, row.doc_id || raw.length);

    const ev = el('div', 'event');
    ev.dataset.key = key;
    const time = el('div', 'event-time');
    time.innerHTML = '<span>' + esc(fmtTime(ms)) + '</span><span class="day">' + esc(fmtDay(ms)) + '</span>';
    const body = el('div', 'event-raw');
    body.innerHTML = raw ? markRaw(raw, terms) : '<span style="color:var(--muted)">(no _raw)</span>';
    ev.appendChild(time);
    ev.appendChild(body);

    if (state.expanded.has(key)) ev.classList.add('expanded');

    ev.addEventListener('click', (e) => {
      if (e.target.closest('.event-detail')) return;
      toggleEvent(ev, row, key);
    });
    return ev;
  }

  // toggleEvent expands a row in place. The detail is built on first open and
  // kept, so re-opening is instant and the row keeps its scroll position.
  function toggleEvent(ev, row, key) {
    let detail = ev.querySelector('.event-detail');
    if (detail) {
      detail.remove();
      ev.classList.remove('expanded');
      state.expanded.delete(key);
      return;
    }
    state.expanded.add(key);
    ev.classList.add('expanded');
    detail = el('div', 'event-detail');
    const f = row.fields || {};
    const table = el('table');
    const names = Object.keys(f).sort((a, b) => {
      // _raw last: it is the whole line and it dwarfs the parsed fields.
      if (a === '_raw') return 1;
      if (b === '_raw') return -1;
      return a.localeCompare(b);
    });
    for (const name of names) {
      const val = f[name];
      const tr = el('tr');
      tr.appendChild(el('td', 'k', name));
      const vtd = el('td', 'v');
      vtd.textContent = val === '' ? '(empty)' : val;
      tr.appendChild(vtd);
      const atd = el('td', 'a');
      if (val !== '') {
        const inc = el('button', 'mini', 'filter');
        inc.title = 'add ' + name + '="' + val + '" to the query';
        inc.addEventListener('click', (e) => { e.stopPropagation(); appendClause(name + '="' + val + '"'); });
        const exc = el('button', 'mini', 'exclude');
        exc.title = 'exclude ' + name + '="' + val + '"';
        exc.addEventListener('click', (e) => { e.stopPropagation(); appendClause(name + '!="' + val + '"'); });
        atd.appendChild(inc);
        atd.appendChild(exc);
      }
      tr.appendChild(atd);
      table.appendChild(tr);
    }
    detail.appendChild(table);
    ev.appendChild(detail);
  }

  // appendClause adds a filter to the active query, at the end of the search
  // stage rather than after the pipes: appending after `| stats count` would
  // filter the table instead of the events, which surprises every new user.
  function appendClause(clause) {
    const q = $('query').value;
    const pipe = q.indexOf('|');
    let next;
    if (pipe === -1) {
      next = q.trimEnd() + ' ' + clause;
    } else {
      const head = q.slice(0, pipe).trimEnd();
      next = head + ' ' + clause + ' ' + q.slice(pipe);
    }
    setQuery(next.replace(/\s+/g, ' ').replace(/\s+\|/g, ' |'));
    toast('added ' + clause);
    runSearch();
  }

  // ------------------------------------------------------------- result tabs

  function renderTabs() {
    const res = state.result;
    const rows = res ? res.rows || [] : [];
    const analysis = res && res.analysis ? res.analysis : null;
    $('badge-events').textContent = rows.length ? fmtInt(rows.length) : '0';
    $('badge-patterns').textContent = analysis && analysis.patterns ? fmtInt(analysis.patterns.length) : '0';
    const statTab = document.querySelector('[data-rtab="statistics"]');
    statTab.hidden = !(res && res.aggregated);
    if (res && res.aggregated) {
      statTab.innerHTML = 'Statistics <span class="badge">' + fmtInt(rows.length) + '</span>';
    }
    for (const b of document.querySelectorAll('.result-tab')) {
      b.classList.toggle('active', b.dataset.rtab === state.rtab);
    }
    const map = { events: 'pane-events', patterns: 'pane-patterns', statistics: 'pane-statistics', visualization: 'pane-visualization' };
    for (const k of Object.keys(map)) $(map[k]).hidden = k !== state.rtab;
    if (state.rtab === 'patterns') renderPatterns();
    if (state.rtab === 'statistics') renderStatistics();
    if (state.rtab === 'visualization') renderVisualization();
  }

  function selectResultTab(tab) {
    state.rtab = tab;
    writeURL(false);
    renderTabs();
  }

  // --------------------------------------------------------------- patterns

  function renderPatterns() {
    const pane = $('pane-patterns');
    pane.innerHTML = '';
    const res = state.result;
    const patterns = res && res.analysis && res.analysis.patterns ? res.analysis.patterns : [];
    if (!patterns.length) {
      pane.appendChild(emptyState('No patterns', 'Run an events search to group log lines by template.'));
      return;
    }
    const max = patterns.reduce((m, p) => Math.max(m, p.count), 1);
    const table = el('table', 'grid');
    table.innerHTML = '<thead><tr><th>Pattern</th><th style="width:150px">Share</th>' +
      '<th style="width:90px" class="num">Count</th><th style="width:170px">First seen</th>' +
      '<th style="width:170px">Last seen</th></tr></thead>';
    const tbody = el('tbody');
    for (const p of patterns) {
      const tr = el('tr', 'pattern-row');
      tr.title = 'click to search for this pattern';
      tr.appendChild(el('td', 'raw', p.template));
      const barCell = el('td', 'bar-cell');
      const bar = el('div', 'pattern-bar');
      bar.style.width = Math.max(2, (p.count / max) * 100) + '%';
      barCell.appendChild(bar);
      tr.appendChild(barCell);
      tr.appendChild(el('td', 'num', fmtInt(p.count)));
      tr.appendChild(el('td', 'muted', p.first_ms ? fmtStamp(p.first_ms) : '—'));
      tr.appendChild(el('td', 'muted', p.last_ms ? fmtStamp(p.last_ms) : '—'));
      tr.addEventListener('click', () => {
        setQuery('index=' + inferIndex() + ' "' + p.template.replace(/"/g, '\\"') + '"');
        selectResultTab('events');
        runSearch();
      });
      tbody.appendChild(tr);
    }
    table.appendChild(tbody);
    pane.appendChild(table);
  }

  // inferIndex returns the index the current query names, so a generated query
  // searches the same data the user is looking at.
  function inferIndex() {
    const m = /\bindex\s*=\s*("([^"]*)"|([\w*-]+))/i.exec(state.q);
    if (m) return m[2] || m[3];
    return 'main';
  }

  // ------------------------------------------------------------ statistics

  function renderStatistics() {
    const pane = $('pane-statistics');
    pane.innerHTML = '';
    const res = state.result;
    const rows = res ? res.rows || [] : [];
    if (!rows.length) {
      pane.appendChild(emptyState('No rows', 'The aggregation returned nothing for this time range.'));
      return;
    }
    const cols = res.fields && res.fields.length ? res.fields : Object.keys(rows[0].fields || {});
    const table = el('table', 'grid');
    const thead = el('thead');
    const htr = el('tr');
    for (const c of cols) htr.appendChild(el('th', /^(count|sum|avg|min|max|dc|stdev)$/i.test(c) ? 'num' : '', c));
    thead.appendChild(htr);
    table.appendChild(thead);
    const tbody = el('tbody');
    for (const row of rows) {
      const tr = el('tr');
      const f = row.fields || {};
      for (const c of cols) {
        const v = f[c];
        const numeric = v !== undefined && v !== '' && /^-?\d+(\.\d+)?$/.test(v);
        const td = el('td', numeric ? 'num' : '', v === undefined ? '—' : v);
        if ((c === '_time' || c === 'time') && row.time_ms) td.textContent = fmtStamp(row.time_ms);
        tr.appendChild(td);
      }
      tbody.appendChild(tr);
    }
    table.appendChild(tbody);
    const wrap = el('div', 'table-scroll');
    wrap.appendChild(table);
    pane.appendChild(wrap);
  }

  // --------------------------------------------------------- visualization

  const viz = { type: 'bar', x: '', y: '' };

  function renderVisualization() {
    const pane = $('pane-visualization');
    pane.innerHTML = '';
    const res = state.result;
    const rows = res ? res.rows || [] : [];
    if (!rows.length) {
      pane.appendChild(emptyState('Nothing to chart', 'Run a query with rows to visualise.'));
      return;
    }
    const cols = res.fields && res.fields.length ? res.fields : Object.keys(rows[0].fields || {});
    const numeric = cols.filter((c) => rows.some((r) => /^-?\d+(\.\d+)?$/.test(((r.fields || {})[c] || ''))));
    if (!viz.x || !cols.includes(viz.x)) viz.x = cols.find((c) => c !== '_time' && !numeric.includes(c)) || cols[0];
    if (!viz.y || !cols.includes(viz.y)) viz.y = numeric[0] || cols[0];

    const wrap = el('div', 'viz-wrap');
    const controls = el('div', 'viz-controls');
    const typeSel = el('select');
    for (const t of ['bar', 'line', 'pie']) {
      const o = el('option', '', t);
      o.value = t;
      if (t === viz.type) o.selected = true;
      typeSel.appendChild(o);
    }
    typeSel.addEventListener('change', () => { viz.type = typeSel.value; renderVisualization(); });
    controls.appendChild(labelled('Chart', typeSel));
    const xSel = el('select');
    for (const c of cols) { const o = el('option', '', c); o.value = c; if (c === viz.x) o.selected = true; xSel.appendChild(o); }
    xSel.addEventListener('change', () => { viz.x = xSel.value; renderVisualization(); });
    controls.appendChild(labelled('X axis', xSel));
    const ySel = el('select');
    for (const c of cols) { const o = el('option', '', c); o.value = c; if (c === viz.y) o.selected = true; ySel.appendChild(o); }
    ySel.addEventListener('change', () => { viz.y = ySel.value; renderVisualization(); });
    controls.appendChild(labelled('Y axis', ySel));
    wrap.appendChild(controls);

    const canvas = el('div', 'viz-canvas');
    const data = rows.slice(0, 60).map((r) => {
      const f = r.fields || {};
      const label = f[viz.x] !== undefined ? f[viz.x] : (r.time_ms ? fmtTime(r.time_ms) : '');
      return { label: label, value: Number(f[viz.y]) || 0 };
    });
    if (!data.length) canvas.appendChild(emptyState('No data', 'Pick a different axis.'));
    else canvas.innerHTML = viz.type === 'pie' ? pieSVG(data) : axisSVG(data, viz.type);
    wrap.appendChild(canvas);
    pane.appendChild(wrap);
  }

  function labelled(text, node) {
    const l = el('label');
    l.appendChild(el('span', '', text));
    l.appendChild(node);
    return l;
  }

  // axisSVG draws a bar or line chart. Hand-drawn SVG rather than a charting
  // library: one chart type set does not justify a 200KB dependency in a binary
  // that embeds its own UI.
  function axisSVG(data, type) {
    const W = 900, H = 360, padL = 56, padR = 16, padT = 16, padB = 46;
    const plotW = W - padL - padR, plotH = H - padT - padB;
    const max = Math.max(1, ...data.map((d) => d.value));
    const n = data.length;
    const step = n > 1 ? plotW / (n - 1) : plotW;
    const barW = Math.max(2, Math.min(48, (plotW / n) * 0.7));
    let s = '<svg viewBox="0 0 ' + W + ' ' + H + '" width="100%" height="' + H + '" role="img">';
    for (let i = 0; i <= 4; i++) {
      const y = padT + plotH - (plotH * i) / 4;
      s += '<line x1="' + padL + '" y1="' + y + '" x2="' + (W - padR) + '" y2="' + y + '" stroke="#23262e"/>';
      s += '<text x="' + (padL - 8) + '" y="' + (y + 4) + '" fill="#7d8493" font-size="10" text-anchor="end" font-family="monospace">' +
        shortNum((max * i) / 4) + '</text>';
    }
    if (type === 'line') {
      let d = '';
      data.forEach((pt, i) => {
        const x = padL + i * step;
        const y = padT + plotH - (pt.value / max) * plotH;
        d += (i === 0 ? 'M' : 'L') + x.toFixed(1) + ',' + y.toFixed(1) + ' ';
      });
      s += '<path d="' + d + '" fill="none" stroke="#00a4ef" stroke-width="2"/>';
      data.forEach((pt, i) => {
        const x = padL + i * step;
        const y = padT + plotH - (pt.value / max) * plotH;
        s += '<circle cx="' + x.toFixed(1) + '" cy="' + y.toFixed(1) + '" r="2.5" fill="#00a4ef"/>';
      });
    } else {
      data.forEach((pt, i) => {
        const x = n > 1 ? padL + i * step - barW / 2 : padL + plotW / 2 - barW / 2;
        const h = Math.max(0, (pt.value / max) * plotH);
        s += '<rect x="' + Math.max(padL, x).toFixed(1) + '" y="' + (padT + plotH - h).toFixed(1) +
          '" width="' + barW.toFixed(1) + '" height="' + h.toFixed(1) + '" fill="#00a4ef"><title>' +
          esc(pt.label) + ': ' + esc(pt.value) + '</title></rect>';
      });
    }
    const every = Math.max(1, Math.ceil(n / 8));
    data.forEach((pt, i) => {
      if (i % every !== 0) return;
      const x = n > 1 ? padL + i * step : padL + plotW / 2;
      s += '<text x="' + x.toFixed(1) + '" y="' + (H - 16) + '" fill="#7d8493" font-size="10" text-anchor="middle" font-family="monospace">' +
        esc(truncate(pt.label, 12)) + '</text>';
    });
    s += '<line x1="' + padL + '" y1="' + (padT + plotH) + '" x2="' + (W - padR) + '" y2="' + (padT + plotH) + '" stroke="#2f333d"/>';
    s += '</svg>';
    return s;
  }

  function pieSVG(data) {
    const W = 520, H = 360, cx = 180, cy = H / 2, r = 130;
    const total = data.reduce((t, d) => t + Math.max(0, d.value), 0) || 1;
    const colors = ['#00a4ef', '#5cc05c', '#e3b341', '#a97af0', '#e5534b', '#4bb3c9', '#c98bd4', '#8fa0b8'];
    let angle = -Math.PI / 2;
    let s = '<svg viewBox="0 0 ' + W + ' ' + H + '" width="100%" height="' + H + '" role="img">';
    data.slice(0, 8).forEach((pt, i) => {
      const frac = Math.max(0, pt.value) / total;
      const a2 = angle + frac * Math.PI * 2;
      const x1 = cx + r * Math.cos(angle), y1 = cy + r * Math.sin(angle);
      const x2 = cx + r * Math.cos(a2), y2 = cy + r * Math.sin(a2);
      const large = frac > 0.5 ? 1 : 0;
      s += '<path d="M' + cx + ',' + cy + ' L' + x1.toFixed(1) + ',' + y1.toFixed(1) +
        ' A' + r + ',' + r + ' 0 ' + large + ' 1 ' + x2.toFixed(1) + ',' + y2.toFixed(1) + ' Z" fill="' +
        colors[i % colors.length] + '" stroke="#17191e"><title>' + esc(pt.label) + ': ' +
        esc(pt.value) + '</title></path>';
      angle = a2;
    });
    data.slice(0, 8).forEach((pt, i) => {
      const y = 50 + i * 24;
      s += '<rect x="350" y="' + y + '" width="10" height="10" fill="' + colors[i % colors.length] + '"/>';
      s += '<text x="368" y="' + (y + 9) + '" fill="#a7adba" font-size="11" font-family="monospace">' +
        esc(truncate(pt.label, 20)) + ' · ' + esc(shortNum(pt.value)) + '</text>';
    });
    s += '</svg>';
    return s;
  }

  function shortNum(n) {
    n = Number(n) || 0;
    if (Math.abs(n) >= 1e9) return (n / 1e9).toFixed(1) + 'B';
    if (Math.abs(n) >= 1e6) return (n / 1e6).toFixed(1) + 'M';
    if (Math.abs(n) >= 1e4) return (n / 1e3).toFixed(1) + 'k';
    if (Number.isInteger(n)) return String(n);
    return n.toFixed(2);
  }

  function truncate(s, n) {
    s = String(s === undefined || s === null ? '' : s);
    return s.length > n ? s.slice(0, n - 1) + '…' : s;
  }


  // ---------------------------------------------------------------- timeline

  let histData = [];
  let drag = null;

  function renderTimeline() {
    const res = state.result;
    const hist = res && res.analysis && res.analysis.histogram ? res.analysis.histogram : [];
    histData = hist;
    const box = $('timeline');
    if (!hist.length || res.aggregated) {
      box.hidden = true;
      return;
    }
    box.hidden = false;
    const canvas = $('timeline-canvas');
    const dpr = window.devicePixelRatio || 1;
    const cssW = canvas.clientWidth || box.clientWidth - 28;
    const cssH = 76;
    canvas.width = Math.max(1, Math.floor(cssW * dpr));
    canvas.height = Math.floor(cssH * dpr);
    canvas.style.height = cssH + 'px';
    const ctx = canvas.getContext('2d');
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, cssW, cssH);

    const max = Math.max(1, ...hist.map((b) => b.count));
    const n = hist.length;
    const gap = n > 120 ? 0 : 1;
    const bw = cssW / n;

    // Gridlines give the eye a baseline without competing with the bars.
    ctx.strokeStyle = 'rgba(255,255,255,.04)';
    ctx.lineWidth = 1;
    for (let i = 1; i < 4; i++) {
      const y = (cssH * i) / 4;
      ctx.beginPath();
      ctx.moveTo(0, y);
      ctx.lineTo(cssW, y);
      ctx.stroke();
    }
    ctx.fillStyle = '#2e7fb8';
    for (let i = 0; i < n; i++) {
      const h = Math.max(1, (hist[i].count / max) * (cssH - 6));
      ctx.fillRect(i * bw, cssH - h, Math.max(1, bw - gap), h);
    }
    // A faint top edge on each bar reads as a highlight at small heights.
    ctx.fillStyle = 'rgba(140, 210, 255, .55)';
    for (let i = 0; i < n; i++) {
      const h = Math.max(1, (hist[i].count / max) * (cssH - 6));
      ctx.fillRect(i * bw, cssH - h, Math.max(1, bw - gap), Math.min(2, h));
    }

    if (drag && drag.a !== drag.b) {
      const x1 = Math.min(drag.a, drag.b), x2 = Math.max(drag.a, drag.b);
      ctx.fillStyle = 'rgba(0, 164, 239, .22)';
      ctx.fillRect(x1, 0, x2 - x1, cssH);
      ctx.strokeStyle = 'rgba(0, 164, 239, .7)';
      ctx.strokeRect(x1 + 0.5, 0.5, x2 - x1 - 1, cssH - 1);
    }

    $('axis-start').textContent = hist.length ? fmtStamp(hist[0].start_ms) : '';
    const mid = hist.length ? hist[Math.floor(hist.length / 2)] : null;
    $('axis-mid').textContent = mid ? fmtStamp(mid.start_ms) : '';
    $('axis-end').textContent = hist.length ? fmtStamp(hist[hist.length - 1].end_ms) : '';
  }

  // barAt maps a click x to a histogram bucket index.
  function barAt(canvas, clientX) {
    const rect = canvas.getBoundingClientRect();
    const x = Math.max(0, Math.min(rect.width - 1, clientX - rect.left));
    const n = histData.length;
    if (!n) return -1;
    return Math.min(n - 1, Math.floor((x / rect.width) * n));
  }

  function wireTimeline() {
    const canvas = $('timeline-canvas');
    canvas.addEventListener('mousedown', (e) => {
      if (!histData.length) return;
      const i = barAt(canvas, e.clientX);
      if (i < 0) return;
      const rect = canvas.getBoundingClientRect();
      drag = { i0: i, a: e.clientX - rect.left, b: e.clientX - rect.left };
      renderTimeline();
    });
    canvas.addEventListener('mousemove', (e) => {
      if (!drag) return;
      const rect = canvas.getBoundingClientRect();
      drag.b = Math.max(0, Math.min(rect.width, e.clientX - rect.left));
      renderTimeline();
    });
    window.addEventListener('mouseup', (e) => {
      if (!drag) return;
      const d = drag;
      drag = null;
      const rect = canvas.getBoundingClientRect();
      const i1 = barAt(canvas, Math.min(e.clientX, rect.right - 1));
      const sameBar = d.i0 === i1 && Math.abs(d.b - d.a) < 4;
      const lo = Math.min(d.i0, i1), hi = Math.max(d.i0, i1);
      if (sameBar) {
        // A single click zooms to one span — the pin-a-minute interaction.
        applyTimeSelection([histData[lo]]);
      } else {
        applyTimeSelection(histData.slice(lo, hi + 1));
      }
      renderTimeline();
    });
  }

  // applyTimeSelection narrows the search to the selected bars. The resulting
  // range is written into the picker as a custom range rather than left
  // implicit, so the URL and the UI agree about what is being shown.
  function applyTimeSelection(bars) {
    if (!bars.length) return;
    const from = bars[0].start_ms;
    const to = bars[bars.length - 1].end_ms;
    const pad = (n) => String(n).padStart(2, '0');
    const local = (ms) => {
      const d = new Date(ms);
      return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate()) +
        'T' + pad(d.getHours()) + ':' + pad(d.getMinutes());
    };
    state.range = 'custom';
    state.isCustom = true;
    state.from = local(from);
    state.to = local(to);
    $('range').value = 'custom';
    $('custom-range').hidden = false;
    $('range-from').value = state.from;
    $('range-to').value = state.to;
    writeURL(false);
    toast('time window: ' + fmtStamp(from) + ' → ' + fmtStamp(to));
    runSearch();
  }

  // ---------------------------------------------------------------- fields

  function renderFields() {
    const res = state.result;
    const fields = res && res.analysis && res.analysis.field_stats ? res.analysis.field_stats : [];
    const byName = {};
    for (const f of fields) byName[f.name] = f;

    const selected = [];
    const interesting = [];
    // Pinned fields are always selected, even when the query does not mention
    // them: an analyst pins `host` because they always care about host.
    for (const name of state.pinned) {
      const f = byName[name];
      selected.push({ name: name, stat: f || null, pinned: true });
      delete byName[name];
    }
    for (const f of Object.values(byName)) {
      if (f.internal) continue;
      if (f.selected) selected.push({ name: f.name, stat: f, pinned: false });
      else if (f.coverage >= 0.2 && !f.name.startsWith('_')) interesting.push(f);
    }
    interesting.sort((a, b) => b.count - a.count || a.name.localeCompare(b.name));

    const selBox = $('selected-fields');
    selBox.innerHTML = '';
    if (!selected.length) selBox.innerHTML = '<div class="side-empty">none yet</div>';
    for (const s of selected) selBox.appendChild(fieldRow(s.name, s.stat, s.pinned));

    const intBox = $('interesting-fields');
    intBox.innerHTML = '';
    if (!interesting.length) {
      intBox.innerHTML = '<div class="side-empty">' + (res ? 'no other fields above 20% coverage' : 'run a search to discover fields') + '</div>';
    }
    for (const f of interesting) intBox.appendChild(fieldRow(f.name, f, false));

    $('selected-count').textContent = selected.length ? String(selected.length) : '';
    $('interesting-count').textContent = interesting.length ? String(interesting.length) : '';
  }

  function fieldRow(name, stat, pinned) {
    const row = el('div', 'field-row' + (pinned ? ' pinned' : ''));
    row.dataset.field = name;
    const pin = el('button', 'pin' + (pinned ? ' on' : ''), pinned ? '▲' : '△');
    pin.title = pinned ? 'unpin field' : 'pin to selected fields';
    pin.addEventListener('click', (e) => {
      e.stopPropagation();
      togglePin(name);
    });
    row.appendChild(el('span', 'fname', name));
    if (stat && stat.distinct) row.appendChild(el('span', 'fcount', String(stat.distinct)));
    row.appendChild(pin);
    row.addEventListener('click', (e) => {
      if (e.target === pin) return;
      openPopover(name, row);
    });
    return row;
  }

  function togglePin(name) {
    const i = state.pinned.indexOf(name);
    if (i >= 0) state.pinned.splice(i, 1);
    else state.pinned.push(name);
    writeURL(false);
    renderFields();
    toast(i >= 0 ? 'unpinned ' + name : 'pinned ' + name);
  }

  function closePopover() {
    const p = $('field-popover');
    p.hidden = true;
    for (const r of document.querySelectorAll('.field-row.open')) r.classList.remove('open');
  }

  function openPopover(name, row) {
    const p = $('field-popover');
    if (!p.hidden && p.dataset.field === name) { closePopover(); return; }
    for (const r of document.querySelectorAll('.field-row.open')) r.classList.remove('open');
    row.classList.add('open');
    p.dataset.field = name;
    p.innerHTML = '';

    const res = state.result;
    const fields = res && res.analysis && res.analysis.field_stats ? res.analysis.field_stats : [];
    const stat = fields.find((f) => f.name === name);

    const head = el('div', 'pop-head');
    head.appendChild(el('span', 'pop-name', name));
    head.appendChild(el('span', 'pop-meta', stat ? fmtInt(stat.count) + ' events · ' + stat.distinct + ' values' : ''));
    const close = el('button', 'pop-close', '×');
    close.addEventListener('click', closePopover);
    head.appendChild(close);
    p.appendChild(head);

    if (!stat || !stat.top || !stat.top.length) {
      const none = el('div', 'pop-sub', 'no values in this result');
      p.appendChild(none);
    } else {
      p.appendChild(el('div', 'pop-sub', 'top ' + stat.top.length + ' values'));
      const list = el('div', 'pop-values');
      for (const v of stat.top) {
        const rowEl = el('div', 'pop-value');
        rowEl.appendChild(el('span', 'v', v.value === '' ? '(empty)' : v.value));
        rowEl.appendChild(el('span', 'n', fmtInt(v.count)));
        rowEl.appendChild(el('span', 'pct', (v.percent || 0).toFixed(1) + '%'));
        const acts = el('div', 'acts');
        const inc = el('button', 'inc', '+');
        inc.title = 'filter by ' + name + '="' + v.value + '"';
        inc.addEventListener('click', () => { closePopover(); appendClause(name + '="' + v.value + '"'); });
        const exc = el('button', 'exc', '−');
        exc.title = 'exclude ' + name + '="' + v.value + '"';
        exc.addEventListener('click', () => { closePopover(); appendClause(name + '!="' + v.value + '"'); });
        acts.appendChild(inc);
        acts.appendChild(exc);
        rowEl.appendChild(acts);
        list.appendChild(rowEl);
      }
      p.appendChild(list);
    }

    // Position to the right of the sidebar row, clamped to the viewport so a
    // popover on the last field does not fall off the bottom.
    p.hidden = false;
    const r = row.getBoundingClientRect();
    const pw = 330;
    const ph = Math.min(420, p.scrollHeight || 300);
    let top = r.top;
    if (top + ph > window.innerHeight - 12) top = Math.max(8, window.innerHeight - ph - 12);
    p.style.top = top + 'px';
    p.style.left = Math.min(window.innerWidth - pw - 12, r.right + 8) + 'px';
  }


  // ---------------------------------------------------------------- cluster

  async function loadCluster() {
    const cards = $('cluster-cards');
    cards.innerHTML = '<div class="card"><h3>Search head</h3><div class="kpi-sub">loading…</div></div>';
    try {
      const st = await api(CLUSTER_API + '/status');
      renderCluster(st);
      $('cluster-updated').textContent = 'updated ' + fmtTime(Date.now());
      $('cluster-banner').hidden = true;
    } catch (err) {
      $('cluster-banner').hidden = false;
      $('cluster-banner').textContent = 'cluster status unavailable: ' + err.message;
      cards.innerHTML = '';
    }
    loadBuckets();
  }

  function renderCluster(st) {
    const cards = $('cluster-cards');
    cards.innerHTML = '';
    const head = st.head || {};
    const nodes = st.nodes || [];
    const healthy = nodes.filter((n) => n.healthy).length;

    cards.appendChild(statCard('Search head', '1', [
      ['version', head.version || VERSION],
      ['addr', head.addr || '—'],
      ['uptime', fmtAgo(head.started)],
      ['upstreams', (head.upstreams || []).length + ' indexer(s)'],
    ], 'green'));

    cards.appendChild(statCard('Shards', fmtInt(st.shards), [
      ['docs', fmtInt(st.docs)],
      ['bytes', fmtBytes(st.bytes)],
      ['indexes', (st.indexes || []).length],
    ]));

    const nodeCard = statCard('Indexers', healthy + ' / ' + nodes.length, [
      ['healthy', String(healthy)],
      ['down', String(nodes.length - healthy)],
      ['max latency', Math.max(0, ...nodes.map((n) => n.latency_ms || 0)) + ' ms'],
    ], healthy === nodes.length && nodes.length ? 'green' : 'warn');
    cards.appendChild(nodeCard);

    // Bucket states across every index.
    const stateTotals = {};
    for (const ix of st.indexes || []) {
      for (const [k, v] of Object.entries(ix.states || {})) stateTotals[k] = (stateTotals[k] || 0) + v;
    }
    $('cluster-states').innerHTML = stateBar(stateTotals);

    const ixTable = el('table', 'grid');
    ixTable.innerHTML = '<thead><tr><th>Index</th><th class="num">Shards</th><th class="num">Docs</th>' +
      '<th class="num">Size</th><th>States</th><th>Earliest</th><th>Latest</th></tr></thead>';
    const ixb = el('tbody');
    for (const ix of st.indexes || []) {
      const tr = el('tr');
      tr.appendChild(el('td', '', ix.index));
      tr.appendChild(el('td', 'num', fmtInt(ix.shards)));
      tr.appendChild(el('td', 'num', fmtInt(ix.docs)));
      tr.appendChild(el('td', 'num', fmtBytes(ix.bytes)));
      const sd = el('td');
      for (const [k, v] of Object.entries(ix.states || {})) {
        sd.appendChild(el('span', 'badge-pill ' + stateClass(k), k + ' ' + v));
        sd.appendChild(document.createTextNode(' '));
      }
      tr.appendChild(sd);
      tr.appendChild(el('td', 'muted', ix.min_ms ? fmtStamp(ix.min_ms) : '—'));
      tr.appendChild(el('td', 'muted', ix.max_ms ? fmtStamp(ix.max_ms) : '—'));
      ixb.appendChild(tr);
    }
    ixTable.appendChild(ixb);
    $('cluster-indexes').innerHTML = '';
    $('cluster-indexes').appendChild(ixTable);

    const nodeBox = $('cluster-nodes');
    nodeBox.innerHTML = '';
    if (!nodes.length) nodeBox.innerHTML = '<div class="card"><div class="kpi-sub">no indexers configured</div></div>';
    for (const n of nodes) {
      const c = el('div', 'card node-card' + (n.healthy ? '' : ' down'));
      const name = el('div', 'node-name');
      name.innerHTML = '<span class="dot ' + (n.healthy ? 'ok' : 'bad') + '"></span>' + esc(n.indexer);
      c.appendChild(name);
      const kv = el('div', 'kv');
      const pairs = [
        ['health', n.healthy ? 'healthy' : (n.error || 'unreachable')],
        ['latency', (n.latency_ms || 0) + ' ms'],
        ['version', n.version || '—'],
        ['docs', fmtInt(n.docs)],
        ['hot buckets', String(n.open_hot_buckets || 0)],
        ['leases', String(n.held_leases || 0)],
      ];
      for (const [k, v] of pairs) {
        kv.appendChild(el('span', 'k', k));
        kv.appendChild(el('span', 'v', String(v)));
      }
      c.appendChild(kv);
      nodeBox.appendChild(c);
    }
  }

  function statCard(title, big, pairs, tone) {
    const c = el('div', 'card');
    const h = el('h3', '', title);
    if (tone) {
      const dot = el('span', 'dot ' + (tone === 'green' ? 'ok' : tone));
      dot.style.marginLeft = 'auto';
      h.appendChild(dot);
    }
    c.appendChild(h);
    c.appendChild(el('div', 'kpi', big));
    if (pairs && pairs.length) {
      const kv = el('div', 'kv');
      kv.style.display = 'grid';
      kv.style.gridTemplateColumns = 'auto 1fr';
      kv.style.gap = '3px 12px';
      kv.style.fontSize = '11.5px';
      kv.style.fontFamily = 'var(--mono)';
      kv.style.marginTop = '8px';
      for (const [k, v] of pairs) {
        const ks = el('span', 'k', k);
        ks.style.color = 'var(--muted)';
        const vs = el('span', 'v', String(v));
        vs.style.color = 'var(--text-dim)';
        vs.style.textAlign = 'right';
        kv.appendChild(ks);
        kv.appendChild(vs);
      }
      c.appendChild(kv);
    }
    return c;
  }

  function stateClass(s) {
    if (s === 'hot') return 'hot';
    if (s === 'cold' || s === 'frozen') return 'cold';
    if (s === 'warm') return 'warm';
    return 'green';
  }

  function stateBar(totals) {
    const order = ['hot', 'warm', 'cold', 'frozen'];
    const colors = { hot: '#e5534b', warm: '#e3b341', cold: '#5a8cdc', frozen: '#7d8493' };
    const total = Object.values(totals).reduce((a, b) => a + b, 0);
    if (!total) return '<div class="kpi-sub">no buckets</div>';
    let html = '<div class="state-bar">';
    for (const k of order) {
      const v = totals[k] || 0;
      if (!v) continue;
      html += '<span style="width:' + (v / total) * 100 + '%;background:' + colors[k] + '" title="' +
        k + ': ' + v + '"></span>';
    }
    html += '</div><div class="state-legend">';
    for (const k of order) {
      html += '<span><i style="background:' + colors[k] + '"></i>' + k + ' · ' + (totals[k] || 0) + '</span>';
    }
    html += '</div>';
    return html;
  }

  async function loadBuckets() {
    const box = $('cluster-buckets');
    try {
      const data = await api(API + '/buckets?limit=200');
      const buckets = (data && data.buckets) || [];
      const table = el('table', 'grid');
      table.innerHTML = '<thead><tr><th>Bucket</th><th>Index</th><th>Node</th><th>State</th>' +
        '<th class="num">Events</th><th class="num">Size</th><th>Range</th></tr></thead>';
      const tb = el('tbody');
      for (const b of buckets) {
        const tr = el('tr');
        tr.appendChild(el('td', '', b.id));
        tr.appendChild(el('td', 'muted', b.index));
        tr.appendChild(el('td', 'muted', b.indexer || 'local'));
        const st = el('td');
        st.appendChild(el('span', 'badge-pill ' + stateClass(b.state), b.state || 'warm'));
        tr.appendChild(st);
        tr.appendChild(el('td', 'num', fmtInt(b.docs)));
        tr.appendChild(el('td', 'num', fmtBytes(b.bytes)));
        tr.appendChild(el('td', 'muted', b.min_ms ? fmtStamp(b.min_ms) + ' → ' + fmtStamp(b.max_ms) : '—'));
        tb.appendChild(tr);
      }
      table.appendChild(tb);
      box.innerHTML = '';
      box.appendChild(table);
      if (!buckets.length) box.appendChild(emptyState('No buckets', 'Nothing has been indexed yet.'));
    } catch (err) {
      box.innerHTML = '<div class="banner">' + esc(err.message) + '</div>';
    }
  }

  // ------------------------------------------------------------- dashboards

  async function loadSaved() {
    const box = $('saved-list');
    try {
      const data = await api(API + '/saved');
      const list = (data && data.saved_searches) || [];
      box.innerHTML = '';
      if (!list.length) {
        box.appendChild(emptyState('No saved searches',
          'Run a search and press ☆ to save it as a dashboard.'));
        return;
      }
      for (const sv of list) box.appendChild(savedRow(sv));
    } catch (err) {
      box.innerHTML = '<div class="banner">' + esc(err.message) + '</div>';
    }
  }

  function savedRow(sv) {
    const row = el('div', 'list-row');
    const main = el('div', 'main');
    main.appendChild(el('div', 'name', sv.name));
    main.appendChild(el('div', 'q', sv.query));
    row.appendChild(main);
    row.appendChild(el('div', 'meta', 'updated ' + fmtAgo(sv.updated_at)));
    const actions = el('div', 'actions');
    const open = el('button', 'btn btn-sm btn-accent', 'Run');
    open.addEventListener('click', (e) => {
      e.stopPropagation();
      openSaved(sv);
    });
    const del = el('button', 'btn btn-sm', 'Delete');
    del.addEventListener('click', async (e) => {
      e.stopPropagation();
      if (!confirm('Delete saved search "' + sv.name + '"?')) return;
      try {
        await api(API + '/saved/' + encodeURIComponent(sv.name), { method: 'DELETE' });
        toast('deleted ' + sv.name);
        loadSaved();
      } catch (err) { toast(err.message); }
    });
    actions.appendChild(open);
    actions.appendChild(del);
    row.appendChild(actions);
    row.addEventListener('click', () => openSaved(sv));
    return row;
  }

  async function openSaved(sv) {
    setQuery(sv.query);
    if (sv.earliest_ms) {
      state.range = Number(sv.earliest_ms);
      state.isCustom = false;
      $('range').value = String(sv.earliest_ms);
      $('custom-range').hidden = true;
    }
    navigate('search');
    runSearch();
  }

  function wireDashboards() {
    $('dash-new').addEventListener('click', () => {
      navigate('search');
      const ta = $('query');
      ta.focus();
      ta.select();
    });
  }

  // Save the current query as a named dashboard, prompting for a name. The
  // prompt is deliberate: a single field does not need a modal component.
  async function saveSearchPrompt() {
    const q = $('query').value.trim();
    if (!q) { toast('nothing to save'); return; }
    const name = prompt('Save this search as:', '');
    if (!name) return;
    try {
      const body = { name: name, query: q };
      if (state.range && state.range !== 'custom') body.earliest_ms = Number(state.range) || 0;
      await api(API + '/saved', { method: 'POST', body: body });
      toast('saved ' + name);
      loadSaved();
    } catch (err) { toast(err.message); }
  }

  // ----------------------------------------------------------------- alerts

  let alertEditing = null;

  async function loadAlerts() {
    const box = $('alert-list');
    try {
      const data = await api(API + '/alerts');
      const list = (data && data.alerts) || [];
      box.innerHTML = '';
      if (!list.length) {
        box.appendChild(emptyState('No alerts', 'Create an alert to watch a query on a schedule.'));
        return;
      }
      for (const a of list) box.appendChild(alertRow(a));
    } catch (err) {
      box.innerHTML = '<div class="banner">' + esc(err.message) + '</div>';
    }
  }

  function alertRow(a) {
    const row = el('div', 'list-row');
    const main = el('div', 'main');
    const name = el('div', 'name');
    name.appendChild(document.createTextNode(a.name + ' '));
    name.appendChild(el('span', 'badge-pill ' + stateClassForAlert(a.state), a.state || 'unknown'));
    main.appendChild(name);
    main.appendChild(el('div', 'q', a.query));
    row.appendChild(main);
    row.appendChild(el('div', 'meta',
      'every ' + Math.round(a.interval_ms / 60000) + 'm · ' +
      a.comparator + ' ' + (a.threshold || 1) + ' rows · last ' + fmtAgo(a.last_run) +
      (a.last_run ? ' (' + a.last_value + ')' : '')));
    const actions = el('div', 'actions');
    const edit = el('button', 'btn btn-sm', 'Edit');
    edit.addEventListener('click', (e) => { e.stopPropagation(); openAlertForm(a); });
    const del = el('button', 'btn btn-sm', 'Delete');
    del.addEventListener('click', async (e) => {
      e.stopPropagation();
      if (!confirm('Delete alert "' + a.name + '"?')) return;
      try {
        await api(API + '/alerts/' + encodeURIComponent(a.name), { method: 'DELETE' });
        toast('deleted ' + a.name);
        loadAlerts();
      } catch (err) { toast(err.message); }
    });
    actions.appendChild(edit);
    actions.appendChild(del);
    row.appendChild(actions);
    return row;
  }

  function stateClassForAlert(s) {
    if (s === 'firing') return 'hot';
    if (s === 'error') return 'cold';
    if (s === 'ok') return 'green';
    return '';
  }

  function openAlertForm(a) {
    alertEditing = a ? a.name : null;
    $('alert-form-section').hidden = false;
    $('alert-form-title').textContent = a ? 'Edit alert · ' + a.name : 'New alert';
    $('alert-name').value = a ? a.name : '';
    $('alert-name').disabled = !!a;
    $('alert-query').value = a ? a.query : $('query').value;
    $('alert-interval').value = String(a ? a.interval_ms : 300000);
    $('alert-threshold').value = String(a ? a.threshold || 1 : 1);
    $('alert-comparator').value = a ? a.comparator : '>=';
    $('alert-window').value = String(a && a.earliest_ms ? a.earliest_ms : 3600000);
    $('alert-enabled').checked = a ? a.enabled : true;
    $('alert-form-error').textContent = '';
    $('alert-name').focus();
  }

  function closeAlertForm() {
    $('alert-form-section').hidden = true;
    alertEditing = null;
  }

  async function saveAlert() {
    const name = $('alert-name').value.trim();
    const query = $('alert-query').value.trim();
    const err = $('alert-form-error');
    err.textContent = '';
    if (!name) { err.textContent = 'a name is required'; return; }
    if (!query) { err.textContent = 'a query is required'; return; }
    const body = {
      name: name,
      query: query,
      interval_ms: Number($('alert-interval').value),
      threshold: Number($('alert-threshold').value) || 0,
      comparator: $('alert-comparator').value,
      earliest_ms: Number($('alert-window').value),
      enabled: $('alert-enabled').checked,
    };
    const path = alertEditing ? API + '/alerts/' + encodeURIComponent(alertEditing) : API + '/alerts';
    try {
      await api(path, { method: alertEditing ? 'PUT' : 'POST', body: body });
      toast(alertEditing ? 'updated ' + name : 'created ' + name);
      closeAlertForm();
      loadAlerts();
    } catch (e) {
      err.textContent = e.message;
    }
  }

  function wireAlerts() {
    $('alert-new').addEventListener('click', () => openAlertForm(null));
    $('alert-cancel').addEventListener('click', closeAlertForm);
    $('alert-save').addEventListener('click', saveAlert);
  }

  // --------------------------------------------------------------- settings

  async function loadSettings() {
    try {
      const s = await api(API + '/settings');
      $('set-theme').value = s.theme || 'dark';
      $('set-range').value = String(s.default_time_range_ms || 3600000);
      $('set-maxrows').value = s.max_result_rows || 1000;
      $('set-autorefresh').value = s.autorefresh_ms || 0;
      $('set-pinned').value = (s.pinned_fields || []).join(', ');
      if (s.pinned_fields && s.pinned_fields.length && !new URLSearchParams(location.search).has('fields')) {
        state.pinned = s.pinned_fields.slice();
        renderFields();
      }
    } catch (err) {
      $('set-status').textContent = 'could not load settings: ' + err.message;
    }
  }

  async function saveSettings() {
    const body = {
      theme: $('set-theme').value,
      default_time_range_ms: Number($('set-range').value),
      max_result_rows: Number($('set-maxrows').value) || 1000,
      autorefresh_ms: Number($('set-autorefresh').value) || 0,
      pinned_fields: $('set-pinned').value.split(',').map((s) => s.trim()).filter(Boolean),
    };
    try {
      const got = await api(API + '/settings', { method: 'PUT', body: body });
      state.pinned = (got.pinned_fields || []).slice();
      writeURL(false);
      renderFields();
      $('set-status').textContent = 'saved at ' + fmtTime(Date.now());
      toast('settings saved');
    } catch (err) {
      $('set-status').textContent = err.message;
    }
  }

  function wireSettings() {
    $('set-save').addEventListener('click', saveSettings);
  }


  // ----------------------------------------------------------------- router

  const VIEWS = ['search', 'dashboards', 'alerts', 'cluster', 'settings'];

  function navigate(view, opts) {
    if (!VIEWS.includes(view)) view = 'search';
    state.view = view;
    for (const v of VIEWS) {
      const elv = $('view-' + v);
      if (elv) elv.classList.toggle('active', v === view);
    }
    for (const b of document.querySelectorAll('.nav-tab')) {
      b.classList.toggle('active', b.dataset.nav === view);
      b.setAttribute('aria-selected', b.dataset.nav === view ? 'true' : 'false');
    }
    if (opts && opts.persist !== false) writeURL(true);
    // Load lazy views on first visit; the search view is already live.
    if (view === 'dashboards') loadSaved();
    if (view === 'alerts') loadAlerts();
    if (view === 'cluster') loadCluster();
    if (view === 'settings') loadSettings();
    if (view === 'search') {
      // The canvas was hidden while another view showed, so its client size is
      // zero until it is visible again.
      requestAnimationFrame(() => { renderTimeline(); });
    }
  }

  function wireNav() {
    for (const b of document.querySelectorAll('.nav-tab')) {
      b.addEventListener('click', () => navigate(b.dataset.nav));
    }
    window.addEventListener('popstate', () => {
      readURL();
      hydrateControls();
      hydrateFromResultlessState();
      navigate(state.view, { persist: false });
    });
  }

  // hydrateControls pushes state back into the form controls after a popstate
  // or an initial load, without triggering their change handlers.
  function hydrateControls() {
    const ta = $('query');
    if (ta.value !== state.q) { ta.value = state.q; applyHighlight(); }
    if (state.isCustom) {
      $('range').value = 'custom';
      $('custom-range').hidden = false;
      $('range-from').value = state.from;
      $('range-to').value = state.to;
    } else {
      $('range').value = String(state.range);
      $('custom-range').hidden = true;
    }
    for (const b of document.querySelectorAll('.result-tab')) {
      b.classList.toggle('active', b.dataset.rtab === state.rtab);
    }
  }

  // hydrateFromResultlessState restores the visible result tabs after a reload
  // or a back navigation: the query is in the URL, so the search is re-run.
  function hydrateFromResultlessState() {
    if (state.view !== 'search') return;
    if (!state.q) return;
    runSearch();
  }

  // ----------------------------------------------------------------- health

  async function pollHealth() {
    const dot = $('head-dot');
    const label = $('head-label');
    try {
      const res = await fetch('/healthz', { cache: 'no-store' });
      if (!res.ok) throw new Error(res.status + '');
      const body = await res.json();
      dot.className = 'dot ok';
      label.textContent = 'head ' + (body.version || VERSION);
      $('about-head').textContent = (body.component || 'search-head') + ' · v' + (body.version || VERSION);
    } catch (e) {
      dot.className = 'dot bad';
      label.textContent = 'head unreachable';
    }
  }

  // ------------------------------------------------------------------- boot

  function wireControls() {
    $('query-form').addEventListener('submit', (e) => {
      e.preventDefault();
      runSearch();
    });
    $('range').addEventListener('change', () => {
      const v = $('range').value;
      if (v === 'custom') {
        state.range = 'custom';
        state.isCustom = true;
        $('custom-range').hidden = false;
        const now = new Date();
        const pad = (n) => String(n).padStart(2, '0');
        const local = (d) => d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate()) +
          'T' + pad(d.getHours()) + ':' + pad(d.getMinutes());
        if (!state.from) state.from = local(new Date(now.getTime() - 3600000));
        if (!state.to) state.to = local(now);
        $('range-from').value = state.from;
        $('range-to').value = state.to;
      } else {
        state.range = Number(v) || 0;
        state.isCustom = false;
      }
      writeURL(false);
      runSearch();
    });
    $('save-search').addEventListener('click', saveSearchPrompt);
    for (const b of document.querySelectorAll('.result-tab')) {
      b.addEventListener('click', () => {
        if (b.hidden) return;
        selectResultTab(b.dataset.rtab);
      });
    }
    $('toggle-sidebar').addEventListener('click', () => {
      const sb = $('sidebar');
      if (window.innerWidth <= 900) sb.classList.toggle('open');
      else {
        const body = $('search-body');
        const hidden = body.classList.toggle('no-sidebar');
        sb.style.display = hidden ? 'none' : '';
      }
    });
    $('cluster-refresh').addEventListener('click', loadCluster);
    $('head-status').addEventListener('click', () => navigate('cluster'));
    document.addEventListener('click', (e) => {
      const pop = $('field-popover');
      if (pop.hidden) return;
      if (e.target.closest('#field-popover') || e.target.closest('.field-row')) return;
      closePopover();
    });
    document.addEventListener('keydown', (e) => {
      if (e.key === 'Escape') closePopover();
      // "/" focuses the query when no field is being edited — the shortcut
      // every log console has and every analyst's fingers already know.
      if (e.key === '/' && !e.target.closest('input, textarea, select')) {
        e.preventDefault();
        $('query').focus();
      }
    });
    window.addEventListener('resize', () => {
      // Resize the timeline to the new pane width; a canvas does not reflow.
      if (!state.result) return;
      renderTimeline();
    });
  }

  function boot() {
    readURL();
    const hadResultState = new URLSearchParams(location.search).has('q');
    hydrateControls();
    wireEditor();
    wireControls();
    wireNav();
    wireTimeline();
    wireDashboards();
    wireAlerts();
    wireSettings();
    navigate(state.view, { persist: false });
    pollHealth();
    setInterval(pollHealth, 15000);
    if (hadResultState) runSearch();
    else setStatus('Ready. Enter a search and press Enter. Try <strong>index=main status&gt;=500</strong>');
  }

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot);
  else boot();
})();
