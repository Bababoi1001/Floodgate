"""
dashboard.py

Single-file dashboard for the log pipeline.
Serves a live metrics UI + REST API from one process.

Install deps:
    pip install fastapi uvicorn psycopg2-binary python-dotenv

Run:
    python dashboard.py
    open http://localhost:8000
"""

from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from dotenv import load_dotenv
import psycopg2
import psycopg2.extras
import os

load_dotenv()

DB_CONFIG = {
    "dbname":   os.getenv("DB_NAME"),
    "user":     os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
    "host":     os.getenv("DB_HOST"),
    "port":     int(os.getenv("DB_PORT", 5432)),
}

app = FastAPI()


def get_conn():
    return psycopg2.connect(**DB_CONFIG)


# ── API ────────────────────────────────────────────────────────────────────────

@app.get("/api/metrics")
def metrics():
    conn = get_conn()
    cur  = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    # Total logs + breakdown by level
    cur.execute("""
        SELECT
            COUNT(*)                                            AS total_logs,
            COUNT(*) FILTER (WHERE level = 'DEBUG')            AS debug,
            COUNT(*) FILTER (WHERE level = 'INFO')             AS info,
            COUNT(*) FILTER (WHERE level = 'WARNING')          AS warning,
            COUNT(*) FILTER (WHERE level = 'ERROR')            AS error,
            COUNT(*) FILTER (WHERE level = 'CRITICAL')         AS critical,
            COUNT(*) FILTER (WHERE level IN ('ERROR','CRITICAL')) AS total_errors
        FROM event_driven.logs
    """)
    log_counts = dict(cur.fetchone())

    # Notification queue stats
    cur.execute("""
        SELECT
            COUNT(*)                                        AS total_queued,
            COUNT(*) FILTER (WHERE alerted_at IS NOT NULL)  AS alerted,
            COUNT(*) FILTER (WHERE alerted_at IS NULL)      AS pending
        FROM event_driven.notification_queue
    """)
    queue_counts = dict(cur.fetchone())

    # Alert rows
    cur.execute("SELECT COUNT(*) AS total_alerts FROM event_driven.alerts")
    alert_counts = dict(cur.fetchone())

    # Processor lag (how many logs are unprocessed)
    cur.execute("""
        SELECT
            COALESCE(MAX(l.id), 0)                                          AS latest_log_id,
            COALESCE(
                (SELECT last_processed_id FROM event_driven.pipeline_state
                 WHERE pipeline_name = 'log_reader'), 0
            )                                                                AS last_processed_id
        FROM event_driven.logs l
    """)
    row = dict(cur.fetchone())
    processor_lag = max(0, row["latest_log_id"] - row["last_processed_id"])

    # Logs per level in last 60 seconds (for sparkline data)
    cur.execute("""
        SELECT
            date_trunc('second', event_timestamp) AS ts,
            level,
            COUNT(*) AS cnt
        FROM event_driven.logs
        WHERE event_timestamp >= NOW() - INTERVAL '60 seconds'
        GROUP BY 1, 2
        ORDER BY 1
    """)
    recent_rows = cur.fetchall()

    # Active recipients
    cur.execute("SELECT COUNT(*) AS n FROM event_driven.recipients WHERE active = TRUE")
    recipients = dict(cur.fetchone())["n"]

    cur.close()
    conn.close()

    return {
        "logs":          log_counts,
        "queue":         queue_counts,
        "alerts":        alert_counts,
        "processor_lag": processor_lag,
        "recipients":    recipients,
        "recent":        [dict(r) for r in recent_rows],
    }


# ── HTML UI ────────────────────────────────────────────────────────────────────

HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Pipeline Monitor</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;700&family=Syne:wght@400;700;800&display=swap" rel="stylesheet">
<style>
  :root {
    --bg:       #0a0a0f;
    --surface:  #111118;
    --border:   #1e1e2e;
    --text:     #e2e2f0;
    --muted:    #55556a;
    --accent:   #7c6af7;

    --debug:    #3b82f6;
    --info:     #22d3ee;
    --warning:  #f59e0b;
    --error:    #f87171;
    --critical: #ff3b6b;
  }

  * { box-sizing: border-box; margin: 0; padding: 0; }

  body {
    background: var(--bg);
    color: var(--text);
    font-family: 'Syne', sans-serif;
    min-height: 100vh;
    padding: 0;
  }

  /* ── scanline texture ── */
  body::before {
    content: '';
    position: fixed; inset: 0;
    background: repeating-linear-gradient(
      0deg, transparent, transparent 2px,
      rgba(0,0,0,0.07) 2px, rgba(0,0,0,0.07) 4px
    );
    pointer-events: none;
    z-index: 999;
  }

  /* ── header ── */
  header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 20px 32px;
    border-bottom: 1px solid var(--border);
    background: var(--surface);
    position: sticky; top: 0; z-index: 10;
  }

  .logo {
    display: flex; align-items: center; gap: 12px;
  }

  .logo-icon {
    width: 32px; height: 32px;
    background: var(--accent);
    border-radius: 8px;
    display: flex; align-items: center; justify-content: center;
    font-size: 16px;
  }

  h1 { font-size: 18px; font-weight: 800; letter-spacing: -0.5px; }
  h1 span { color: var(--accent); }

  .status-bar {
    display: flex; align-items: center; gap: 16px;
    font-family: 'JetBrains Mono', monospace;
    font-size: 12px; color: var(--muted);
  }

  .pulse {
    width: 8px; height: 8px; border-radius: 50%;
    background: #22c55e;
    box-shadow: 0 0 0 0 rgba(34,197,94,0.6);
    animation: pulse 2s infinite;
  }

  .pulse.stale { background: var(--warning); box-shadow: none; animation: none; }

  @keyframes pulse {
    0%   { box-shadow: 0 0 0 0 rgba(34,197,94,0.6); }
    70%  { box-shadow: 0 0 0 8px rgba(34,197,94,0); }
    100% { box-shadow: 0 0 0 0 rgba(34,197,94,0); }
  }

  /* ── layout ── */
  main { padding: 28px 32px; max-width: 1400px; margin: 0 auto; }

  .grid-top {
    display: grid;
    grid-template-columns: repeat(4, 1fr);
    gap: 16px;
    margin-bottom: 20px;
  }

  .grid-mid {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 16px;
    margin-bottom: 20px;
  }

  .grid-bot {
    display: grid;
    grid-template-columns: 2fr 1fr;
    gap: 16px;
  }

  /* ── cards ── */
  .card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 20px 24px;
    position: relative;
    overflow: hidden;
    transition: border-color 0.2s;
  }

  .card::before {
    content: '';
    position: absolute; top: 0; left: 0; right: 0;
    height: 2px;
    background: var(--accent-color, var(--accent));
    opacity: 0.7;
  }

  .card:hover { border-color: rgba(124,106,247,0.3); }

  .card-label {
    font-size: 11px; font-weight: 700; letter-spacing: 1.5px;
    text-transform: uppercase; color: var(--muted);
    margin-bottom: 12px;
  }

  .card-value {
    font-family: 'JetBrains Mono', monospace;
    font-size: 36px; font-weight: 700;
    line-height: 1;
    transition: all 0.4s;
  }

  .card-sub {
    font-family: 'JetBrains Mono', monospace;
    font-size: 11px; color: var(--muted);
    margin-top: 8px;
  }

  /* card accent colors */
  .card.total     { --accent-color: var(--info); }
  .card.errors    { --accent-color: var(--error); }
  .card.queued    { --accent-color: var(--warning); }
  .card.lag       { --accent-color: var(--critical); }

  .card.errors .card-value { color: var(--error); }
  .card.lag    .card-value { color: var(--critical); }

  /* ── level breakdown ── */
  .level-list { display: flex; flex-direction: column; gap: 10px; }

  .level-row {
    display: grid;
    grid-template-columns: 80px 1fr 80px;
    align-items: center;
    gap: 10px;
  }

  .level-name {
    font-family: 'JetBrains Mono', monospace;
    font-size: 12px; font-weight: 700;
  }

  .level-bar-wrap {
    height: 6px; background: var(--border); border-radius: 3px; overflow: hidden;
  }

  .level-bar {
    height: 100%; border-radius: 3px;
    transition: width 0.6s ease;
  }

  .level-count {
    font-family: 'JetBrains Mono', monospace;
    font-size: 12px; color: var(--muted); text-align: right;
  }

  /* ── queue card ── */
  .queue-grid {
    display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 12px;
    margin-top: 4px;
  }

  .q-box {
    background: var(--bg);
    border: 1px solid var(--border);
    border-radius: 8px; padding: 14px;
    text-align: center;
  }

  .q-box .q-val {
    font-family: 'JetBrains Mono', monospace;
    font-size: 22px; font-weight: 700;
    display: block; margin-bottom: 4px;
  }

  .q-box .q-lbl {
    font-size: 10px; font-weight: 700; letter-spacing: 1px;
    text-transform: uppercase; color: var(--muted);
  }

  .q-box.pending .q-val  { color: var(--warning); }
  .q-box.alerted .q-val  { color: #22c55e; }

  /* ── sparkline canvas ── */
  canvas {
    width: 100%; height: 120px; display: block;
    margin-top: 12px;
  }

  /* ── recipients ── */
  .rec-count {
    font-family: 'JetBrains Mono', monospace;
    font-size: 48px; font-weight: 700;
    color: var(--accent);
    line-height: 1;
  }

  /* ── section title ── */
  .section-title {
    font-size: 13px; font-weight: 700;
    letter-spacing: 0.5px; color: var(--muted);
    margin-bottom: 16px;
  }

  /* ── flash animation on update ── */
  @keyframes flash {
    0%   { opacity: 1; }
    30%  { opacity: 0.4; }
    100% { opacity: 1; }
  }
  .flash { animation: flash 0.4s ease; }
</style>
</head>
<body>

<header>
  <div class="logo">
    <div class="logo-icon">⬡</div>
    <h1>Pipeline <span>Monitor</span></h1>
  </div>
  <div class="status-bar">
    <div class="pulse" id="pulse"></div>
    <span id="last-updated">connecting...</span>
    <span>·</span>
    <span id="recipients-hdr">— recipients</span>
  </div>
</header>

<main>

  <!-- Row 1: top-level KPIs -->
  <div class="grid-top">
    <div class="card total">
      <div class="card-label">Total Logs</div>
      <div class="card-value" id="total-logs">—</div>
      <div class="card-sub" id="log-rate">— logs</div>
    </div>
    <div class="card errors">
      <div class="card-label">Errors Encountered</div>
      <div class="card-value" id="total-errors">—</div>
      <div class="card-sub" id="error-rate">ERROR + CRITICAL</div>
    </div>
    <div class="card queued">
      <div class="card-label">Queued for Alert</div>
      <div class="card-value" id="total-queued">—</div>
      <div class="card-sub" id="pending-count">— pending</div>
    </div>
    <div class="card lag">
      <div class="card-label">Processor Lag</div>
      <div class="card-value" id="proc-lag">—</div>
      <div class="card-sub">unprocessed log rows</div>
    </div>
  </div>

  <!-- Row 2: level breakdown + queue detail -->
  <div class="grid-mid">
    <div class="card">
      <div class="section-title">Log Level Breakdown</div>
      <div class="level-list" id="level-list">
        <div class="level-row"><span class="level-name" style="color:var(--critical)">CRITICAL</span><div class="level-bar-wrap"><div class="level-bar" id="bar-critical" style="background:var(--critical);width:0%"></div></div><span class="level-count" id="cnt-critical">—</span></div>
        <div class="level-row"><span class="level-name" style="color:var(--error)">ERROR</span><div class="level-bar-wrap"><div class="level-bar" id="bar-error" style="background:var(--error);width:0%"></div></div><span class="level-count" id="cnt-error">—</span></div>
        <div class="level-row"><span class="level-name" style="color:var(--warning)">WARNING</span><div class="level-bar-wrap"><div class="level-bar" id="bar-warning" style="background:var(--warning);width:0%"></div></div><span class="level-count" id="cnt-warning">—</span></div>
        <div class="level-row"><span class="level-name" style="color:var(--info)">INFO</span><div class="level-bar-wrap"><div class="level-bar" id="bar-info" style="background:var(--info);width:0%"></div></div><span class="level-count" id="cnt-info">—</span></div>
        <div class="level-row"><span class="level-name" style="color:var(--debug)">DEBUG</span><div class="level-bar-wrap"><div class="level-bar" id="bar-debug" style="background:var(--debug);width:0%"></div></div><span class="level-count" id="cnt-debug">—</span></div>
      </div>
    </div>

    <div class="card">
      <div class="section-title">Notification Queue</div>
      <div class="queue-grid">
        <div class="q-box">
          <span class="q-val" id="q-total">—</span>
          <span class="q-lbl">Total</span>
        </div>
        <div class="q-box pending">
          <span class="q-val" id="q-pending">—</span>
          <span class="q-lbl">Pending</span>
        </div>
        <div class="q-box alerted">
          <span class="q-val" id="q-alerted">—</span>
          <span class="q-lbl">Alerted</span>
        </div>
      </div>
      <div class="card-sub" style="margin-top:16px" id="alerts-total">— total alert rows written</div>
    </div>
  </div>

  <!-- Row 3: sparkline + recipients -->
  <div class="grid-bot">
    <div class="card">
      <div class="section-title">Log Volume — Last 60 Seconds</div>
      <canvas id="sparkline"></canvas>
    </div>
    <div class="card" style="display:flex;flex-direction:column;justify-content:space-between;">
      <div class="section-title">Active Recipients</div>
      <div class="rec-count" id="rec-count">—</div>
      <div class="card-sub">phone numbers registered for alerts</div>
    </div>
  </div>

</main>

<script>
const fmt = n => n == null ? '—' : Number(n).toLocaleString();

let prevTotal = null;

async function fetchMetrics() {
  try {
    const res  = await fetch('/api/metrics');
    const data = await res.json();

    const now = new Date().toLocaleTimeString();
    document.getElementById('last-updated').textContent = `updated ${now}`;
    document.getElementById('pulse').className = 'pulse';

    const logs  = data.logs;
    const queue = data.queue;
    const total = +logs.total_logs;

    // KPIs
    setVal('total-logs',    fmt(total));
    setVal('total-errors',  fmt(logs.total_errors));
    setVal('total-queued',  fmt(queue.total_queued));
    setVal('proc-lag',      fmt(data.processor_lag));
    setVal('pending-count', `${fmt(queue.pending)} pending`);
    setVal('recipients-hdr', `${fmt(data.recipients)} recipients`);

    // Rate since last poll
    if (prevTotal !== null) {
      const delta = total - prevTotal;
      document.getElementById('log-rate').textContent =
        `+${fmt(delta)} since last refresh`;
    }
    prevTotal = total;

    // Level bars
    const levels = {
      critical: +logs.critical,
      error:    +logs.error,
      warning:  +logs.warning,
      info:     +logs.info,
      debug:    +logs.debug,
    };
    const max = Math.max(...Object.values(levels), 1);
    for (const [lvl, cnt] of Object.entries(levels)) {
      document.getElementById(`cnt-${lvl}`).textContent = fmt(cnt);
      document.getElementById(`bar-${lvl}`).style.width  = (cnt / max * 100) + '%';
    }

    // Queue
    setVal('q-total',   fmt(queue.total_queued));
    setVal('q-pending', fmt(queue.pending));
    setVal('q-alerted', fmt(queue.alerted));
    setVal('alerts-total', `${fmt(data.alerts.total_alerts)} total alert rows written`);

    // Recipients
    setVal('rec-count', fmt(data.recipients));

    // Sparkline
    drawSparkline(data.recent);

  } catch (e) {
    document.getElementById('last-updated').textContent = 'connection error';
    document.getElementById('pulse').className = 'pulse stale';
  }
}

function setVal(id, val) {
  const el = document.getElementById(id);
  if (!el) return;
  if (el.textContent !== val) {
    el.textContent = val;
    el.classList.remove('flash');
    void el.offsetWidth;
    el.classList.add('flash');
  }
}

// ── Sparkline ─────────────────────────────────────────────────────────────────
function drawSparkline(rows) {
  const canvas = document.getElementById('sparkline');
  const ctx    = canvas.getContext('2d');
  const dpr    = window.devicePixelRatio || 1;

  canvas.width  = canvas.offsetWidth  * dpr;
  canvas.height = canvas.offsetHeight * dpr;
  ctx.scale(dpr, dpr);

  const W = canvas.offsetWidth;
  const H = canvas.offsetHeight;

  ctx.clearRect(0, 0, W, H);

  if (!rows || rows.length === 0) {
    ctx.fillStyle = '#55556a';
    ctx.font = '12px JetBrains Mono';
    ctx.textAlign = 'center';
    ctx.fillText('no data in last 60s', W / 2, H / 2);
    return;
  }

  // Bucket by second, sum all levels
  const buckets = {};
  for (const r of rows) {
    const key = r.ts;
    buckets[key] = (buckets[key] || 0) + +r.cnt;
  }

  const vals  = Object.values(buckets);
  const maxV  = Math.max(...vals, 1);
  const steps = vals.length;
  const xStep = W / Math.max(steps - 1, 1);

  // Gradient fill
  const grad = ctx.createLinearGradient(0, 0, 0, H);
  grad.addColorStop(0, 'rgba(124,106,247,0.4)');
  grad.addColorStop(1, 'rgba(124,106,247,0)');

  ctx.beginPath();
  vals.forEach((v, i) => {
    const x = i * xStep;
    const y = H - (v / maxV) * (H - 12) - 4;
    i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y);
  });
  // close fill
  ctx.lineTo((steps - 1) * xStep, H);
  ctx.lineTo(0, H);
  ctx.closePath();
  ctx.fillStyle = grad;
  ctx.fill();

  // Line
  ctx.beginPath();
  vals.forEach((v, i) => {
    const x = i * xStep;
    const y = H - (v / maxV) * (H - 12) - 4;
    i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y);
  });
  ctx.strokeStyle = '#7c6af7';
  ctx.lineWidth   = 2;
  ctx.lineJoin    = 'round';
  ctx.stroke();

  // Peak label
  const peakIdx = vals.indexOf(Math.max(...vals));
  const px = peakIdx * xStep;
  const py = H - (vals[peakIdx] / maxV) * (H - 12) - 4;
  ctx.beginPath();
  ctx.arc(px, py, 3, 0, Math.PI * 2);
  ctx.fillStyle = '#7c6af7';
  ctx.fill();
  ctx.fillStyle   = '#e2e2f0';
  ctx.font        = '10px JetBrains Mono';
  ctx.textAlign   = 'center';
  ctx.fillText(fmt(vals[peakIdx]) + '/s', px, py - 8);
}

// Poll every 2 seconds
fetchMetrics();
setInterval(fetchMetrics, 2000);
</script>
</body>
</html>
"""

@app.get("/", response_class=HTMLResponse)
def index():
    return HTML


# ── Entry point ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("dashboard:app", host="0.0.0.0", port=8000, reload=False)