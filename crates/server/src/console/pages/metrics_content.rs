// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Static HTML for the metrics dashboard.
//!
//! The HTML defines the dashboard layout (D15: control/data plane split). The
//! script `console/assets/metrics.js` draws the line charts (D13), the latency
//! drill-down (D14) and the availability chart (D16), and exports CSV and
//! JSON (D19).

/// Static HTML for the redesigned metrics dashboard.
pub(crate) const METRICS_HTML: &str = r##"<h1>Metrics</h1>
<div class="card">
<p class="con-note-mb">
Source: <span id="data-source">memory</span>.
</p>
<div class="con-window-bar">
  <strong class="con-fs-085">Window:</strong>
  <a href="#" class="window-link con-win-link con-win-link-on" data-window="Last5Minutes">5 min</a>
  <a href="#" class="window-link con-win-link" data-window="LastHour">1 hour</a>
  <a href="#" class="window-link con-win-link" data-window="LastDay">24 hours</a>
  <span class="con-custom-label">Custom:</span>
  <input type="datetime-local" id="custom-start" class="con-dt-input" aria-label="Start time">
  <span class="con-fs-085">to</span>
  <input type="datetime-local" id="custom-end" class="con-dt-input" aria-label="End time">
  <button id="custom-go" class="con-go-btn">Go</button>
</div>
<h2 class="con-plane-title">Data Plane</h2>
<div class="con-chart-grid">
  <div class="card" id="chart-latency">
    <div class="con-chart-head">
      <h2 class="con-chart-title">Request Latency (&#956;s)</h2>
      <div class="con-btn-row">
        <button class="btn btn-sm export-btn" data-chart="latency" data-format="csv" title="Export CSV">CSV</button>
        <button class="btn btn-sm export-btn" data-chart="latency" data-format="json" title="Export JSON">JSON</button>
      </div>
    </div>
    <div id="latency-ops" class="con-ops-row"></div>
    <div id="latency-legend" class="con-legend">
      <span><span class="con-c-blue">&#9644;</span> avg</span>
      <span><span class="con-c-lightblue">&#9644;</span> p50</span>
      <span><span class="con-c-orange">&#9644;</span> p99</span>
    </div>
    <canvas id="c-latency" height="200"></canvas>
  </div>
  <div class="card" id="chart-availability">
    <div class="con-chart-head">
      <h2 class="con-chart-title">Availability (%)</h2>
      <div class="con-btn-row">
        <button class="btn btn-sm export-btn" data-chart="availability" data-format="csv">CSV</button>
        <button class="btn btn-sm export-btn" data-chart="availability" data-format="json">JSON</button>
      </div>
    </div>
    <canvas id="c-availability" height="200"></canvas>
  </div>
  <div class="card" id="chart-rcu">
    <div class="con-chart-head">
      <h2 class="con-chart-title">Read Capacity Units</h2>
      <div class="con-btn-row">
        <button class="btn btn-sm export-btn" data-chart="rcu" data-format="csv">CSV</button>
        <button class="btn btn-sm export-btn" data-chart="rcu" data-format="json">JSON</button>
      </div>
    </div>
    <canvas id="c-rcu" height="200"></canvas>
  </div>
  <div class="card" id="chart-wcu">
    <div class="con-chart-head">
      <h2 class="con-chart-title">Write Capacity Units</h2>
      <div class="con-btn-row">
        <button class="btn btn-sm export-btn" data-chart="wcu" data-format="csv">CSV</button>
        <button class="btn btn-sm export-btn" data-chart="wcu" data-format="json">JSON</button>
      </div>
    </div>
    <canvas id="c-wcu" height="200"></canvas>
  </div>
</div>
<h2 class="con-plane-title-gap">Control Plane</h2>
<div class="con-chart-grid">
  <div class="card" id="chart-cp-latency">
    <div class="con-chart-head">
      <h2 class="con-chart-title">Control Plane Latency (&#956;s)</h2>
      <div class="con-btn-row">
        <button class="btn btn-sm export-btn" data-chart="cp-latency" data-format="csv">CSV</button>
        <button class="btn btn-sm export-btn" data-chart="cp-latency" data-format="json">JSON</button>
      </div>
    </div>
    <canvas id="c-cp-latency" height="200"></canvas>
  </div>
  <div class="card" id="chart-cp-errors">
    <div class="con-chart-head">
      <h2 class="con-chart-title">Control Plane Errors</h2>
      <div class="con-btn-row">
        <button class="btn btn-sm export-btn" data-chart="cp-errors" data-format="csv">CSV</button>
        <button class="btn btn-sm export-btn" data-chart="cp-errors" data-format="json">JSON</button>
      </div>
    </div>
    <canvas id="c-cp-errors" height="200"></canvas>
  </div>
</div>
<h2 class="con-mt-15">Latency Breakdown</h2>
<div class="card" id="latency-breakdown">
<p class="con-note-mb">
Per-operation average latency by request phase. Segments sum to total.
</p>
<div id="segment-bars"></div>
</div>
<h2 class="con-mt-15">Raw Metrics</h2>
<table id="metrics-table">
<thead><tr><th>Metric</th><th>Account</th><th>Table</th><th>Operation</th><th>Plane</th><th>Sum</th><th>Count</th><th>Min</th><th>Max</th></tr></thead>
<tbody id="metrics-body"></tbody>
</table>
</div>"##;
