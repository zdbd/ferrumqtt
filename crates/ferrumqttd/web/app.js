(() => {
  "use strict";

  const MAX_SAMPLES = 60;

  const state = {
    activeTab: "overview",
    refreshMs: 2000,
    timerId: null,
    fetching: false,

    stats: null,
    listeners: null,
    clients: [],
    subscriptions: [],
    retained: [],
    rawMetrics: "",
    healthOk: null,
    readyOk: null,

    clientFilter: "all",
    subFilter: "all",
    hideSys: true,

    prevSample: null, // { ts, pubTotal, delTotal }
    series: [], // [{ label, inRate, outRate }]
    hoverIndex: -1,

    publishHistory: [],
    modalPayloadRaw: "",
  };

  const PRESETS = {
    temp: {
      topic: "sensors/lobby/temperature",
      qos: 1,
      retain: true,
      expiry: "",
      contentType: "application/json",
      payload: JSON.stringify({ sensor: "lobby-01", temperature: 24.6, humidity: 51, unit: "C" }, null, 2),
    },
    gateway: {
      topic: "devices/gateway-01/status",
      qos: 1,
      retain: true,
      expiry: "",
      contentType: "application/json",
      payload: JSON.stringify({ online: true, firmware: "1.4.2", uptime_secs: 8420 }, null, 2),
    },
    job: {
      topic: "jobs/image-resize",
      qos: 1,
      retain: false,
      expiry: "300",
      contentType: "application/json",
      payload: JSON.stringify({ job_id: "job-1042", action: "thumbnail", width: 320 }, null, 2),
    },
  };

  const $ = (id) => document.getElementById(id);

  function escapeHtml(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function formatBytes(bytes) {
    if (!Number.isFinite(bytes) || bytes < 0) return "0 B";
    if (bytes < 1024) return `${bytes} B`;
    const units = ["KB", "MB", "GB", "TB"];
    let val = bytes;
    let idx = -1;
    do {
      val /= 1024;
      idx += 1;
    } while (val >= 1024 && idx < units.length - 1);
    return `${val.toFixed(val >= 10 ? 1 : 2)} ${units[idx]}`;
  }

  function formatUptime(secs) {
    const s = Math.max(0, Math.floor(Number(secs) || 0));
    if (s < 60) return `${s}s`;
    const d = Math.floor(s / 86400);
    const h = Math.floor((s % 86400) / 3600);
    const m = Math.floor((s % 3600) / 60);
    const rem = s % 60;
    if (d > 0) return `${d}d ${h}h ${m}m`;
    if (h > 0) return `${h}h ${m}m ${rem}s`;
    return `${m}m ${rem}s`;
  }

  function formatTime(unixMs) {
    if (!unixMs) return "—";
    const d = new Date(unixMs);
    if (Number.isNaN(d.getTime())) return "—";
    return d.toLocaleTimeString("zh-CN", { hour12: false });
  }

  function encodeTopicPath(topic) {
    return topic.split("/").map(encodeURIComponent).join("/");
  }

  function toast(message, kind = "info") {
    const root = $("toast-root");
    if (!root) return;
    const el = document.createElement("div");
    el.className = `toast ${kind}`;
    const dot = document.createElement("span");
    dot.className = "toast-dot";
    const txt = document.createElement("span");
    txt.textContent = message;
    el.append(dot, txt);
    root.appendChild(el);
    window.setTimeout(() => {
      el.style.opacity = "0";
      el.style.transition = "opacity 0.2s ease";
      window.setTimeout(() => el.remove(), 220);
    }, 3200);
  }

  async function fetchJson(url, options = {}) {
    const res = await fetch(url, options);
    const text = await res.text();
    let data = null;
    try {
      data = text ? JSON.parse(text) : null;
    } catch {
      data = null;
    }
    if (!res.ok) {
      const msg = (data && data.error) || `HTTP ${res.status}`;
      throw new Error(msg);
    }
    return data;
  }

  async function refreshAll(manual = false) {
    if (state.fetching) return;
    state.fetching = true;
    try {
      const [stats, listeners, clients, subs, retained] = await Promise.all([
        fetchJson("/api/v1/stats"),
        fetchJson("/api/v1/listeners"),
        fetchJson("/api/v1/clients"),
        fetchJson("/api/v1/subscriptions"),
        fetchJson("/api/v1/retained"),
      ]);

      state.stats = stats;
      state.listeners = listeners;
      state.clients = Array.isArray(clients) ? clients : [];
      state.subscriptions = Array.isArray(subs) ? subs : [];
      state.retained = Array.isArray(retained) ? retained : [];

      recordThroughputSample(stats.metrics);
      renderHeader(stats, true);
      renderOverview();
      renderClients();
      renderSubscriptions();
      renderRetained();

      if (state.activeTab === "metrics" || manual) {
        await refreshMetrics();
      }
      if (manual) {
        toast("数据已刷新", "success");
      }
    } catch (err) {
      renderHeader(state.stats, false);
      if (manual) {
        toast(`刷新失败: ${err.message}`, "error");
      }
    } finally {
      state.fetching = false;
    }
  }

  async function refreshMetrics() {
    try {
      const [hRes, rRes, mRes] = await Promise.all([
        fetch("/healthz"),
        fetch("/readyz"),
        fetch("/metrics"),
      ]);
      state.healthOk = hRes.ok;
      state.readyOk = rRes.ok;
      if (mRes.ok) {
        state.rawMetrics = await mRes.text();
      }
      renderMetrics();
    } catch {
      state.healthOk = false;
      state.readyOk = false;
      renderMetrics();
    }
  }

  function recordThroughputSample(metrics) {
    const now = performance.now();
    const pubTotal = metrics.messages_published_total || 0;
    const delTotal = metrics.messages_delivered_total || 0;
    let inRate = 0;
    let outRate = 0;

    if (state.prevSample) {
      const dt = Math.max(0.05, (now - state.prevSample.ts) / 1000);
      inRate = Math.max(0, (pubTotal - state.prevSample.pubTotal) / dt);
      outRate = Math.max(0, (delTotal - state.prevSample.delTotal) / dt);
    }

    state.prevSample = { ts: now, pubTotal, delTotal };
    const label = new Date().toLocaleTimeString("zh-CN", { hour12: false });
    state.series.push({ label, inRate, outRate });
    if (state.series.length > MAX_SAMPLES) {
      state.series.shift();
    }
  }

  function renderHeader(stats, reachable) {
    const statusPill = $("status-pill");
    const statusText = $("status-text");
    statusPill.classList.remove("is-draining", "is-offline");

    if (!reachable) {
      statusPill.classList.add("is-offline");
      statusText.textContent = "连接断开";
      return;
    }

    if (stats.draining) {
      statusPill.classList.add("is-draining");
      statusText.textContent = "排空中";
    } else {
      statusText.textContent = "运行正常";
    }

    $("node-name-badge").textContent = stats.node_name || "ferrumqtt";
    const engine = (stats.storage_engine || "wal").toUpperCase();
    $("version-engine-pill").textContent = `v${stats.version || "0.1.0"} · ${engine}`;

    $("badge-clients").textContent = String(stats.metrics.connections_active ?? 0);
    $("badge-subs").textContent = String(stats.metrics.subscriptions_count ?? 0);
    const nonSysRetained = state.retained.filter((r) => !r.topic.startsWith("$SYS/")).length;
    $("badge-retained").textContent = String(state.hideSys ? nonSysRetained : state.retained.length);
  }

  function renderOverview() {
    if (!state.stats) return;
    const m = state.stats.metrics;

    $("kpi-online").textContent = String(m.connections_active ?? 0);
    $("kpi-online-sub").textContent = `累计接入 ${m.connections_total ?? 0}`;

    $("kpi-subs").textContent = String(m.subscriptions_count ?? 0);
    $("kpi-subs-sub").textContent = `持久会话 ${m.sessions_persistent ?? 0}`;

    const last = state.series[state.series.length - 1] || { inRate: 0, outRate: 0 };
    const totalRate = last.inRate + last.outRate;
    $("kpi-throughput").textContent = `${totalRate < 10 ? totalRate.toFixed(1) : Math.round(totalRate)} msg/s`;
    $("kpi-throughput-sub").textContent = `累计入站 ${m.messages_published_total ?? 0} / 累计投递 ${m.messages_delivered_total ?? 0}`;

    $("kpi-traffic").textContent = `${formatBytes(m.bytes_received_total ?? 0)} / ${formatBytes(m.bytes_sent_total ?? 0)}`;
    $("kpi-traffic-sub").textContent = `保留消息 ${m.retained_messages_count ?? 0} · 丢弃 ${m.messages_dropped_total ?? 0}`;

    // Listeners
    const l = state.listeners || {};
    const rows = [
      { label: "TCP", value: l.tcp },
      { label: "TLS / mTLS", value: l.tls },
      { label: "WebSocket", value: l.ws },
      { label: "HTTP Admin", value: l.admin },
    ];
    $("listeners-list").innerHTML = rows
      .map((item) => {
        const badge = item.value
          ? `<span class="info-row-val mono">${escapeHtml(item.value)}</span>`
          : `<span class="badge badge-slate">未启用</span>`;
        return `<div class="info-row"><span class="info-row-label">${escapeHtml(item.label)}</span>${badge}</div>`;
      })
      .join("");

    $("info-uptime").textContent = formatUptime(m.uptime_secs);
    $("info-anon").textContent = state.stats.allow_anonymous ? "允许匿名" : "需认证";
    $("info-users-acl").textContent = `${state.stats.users_count ?? 0} / ${state.stats.acl_rules_count ?? 0}`;
    $("info-security-drops").textContent = `${m.auth_failures_total ?? 0} / ${m.acl_denials_total ?? 0}`;

    // Chart stats strip
    let peak = 0;
    for (const pt of state.series) {
      peak = Math.max(peak, pt.inRate, pt.outRate);
    }
    $("chart-in-now").textContent = last.inRate.toFixed(1);
    $("chart-out-now").textContent = last.outRate.toFixed(1);
    $("chart-peak").textContent = peak.toFixed(1);

    drawChart();
  }

  function drawChart() {
    const canvas = $("throughput-canvas");
    if (!canvas) return;
    const rect = canvas.parentElement.getBoundingClientRect();
    const width = Math.max(200, rect.width);
    const height = Math.max(180, rect.height);
    const dpr = window.devicePixelRatio || 1;

    if (canvas.width !== Math.round(width * dpr) || canvas.height !== Math.round(height * dpr)) {
      canvas.width = Math.round(width * dpr);
      canvas.height = Math.round(height * dpr);
    }
    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, width, height);

    const pad = { top: 14, right: 16, bottom: 26, left: 46 };
    const plotW = width - pad.left - pad.right;
    const plotH = height - pad.top - pad.bottom;

    const samples = state.series;
    let maxVal = 4;
    for (const s of samples) {
      maxVal = Math.max(maxVal, s.inRate, s.outRate);
    }
    maxVal = Math.ceil(maxVal * 1.2);

    // Gridlines
    ctx.font = '11px "JetBrains Mono", monospace';
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    const steps = 4;
    for (let i = 0; i <= steps; i += 1) {
      const y = pad.top + (plotH * i) / steps;
      const val = maxVal * (1 - i / steps);
      ctx.strokeStyle = i === steps ? "#c8d4e2" : "#e8eef5";
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(pad.left, y);
      ctx.lineTo(pad.left + plotW, y);
      ctx.stroke();

      ctx.fillStyle = "#76889e";
      ctx.fillText(val >= 10 ? String(Math.round(val)) : val.toFixed(1), pad.left - 8, y);
    }

    if (samples.length === 0) return;

    const xAt = (idx) => {
      if (samples.length === 1) return pad.left + plotW;
      return pad.left + (idx / Math.max(1, MAX_SAMPLES - 1)) * plotW + ((MAX_SAMPLES - samples.length) / Math.max(1, MAX_SAMPLES - 1)) * plotW;
    };
    const yAt = (val) => pad.top + plotH - (Math.min(maxVal, Math.max(0, val)) / maxVal) * plotH;

    // Helper for smooth area + line
    function drawSeries(key, strokeColor, fillColor) {
      ctx.beginPath();
      samples.forEach((pt, idx) => {
        const x = xAt(idx);
        const y = yAt(pt[key]);
        if (idx === 0) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      });
      ctx.strokeStyle = strokeColor;
      ctx.lineWidth = 2.2;
      ctx.lineJoin = "round";
      ctx.lineCap = "round";
      ctx.stroke();

      // Subtle fill under curve
      if (samples.length > 1) {
        const lastX = xAt(samples.length - 1);
        const firstX = xAt(0);
        ctx.lineTo(lastX, pad.top + plotH);
        ctx.lineTo(firstX, pad.top + plotH);
        ctx.closePath();
        ctx.fillStyle = fillColor;
        ctx.fill();
      }
    }

    drawSeries("inRate", "#0977e6", "rgba(9, 119, 230, 0.08)");
    drawSeries("outRate", "#19a37a", "rgba(25, 163, 122, 0.08)");

    // X-axis first/last timestamps
    ctx.fillStyle = "#76889e";
    ctx.textBaseline = "top";
    ctx.textAlign = "left";
    ctx.fillText(samples[0].label, pad.left, pad.top + plotH + 8);
    ctx.textAlign = "right";
    ctx.fillText(samples[samples.length - 1].label, pad.left + plotW, pad.top + plotH + 8);

    // Hover crosshair
    const tooltip = $("chart-tooltip");
    if (state.hoverIndex >= 0 && state.hoverIndex < samples.length) {
      const pt = samples[state.hoverIndex];
      const hx = xAt(state.hoverIndex);
      ctx.strokeStyle = "#9fb2c7";
      ctx.setLineDash([4, 3]);
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(hx, pad.top);
      ctx.lineTo(hx, pad.top + plotH);
      ctx.stroke();
      ctx.setLineDash([]);

      for (const [key, color] of [
        ["inRate", "#0977e6"],
        ["outRate", "#19a37a"],
      ]) {
        ctx.beginPath();
        ctx.arc(hx, yAt(pt[key]), 4, 0, Math.PI * 2);
        ctx.fillStyle = "#ffffff";
        ctx.fill();
        ctx.lineWidth = 2;
        ctx.strokeStyle = color;
        ctx.stroke();
      }

      tooltip.hidden = false;
      tooltip.style.left = `${Math.max(85, Math.min(width - 85, hx))}px`;
      tooltip.style.top = `${Math.max(48, Math.min(yAt(pt.inRate), yAt(pt.outRate)))}px`;
      tooltip.innerHTML = `<div style="font-weight:700;margin-bottom:2px;">${escapeHtml(pt.label)}</div><div style="color:#065bb2;">入站: ${pt.inRate.toFixed(1)} msg/s</div><div style="color:#0f7657;">出站: ${pt.outRate.toFixed(1)} msg/s</div>`;
    } else {
      tooltip.hidden = true;
    }
  }

  function renderClients() {
    const query = ($("clients-search").value || "").trim().toLowerCase();
    const filtered = state.clients.filter((c) => {
      if (state.clientFilter === "online" && !c.connected) return false;
      if (state.clientFilter === "offline" && c.connected) return false;
      if (!query) return true;
      return (
        (c.client_id || "").toLowerCase().includes(query) ||
        (c.username || "").toLowerCase().includes(query) ||
        (c.peer_addr || "").toLowerCase().includes(query)
      );
    });

    $("clients-summary").textContent = `共 ${filtered.length} 项（总计 ${state.clients.length}）`;
    const tbody = $("clients-tbody");
    const empty = $("clients-empty");

    if (filtered.length === 0) {
      tbody.innerHTML = "";
      empty.hidden = false;
      return;
    }
    empty.hidden = true;

    tbody.innerHTML = filtered
      .map((c) => {
        const statusBadge = c.connected
          ? `<span class="badge badge-mint">在线</span>`
          : `<span class="badge badge-amber">离线持久</span>`;
        const proto = c.protocol_version === 5 ? "MQTT 5.0" : "MQTT 3.1.1";
        const transport = c.transport ? c.transport.toUpperCase() : "—";
        const timeText = c.connected
          ? formatTime(c.connected_at_unix_ms)
          : `离线 ${formatTime(c.disconnected_at_unix_ms)}`;
        const encodedId = escapeHtml(c.client_id);
        const actions = c.connected
          ? `<div class="actions-cell">
               <button type="button" class="btn btn-secondary btn-sm" data-kick-id="${encodedId}" data-clean="false">断开</button>
               <button type="button" class="btn btn-danger-soft" data-kick-id="${encodedId}" data-clean="true">清理会话</button>
             </div>`
          : `<div class="actions-cell">
               <button type="button" class="btn btn-danger-soft" data-kick-id="${encodedId}" data-clean="true">清理会话</button>
             </div>`;
        return `<tr>
          <td class="mono" style="font-weight:600;">${encodedId}</td>
          <td>${statusBadge}</td>
          <td><span class="badge badge-blue">${proto}</span></td>
          <td><span class="badge badge-slate">${escapeHtml(transport)}</span></td>
          <td class="mono">${escapeHtml(c.username || "匿名")}</td>
          <td class="mono">${escapeHtml(c.peer_addr || "—")}</td>
          <td class="tabular">${c.subscriptions_count ?? 0}</td>
          <td class="tabular">${c.queued_messages ?? 0}</td>
          <td class="tabular" style="color:var(--text-secondary);">${escapeHtml(timeText)}</td>
          <td>${actions}</td>
        </tr>`;
      })
      .join("");
  }

  function formatFilterHtml(filter) {
    if (filter.startsWith("$share/")) {
      const rest = filter.slice("$share/".length);
      const slashIdx = rest.indexOf("/");
      if (slashIdx > 0) {
        const group = rest.slice(0, slashIdx);
        const inner = rest.slice(slashIdx + 1);
        return `<span class="topic-chip-share">$share/${escapeHtml(group)}</span>/${highlightWildcards(inner)}`;
      }
    }
    return highlightWildcards(filter);
  }

  function highlightWildcards(str) {
    return escapeHtml(str)
      .split("/")
      .map((seg) => {
        if (seg === "+" || seg === "#") {
          return `<span class="topic-chip-wild">${seg}</span>`;
        }
        return seg;
      })
      .join("/");
  }

  function renderSubscriptions() {
    const query = ($("subs-search").value || "").trim().toLowerCase();
    const filtered = state.subscriptions.filter((s) => {
      const isShared = Boolean(s.shared_group);
      if (state.subFilter === "direct" && isShared) return false;
      if (state.subFilter === "shared" && !isShared) return false;
      if (!query) return true;
      return (
        (s.filter || "").toLowerCase().includes(query) ||
        (s.client_id || "").toLowerCase().includes(query) ||
        (s.shared_group || "").toLowerCase().includes(query)
      );
    });

    $("subs-summary").textContent = `共 ${filtered.length} 条（总计 ${state.subscriptions.length}）`;
    const tbody = $("subs-tbody");
    const empty = $("subs-empty");

    if (filtered.length === 0) {
      tbody.innerHTML = "";
      empty.hidden = false;
      return;
    }
    empty.hidden = true;

    tbody.innerHTML = filtered
      .map((s) => {
        const opts = [];
        if (s.no_local) opts.push(`<span class="badge badge-slate">No Local</span>`);
        if (s.retain_as_published) opts.push(`<span class="badge badge-slate">RAP</span>`);
        opts.push(`<span class="badge badge-slate">RH=${s.retain_handling ?? 0}</span>`);
        if (s.subscription_id != null) {
          opts.push(`<span class="badge badge-blue">SubID=${s.subscription_id}</span>`);
        }
        const qosBadge =
          s.max_qos === 2
            ? "badge-blue"
            : s.max_qos === 1
            ? "badge-mint"
            : "badge-slate";
        return `<tr>
          <td class="mono">${formatFilterHtml(s.filter)}</td>
          <td class="mono">${escapeHtml(s.client_id)}</td>
          <td>${s.shared_group ? `<span class="badge badge-amber">${escapeHtml(s.shared_group)}</span>` : "—"}</td>
          <td><span class="badge ${qosBadge}">QoS ${s.max_qos}</span></td>
          <td><div class="actions-cell" style="flex-wrap:wrap;">${opts.join("")}</div></td>
        </tr>`;
      })
      .join("");
  }

  function renderRetained() {
    const sysCount = state.retained.filter((r) => r.topic.startsWith("$SYS/")).length;
    $("sys-hidden-count").textContent = String(sysCount);

    const query = ($("retained-search").value || "").trim().toLowerCase();
    const filtered = state.retained.filter((r) => {
      if (state.hideSys && r.topic.startsWith("$SYS/")) return false;
      if (!query) return true;
      return (
        r.topic.toLowerCase().includes(query) ||
        (r.payload_preview || "").toLowerCase().includes(query)
      );
    });

    const tbody = $("retained-tbody");
    const empty = $("retained-empty");

    if (filtered.length === 0) {
      tbody.innerHTML = "";
      empty.hidden = false;
      return;
    }
    empty.hidden = true;

    tbody.innerHTML = filtered
      .map((r, idx) => {
        const expText =
          r.remaining_expiry_secs == null ? "不过期" : `${r.remaining_expiry_secs}s`;
        const preview = r.payload_preview || "(空)";
        const typeTag = r.is_utf8 ? "" : `<span class="badge badge-slate" style="margin-right:4px;">HEX</span>`;
        return `<tr>
          <td class="mono" style="font-weight:600;">${escapeHtml(r.topic)}</td>
          <td>${typeTag}<button type="button" class="payload-btn" data-retained-topic="${escapeHtml(r.topic)}" data-idx="${idx}">${escapeHtml(preview)}</button></td>
          <td class="tabular">${formatBytes(r.payload_len)}</td>
          <td><span class="badge badge-blue">QoS ${r.qos}</span></td>
          <td class="tabular">${expText}</td>
          <td class="tabular" style="color:var(--text-secondary);">${formatTime(r.stored_at_unix_ms)}</td>
          <td><button type="button" class="btn btn-danger-soft" data-delete-topic="${escapeHtml(r.topic)}">清除</button></td>
        </tr>`;
      })
      .join("");
  }

  function renderMetrics() {
    const hz = $("probe-healthz");
    const rz = $("probe-readyz");
    if (state.healthOk === true) {
      hz.className = "badge badge-mint";
      hz.textContent = "/healthz: OK";
    } else if (state.healthOk === false) {
      hz.className = "badge badge-coral";
      hz.textContent = "/healthz: 异常";
    }
    if (state.readyOk === true) {
      rz.className = "badge badge-mint";
      rz.textContent = "/readyz: 就绪";
    } else if (state.readyOk === false) {
      rz.className = "badge badge-amber";
      rz.textContent = "/readyz: 未就绪";
    }

    const q = ($("metrics-filter").value || "").trim().toLowerCase();
    const lines = (state.rawMetrics || "").split("\n");
    const shown = q ? lines.filter((ln) => ln.toLowerCase().includes(q)) : lines;
    $("metrics-output").textContent = shown.join("\n") || "（无匹配指标行）";
  }

  function renderPublishHistory() {
    const box = $("publish-history");
    if (state.publishHistory.length === 0) {
      box.innerHTML = `<div class="empty-state">尚未发送任何调试消息</div>`;
      return;
    }
    box.innerHTML = state.publishHistory
      .map(
        (item, idx) => `<div class="history-item">
          <div class="history-top">
            <span class="mono" style="font-weight:600;word-break:break-all;">${escapeHtml(item.topic)}</span>
            <button type="button" class="btn btn-secondary btn-sm" data-resend-idx="${idx}">再次发送</button>
          </div>
          <div class="history-meta tabular">
            <span>${escapeHtml(item.time)}</span>
            <span class="badge badge-blue">QoS ${item.qos}</span>
            ${item.retain ? `<span class="badge badge-amber">Retain</span>` : ""}
            ${item.expiry ? `<span class="badge badge-slate">TTL ${escapeHtml(item.expiry)}s</span>` : ""}
          </div>
          <div class="history-payload">${escapeHtml(item.payload || "(空载荷)")}</div>
        </div>`
      )
      .join("");
  }

  function openPayloadModal(topic) {
    const item = state.retained.find((r) => r.topic === topic);
    if (!item) return;

    let display = item.payload_preview || "";
    if (item.is_utf8) {
      try {
        const parsed = JSON.parse(display);
        display = JSON.stringify(parsed, null, 2);
      } catch {
        // Keep raw UTF-8 text as-is.
      }
    }
    state.modalPayloadRaw = display;

    $("modal-title").textContent = item.topic;
    $("modal-meta").innerHTML = [
      `<span class="badge badge-blue">QoS ${item.qos}</span>`,
      `<span class="badge badge-slate">${formatBytes(item.payload_len)}</span>`,
      `<span class="badge badge-slate">${item.is_utf8 ? "UTF-8" : "Binary HEX"}</span>`,
      item.content_type ? `<span class="badge badge-mint">${escapeHtml(item.content_type)}</span>` : "",
      item.remaining_expiry_secs != null
        ? `<span class="badge badge-amber">剩余 ${item.remaining_expiry_secs}s</span>`
        : `<span class="badge badge-slate">不过期</span>`,
    ].join("");
    $("modal-payload-pre").textContent = display || "(空载荷)";
    $("payload-modal").hidden = false;
  }

  function closePayloadModal() {
    $("payload-modal").hidden = true;
  }

  function switchTab(tab) {
    state.activeTab = tab;
    document.querySelectorAll(".tab-btn").forEach((btn) => {
      btn.classList.toggle("is-active", btn.dataset.tab === tab);
    });
    document.querySelectorAll(".tab-panel").forEach((panel) => {
      panel.classList.toggle("is-active", panel.id === `panel-${tab}`);
    });
    if (tab === "overview") {
      requestAnimationFrame(drawChart);
    } else if (tab === "metrics") {
      refreshMetrics();
    }
  }

  function resetRefreshTimer() {
    if (state.timerId !== null) {
      clearInterval(state.timerId);
      state.timerId = null;
    }
    if (state.refreshMs > 0) {
      state.timerId = window.setInterval(() => refreshAll(false), state.refreshMs);
    }
  }

  async function publishPayload(entry) {
    const body = {
      topic: entry.topic,
      payload: entry.payload,
      qos: Number(entry.qos),
      retain: Boolean(entry.retain),
      expiry_secs: entry.expiry ? Number(entry.expiry) : null,
      content_type: entry.contentType ? entry.contentType.trim() : null,
    };
    await fetchJson("/api/v1/publish", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    state.publishHistory.unshift({
      ...entry,
      time: new Date().toLocaleTimeString("zh-CN", { hour12: false }),
    });
    if (state.publishHistory.length > 20) state.publishHistory.pop();
    renderPublishHistory();
    toast(`已发布消息到 ${entry.topic}`, "success");
    await refreshAll(false);
  }

  function bindEvents() {
    // Tabs
    document.querySelectorAll(".tab-btn").forEach((btn) => {
      btn.addEventListener("click", () => switchTab(btn.dataset.tab));
    });

    // Refresh & Reload
    $("refresh-select").addEventListener("change", (e) => {
      state.refreshMs = Number(e.target.value);
      resetRefreshTimer();
    });
    $("btn-refresh").addEventListener("click", () => refreshAll(true));
    $("btn-reload").addEventListener("click", async () => {
      const btn = $("btn-reload");
      btn.disabled = true;
      try {
        const res = await fetchJson("/api/v1/reload", { method: "POST" });
        toast(res.message || "配置与 ACL 已热重载", "success");
        await refreshAll(false);
      } catch (err) {
        toast(`热重载失败: ${err.message}`, "error");
      } finally {
        btn.disabled = false;
      }
    });

    // Clients filters & actions
    $("clients-search").addEventListener("input", renderClients);
    document.querySelectorAll("[data-client-filter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.clientFilter = btn.dataset.clientFilter;
        document.querySelectorAll("[data-client-filter]").forEach((b) =>
          b.classList.toggle("is-active", b === btn)
        );
        renderClients();
      });
    });
    $("clients-tbody").addEventListener("click", async (e) => {
      const btn = e.target.closest("[data-kick-id]");
      if (!btn) return;
      const cid = btn.dataset.kickId;
      const clean = btn.dataset.clean === "true";
      btn.disabled = true;
      try {
        await fetchJson(`/api/v1/clients/${encodeURIComponent(cid)}?clean=${clean}`, {
          method: "DELETE",
        });
        toast(clean ? `已清理会话 ${cid}` : `已断开客户端 ${cid}`, "success");
        await refreshAll(false);
      } catch (err) {
        toast(`操作失败: ${err.message}`, "error");
        btn.disabled = false;
      }
    });

    // Subscriptions filters
    $("subs-search").addEventListener("input", renderSubscriptions);
    document.querySelectorAll("[data-sub-filter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.subFilter = btn.dataset.subFilter;
        document.querySelectorAll("[data-sub-filter]").forEach((b) =>
          b.classList.toggle("is-active", b === btn)
        );
        renderSubscriptions();
      });
    });

    // Retained filters & actions
    $("retained-search").addEventListener("input", renderRetained);
    $("toggle-hide-sys").addEventListener("change", (e) => {
      state.hideSys = e.target.checked;
      renderRetained();
      if (state.stats) renderHeader(state.stats, true);
    });
    $("btn-jump-publish").addEventListener("click", () => {
      $("pub-retain").checked = true;
      switchTab("publish");
      $("pub-topic").focus();
    });
    $("retained-tbody").addEventListener("click", async (e) => {
      const previewBtn = e.target.closest("[data-retained-topic]");
      if (previewBtn) {
        openPayloadModal(previewBtn.dataset.retainedTopic);
        return;
      }
      const delBtn = e.target.closest("[data-delete-topic]");
      if (!delBtn) return;
      const topic = delBtn.dataset.deleteTopic;
      delBtn.disabled = true;
      try {
        await fetchJson(`/api/v1/retained/${encodeTopicPath(topic)}`, {
          method: "DELETE",
        });
        toast(`已清除保留消息 ${topic}`, "success");
        await refreshAll(false);
      } catch (err) {
        toast(`清除失败: ${err.message}`, "error");
        delBtn.disabled = false;
      }
    });

    // Publish Workbench
    document.querySelectorAll("[data-preset]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const p = PRESETS[btn.dataset.preset];
        if (!p) return;
        $("pub-topic").value = p.topic;
        $("pub-retain").checked = p.retain;
        $("pub-expiry").value = p.expiry;
        $("pub-content-type").value = p.contentType;
        $("pub-payload").value = p.payload;
        const radio = document.querySelector(`input[name="pub-qos"][value="${p.qos}"]`);
        if (radio) radio.checked = true;
      });
    });
    $("btn-format-json").addEventListener("click", () => {
      const area = $("pub-payload");
      try {
        const parsed = JSON.parse(area.value);
        area.value = JSON.stringify(parsed, null, 2);
      } catch (err) {
        toast(`JSON 格式无效: ${err.message}`, "error");
      }
    });
    $("btn-pub-clear").addEventListener("click", () => {
      $("pub-topic").value = "";
      $("pub-payload").value = "";
      $("pub-expiry").value = "";
      $("pub-content-type").value = "";
      $("pub-retain").checked = false;
    });
    $("publish-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const topic = $("pub-topic").value.trim();
      if (!topic) {
        toast("请输入目标主题 (Topic)", "error");
        $("pub-topic").focus();
        return;
      }
      const qosEl = document.querySelector('input[name="pub-qos"]:checked');
      const entry = {
        topic,
        qos: qosEl ? Number(qosEl.value) : 0,
        retain: $("pub-retain").checked,
        expiry: $("pub-expiry").value.trim(),
        contentType: $("pub-content-type").value.trim(),
        payload: $("pub-payload").value,
      };
      const sendBtn = $("btn-pub-send");
      sendBtn.disabled = true;
      try {
        await publishPayload(entry);
      } catch (err) {
        toast(`发布失败: ${err.message}`, "error");
      } finally {
        sendBtn.disabled = false;
      }
    });
    $("publish-history").addEventListener("click", async (e) => {
      const btn = e.target.closest("[data-resend-idx]");
      if (!btn) return;
      const item = state.publishHistory[Number(btn.dataset.resendIdx)];
      if (!item) return;
      try {
        await publishPayload(item);
      } catch (err) {
        toast(`重发失败: ${err.message}`, "error");
      }
    });
    $("btn-clear-history").addEventListener("click", () => {
      state.publishHistory = [];
      renderPublishHistory();
    });

    // Metrics
    $("metrics-filter").addEventListener("input", renderMetrics);
    $("btn-copy-metrics").addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText($("metrics-output").textContent || "");
        toast("已复制指标文本", "success");
      } catch {
        toast("无法访问剪贴板", "error");
      }
    });

    // Modal
    $("btn-modal-close").addEventListener("click", closePayloadModal);
    $("btn-modal-done").addEventListener("click", closePayloadModal);
    $("payload-modal").addEventListener("click", (e) => {
      if (e.target === $("payload-modal")) closePayloadModal();
    });
    $("btn-modal-copy").addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(state.modalPayloadRaw);
        toast("已复制 Payload", "success");
      } catch {
        toast("无法访问剪贴板", "error");
      }
    });
    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape" && !$("payload-modal").hidden) {
        closePayloadModal();
      }
    });

    // Canvas hover tooltip & resize
    const canvas = $("throughput-canvas");
    canvas.addEventListener("mousemove", (e) => {
      if (state.series.length === 0) return;
      const rect = canvas.getBoundingClientRect();
      const x = e.clientX - rect.left;
      const padLeft = 46;
      const plotW = Math.max(1, rect.width - padLeft - 16);
      const offsetRatio = (MAX_SAMPLES - state.series.length) / Math.max(1, MAX_SAMPLES - 1);
      const ratio = (x - padLeft) / plotW - offsetRatio;
      const idx = Math.round(ratio * Math.max(1, MAX_SAMPLES - 1));
      if (idx >= 0 && idx < state.series.length) {
        state.hoverIndex = idx;
      } else {
        state.hoverIndex = -1;
      }
      drawChart();
    });
    canvas.addEventListener("mouseleave", () => {
      state.hoverIndex = -1;
      drawChart();
    });
    window.addEventListener("resize", () => {
      if (state.activeTab === "overview") drawChart();
    });
  }

  // Boot
  bindEvents();
  refreshAll(false);
  resetRefreshTimer();
})();
