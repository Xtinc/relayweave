"use strict";
const UNSET = 0xFFFFFFFF;
const POLL_MS = 2000;
const HISTORY_HIGH_WATER = 2500;
const HISTORY_COMPACT_TO = 2000;
const $ = (id) => document.getElementById(id);

function fmtUs(us) {
  if (us === undefined || us === null || us === UNSET) return "—";
  return us < 1000 ? Math.round(us) + " µs" : (us / 1000).toFixed(1) + " ms";
}
function fmtUsAxis(us) {
  if (us === undefined || us === null || us === UNSET) return "—";
  if (us === 0) return "0";
  if (us < 1000) return Math.round(us) + " µs";
  return Number((us / 1000).toFixed(1)) + " ms";
}
function fmtBps(bytesPerSecond, compact = false) {
  const bits = Math.max(0, bytesPerSecond || 0) * 8;
  for (const [unit, scale] of [["Tb/s", 1e12], ["Gb/s", 1e9], ["Mb/s", 1e6], ["Kb/s", 1e3]]) {
    if (bits >= scale) {
      const value = bits / scale;
      return (compact ? Number(value.toFixed(value >= 100 ? 0 : 1)) : value.toFixed(2)) + " " + unit;
    }
  }
  return Math.round(bits) + " b/s";
}
const fmtBpsCompact = (rate) => fmtBps(rate, true);
function fmtBytes(n) {
  if (n === undefined || n === null) return "—";
  const units = [["TiB", 2 ** 40], ["GiB", 2 ** 30], ["MiB", 2 ** 20], ["KiB", 2 ** 10]];
  for (const [label, scale] of units) {
    if (n >= scale) return (n / scale).toFixed(2) + " " + label;
  }
  return n + " B";
}
function fmtUptime(s) {
  if (s === null || s === undefined || s < 0) return "—";
  s = Math.floor(s);
  const d = Math.floor(s / 86400), h = Math.floor((s % 86400) / 3600), m = Math.floor((s % 3600) / 60), x = s % 60;
  if (d) return d + "d " + h + "h";
  if (h) return h + "h " + m + "m";
  if (m) return m + "m " + x + "s";
  return x + "s";
}
function fmtAge(s) {
  if (s === null || s === undefined) return "—";
  s = Math.max(0, Math.round(s));
  const d = Math.floor(s / 86400), h = Math.floor((s % 86400) / 3600), m = Math.floor((s % 3600) / 60);
  if (d) return d + "d " + h + "h ago";
  if (h) return h + "h " + m + "m ago";
  if (m) return m + "m ago";
  return s + "s ago";
}
function _pad2(n) { return n < 10 ? "0" + n : "" + n; }
function fmtAxisDate(timestamp) { const d = new Date(timestamp * 1000); return _pad2(d.getMonth() + 1) + "-" + _pad2(d.getDate()); }
function fmtAxisTime(timestamp) { const d = new Date(timestamp * 1000); return _pad2(d.getHours()) + ":" + _pad2(d.getMinutes()) + ":" + _pad2(d.getSeconds()); }
function fmtChartTime(timestamp) {
  const d = new Date(timestamp * 1000);
  return _pad2(d.getMonth() + 1) + "-" + _pad2(d.getDate()) + " " + _pad2(d.getHours()) + ":" + _pad2(d.getMinutes()) + ":" + _pad2(d.getSeconds());
}
function escapeText(s) { const d = document.createElement("div"); d.textContent = String(s); return d.innerHTML; }
function escapeAttribute(s) { return escapeText(s).replaceAll('"', "&quot;").replaceAll("'", "&#39;"); }

const lastMarkup = new WeakMap();
function updateMarkup(element, html) {
  if (lastMarkup.get(element) === html) return false;
  element.innerHTML = html;
  lastMarkup.set(element, html);
  return true;
}

/* Theme persistence & dynamic icon */
function syncThemeButton() {
  const btn = $("theme");
  const iconMap = {light: "#icon-sun", dark: "#icon-moon", auto: "#icon-theme"};
  btn.title = "Theme: " + theme + " (click to switch)";
  btn.setAttribute("aria-label", "Theme: " + theme + ". Switch theme");
  btn.querySelector("use").setAttribute("href", iconMap[theme] || "#icon-sun");
}
syncThemeButton();
$("theme").addEventListener("click", () => {
  theme = themes[(themes.indexOf(theme) + 1) % themes.length];
  try { localStorage.setItem(THEME_STORAGE_KEY, theme); } catch (_) {}
  syncColorScheme();
  syncThemeButton();
});

/* History presets and view windows */
const MAX_HISTORY_SECONDS = 7 * 24 * 60 * 60;
const RANGE_PRESETS = [
  {label: "1m", secs: 60},
  {label: "1h", secs: 3600},
  {label: "1d", secs: 86400},
  {label: "7d", secs: MAX_HISTORY_SECONDS},
];
const chartRanges = {"chart-queue": 60, "chart-bandwidth": 60};
const chartViews = {"chart-queue": null, "chart-bandwidth": null};
let chartDragging = null;
function chartDomain(cid, now) {
  return chartViews[cid] || {start: now - chartRanges[cid], end: now};
}
function syncRangeControls(cid) {
  const group = document.querySelector(`.range-segmented[data-chart="${cid}"]`);
  const zoomed = chartViews[cid] !== null;
  if (group) {
    group.querySelectorAll("button").forEach((button) => {
      button.setAttribute("aria-pressed", String(!zoomed && Number(button.dataset.secs) === chartRanges[cid]));
    });
  }
  const reset = document.querySelector(`[data-reset-chart="${cid}"]`);
  if (reset) reset.hidden = !zoomed;
}
function resetChart(cid, range = chartRanges[cid]) {
  const changed = chartViews[cid] !== null || range !== chartRanges[cid];
  chartRanges[cid] = range;
  chartViews[cid] = null;
  syncRangeControls(cid);
  if (changed) resetHistoryAndPoll();
  else if (currentData) renderCharts(currentData);
}
function setChartView(cid, start, end) {
  const now = Number(currentData?.now) || Date.now() / 1000;
  start = Math.max(now - MAX_HISTORY_SECONDS, start);
  end = Math.min(now, end);
  if (end - start < 1) return;
  chartViews[cid] = {start, end};
  syncRangeControls(cid);
  resetHistoryAndPoll();
}
document.querySelectorAll(".range-segmented[data-chart]").forEach((group) => {
  const cid = group.dataset.chart;
  group.replaceChildren(...RANGE_PRESETS.map((preset) => {
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = preset.label;
    button.dataset.secs = String(preset.secs);
    button.setAttribute("aria-pressed", String(preset.secs === chartRanges[cid]));
    button.onclick = () => {
      if (button.getAttribute("aria-pressed") !== "true") resetChart(cid, preset.secs);
    };
    return button;
  }));
});
document.querySelectorAll("[data-reset-chart]").forEach((button) => {
  button.onclick = () => resetChart(button.dataset.resetChart);
});

/* Flow map state, view controls, drag-to-pan, and hover preview */
let bandwidthSelection = null;
let selectedNodeKey = null;
const flowCard = document.querySelector(".flow-card");
const flowViewport = $("flow-viewport");
let flowSvgText = null;
let flowLaneCache = null;
const flowElementRoutes = new WeakMap();
let flowView = null;
let flowSelection = null;
let flowNotice = "";
let flowPanning = null;
let suppressFlowClick = false;

function resetFlowView(reserveAgents = false) {
  const scene = flowViewport.querySelector(".flow-scene").getBBox();
  const content = reserveAgents
    ? {x: scene.x - 200, y: scene.y - 96, width: scene.width + 400, height: scene.height + 256}
    : {x: scene.x - 36, y: scene.y - 24, width: scene.width + 72, height: scene.height + 48};
  flowView = {content, bounds: null, zoom: 1};
}

/* Topology SVG */
const SVG_NS = "http://www.w3.org/2000/svg";
// Keep the muted, stable route colors supplied by the topology renderer.
function routeColor(route) {
  return route?.color || "var(--series-1)";
}
function svgEl(tag, attrs) {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [key, value] of Object.entries(attrs)) {
    el.setAttribute(key, String(value));
  }
  return el;
}
function flowRouteIds(element) {
  if (!flowElementRoutes.has(element)) {
    flowElementRoutes.set(element, JSON.parse(element.dataset.routes || "[]"));
  }
  return flowElementRoutes.get(element);
}

function flowTranslation(transform) {
  const m = /translate\(\s*([-+\d.eE]+)[,\s]+([-+\d.eE]+)\s*\)/.exec(transform);
  return m && [Number(m[1]), Number(m[2])];
}

function alignFlowArrow(arrow, lines) {
  arrow.setAttribute("d", "M-4.5,-3.6 L4.5,0 L-4.5,3.6 L-2.2,0 Z");
  const transform = arrow.getAttribute("transform");
  const point = flowTranslation(transform);
  const angle = Number(/rotate\(([-+\d.eE]+)/.exec(transform)?.[1]);
  if (!point || !Number.isFinite(angle)) return;
  const cross = Math.abs(angle) === 90 ? 0 : 1;
  const position = point[1 - cross];
  const line = lines.find((l) => l.cross === cross && l.fixed === point[cross]
    && (position - l.start) * (position - l.end) <= 0);
  if (!line) return;
  point[cross] = line.shifted;
  arrow.setAttribute("transform", `translate(${point.join(" ")}) rotate(${angle})`);
}

function drawFlowRoutes(svg, routes) {
  const layer = svg.querySelector(".flow-routes");
  if (!layer) return;
  const stations = new Map();
  for (const station of svg.querySelectorAll(".flow-station")) {
    const point = flowTranslation(station.getAttribute("transform"));
    if (point) stations.set(point.join(","), station.classList.contains("flow-agent-station"));
  }
  // Sort the layout inputs without changing the server's paint order.
  const centers = [...layer.querySelectorAll(".flow-shared-track > .flow-hit")];
  centers.sort((a, b) => a.parentElement.dataset.track.localeCompare(b.parentElement.dataset.track));
  const tracks = centers.map((path) => ({d: path.getAttribute("d"), ids: flowRouteIds(path.parentElement)}));
  flowLaneCache = planFlowLanes(tracks, stations, flowLaneCache);
  const colors = new Map(routes.map((route) => [route.id, routeColor(route)]));
  const casings = svgEl("g", {class: "flow-casings"});
  const beds = svgEl("g", {class: "flow-beds"});
  centers.forEach((center, index) => {
    const track = flowLaneCache.bands[index];
    if (!track) return;
    const group = center.parentElement;
    // A single lane can use the whole track's wider hit area and keyboard focus.
    if (tracks[index].ids.length === 1) group.dataset.route = tracks[index].ids[0];
    for (const [id, d] of track.paths) {
      group.appendChild(svgEl("path", {d, class: "flow-band", "data-route": id,
        stroke: colors.get(id) || routeColor(null), "stroke-width": track.width}));
      casings.appendChild(svgEl("path", {d, class: "flow-casing", "stroke-width": track.width + 9}));
      const bed = svgEl("path", {d, class: "flow-track-bed", "data-track": group.dataset.track,
        "stroke-width": track.width + 5});
      flowElementRoutes.set(bed, [id]);
      beds.appendChild(bed);
    }
  });
  layer.prepend(casings, beds);

  for (const focus of svg.querySelectorAll(".flow-route-focus")) {
    const id = focus.dataset.focusRoute;
    const route = flowLaneCache.routes.get(id);
    if (!route) continue;
    const color = colors.get(id) || routeColor({color: focus.getAttribute("stroke")});
    focus.setAttribute("fill", color);
    focus.setAttribute("stroke", color);
    const {d} = route;
    for (const arrow of focus.querySelectorAll(".flow-direction")) alignFlowArrow(arrow, route.lines);
    focus.prepend(...["flow-focus-glow", "flow-focus-path", "flow-focus-pulse"].map((name) =>
      svgEl("path", {d, class: name})));
  }
}

function enhanceFlowSvg(viewport, map) {
  const svg = viewport.querySelector("svg");
  if (!svg) return;
  if (!svg.querySelector("#rw-node-shadow")) {
    const defs = svgEl("defs", {});
    const nodeFilter = svgEl("filter", {id: "rw-node-shadow", x: "-40%", y: "-40%", width: "180%", height: "180%"});
    nodeFilter.appendChild(svgEl("feDropShadow", {dx: "0", dy: "3", stdDeviation: "4", class: "rw-shadow-node"}));
    const agentFilter = svgEl("filter", {id: "rw-agent-shadow", x: "-45%", y: "-45%", width: "190%", height: "190%"});
    agentFilter.appendChild(svgEl("feDropShadow", {dx: "0", dy: "1.5", stdDeviation: "2.5", class: "rw-shadow-agent"}));
    defs.append(nodeFilter, agentFilter);
    svg.insertBefore(defs, svg.firstChild);
  }

  drawFlowRoutes(svg, map.routes || []);

  const nodesById = new Map((map.nodes || []).map((n) => [n.node_id, n]));
  const ringRadius = 22.5;
  const ringCircumference = 2 * Math.PI * ringRadius;
  svg.querySelectorAll(".flow-node-station").forEach((station) => {
    const node = nodesById.get(station.dataset.node);
    const body = station.querySelector(".flow-node");
    if (body) {
      body.setAttribute("r", "26");
      body.removeAttribute("stroke");
      body.setAttribute("filter", "url(#rw-node-shadow)");
    }
    const track = station.querySelector(".flow-capacity-track");
    if (track) {
      track.setAttribute("r", String(ringRadius));
      track.setAttribute("stroke-width", "4");
    }
    const arc = station.querySelector(".flow-capacity");
    if (arc) {
      arc.setAttribute("r", String(ringRadius));
      arc.setAttribute("stroke-width", "4");
      if (node && typeof node.available === "number" && node.available > 0) {
        const avail = Math.min(1, Math.max(0, node.available));
        const dash = avail >= 0.995 ? ringCircumference : Math.max(2, ringCircumference * avail - 2);
        arc.setAttribute("stroke-dasharray", `${dash.toFixed(3)} ${ringCircumference.toFixed(3)}`);
      }
    }
    const headroom = station.querySelector(".flow-headroom");
    if (headroom) headroom.setAttribute("y", "4.5");
    const label = station.querySelector(".flow-label");
    if (label) label.setAttribute("y", "45");
    const alert = station.querySelector(".flow-alert");
    if (alert) {
      alert.setAttribute("transform", "translate(21 -20)");
      const badgeCircle = alert.querySelector("circle");
      if (badgeCircle) badgeCircle.setAttribute("r", "7.5");
    }
  });

  svg.querySelectorAll(".flow-agent-station").forEach((station) => {
    const rect = station.querySelector(".flow-agent");
    if (rect) {
      rect.setAttribute("x", "-9");
      rect.setAttribute("y", "-9");
      rect.setAttribute("width", "18");
      rect.setAttribute("height", "18");
      rect.setAttribute("rx", "5");
      rect.setAttribute("filter", "url(#rw-agent-shadow)");
    }
    const label = station.querySelector(".flow-label");
    if (label) label.setAttribute("y", "24");
  });

  // Measure all labels before changing the SVG so each mask fits the rendered font.
  const labels = [...svg.querySelectorAll(".flow-label")].map(label => [label, label.getBBox()]);
  for (const [label, box] of labels) {
    label.before(svgEl("rect", {class: "flow-label-bg", x: box.x - 5, y: box.y - 2,
      width: box.width + 10, height: box.height + 4, rx: 5}));
  }
}
function applyFlowView() {
  const viewport = flowViewport, svg = viewport.querySelector("svg");
  if (svg && flowView && viewport.clientWidth && viewport.clientHeight) {
    const {content} = flowView;
    const displayHeight = viewport.clientHeight;
    const scale = Math.min(1.25, viewport.clientWidth / content.width, displayHeight / content.height);
    const fittedWidth = viewport.clientWidth / scale, fittedHeight = displayHeight / scale;
    const nextBounds = {
      x: content.x + (content.width - fittedWidth) / 2,
      y: content.y + (content.height - fittedHeight) / 2,
      width: fittedWidth,
      height: fittedHeight,
    };
    const previous = flowView.bounds;
    if (previous) {
      flowView.x += (previous.width - nextBounds.width) / flowView.zoom / 2;
      flowView.y += (previous.height - nextBounds.height) / flowView.zoom / 2;
    } else {
      flowView.x = nextBounds.x;
      flowView.y = nextBounds.y;
    }
    flowView.bounds = nextBounds;
    const {bounds, zoom} = flowView;
    const width = bounds.width / zoom, height = bounds.height / zoom;
    flowView.x = Math.max(bounds.x, Math.min(flowView.x, bounds.x + bounds.width - width));
    flowView.y = Math.max(bounds.y, Math.min(flowView.y, bounds.y + bounds.height - height));
    svg.setAttribute("viewBox", `${flowView.x} ${flowView.y} ${width} ${height}`);
    svg.setAttribute("width", bounds.width);
    svg.setAttribute("height", bounds.height);
  }
  const pannable = Boolean(flowView && flowView.zoom > 1);
  viewport.classList.toggle("pannable", pannable);
  $("flow-zoom-label").textContent = flowView ? Math.round(flowView.zoom * 100) + "%" : "100%";
  $("flow-panel").querySelectorAll("button[data-flow-view]").forEach((button) => {
    const action = button.dataset.flowView;
    button.disabled = !flowView || (action === "in" ? flowView.zoom >= 4
      : action === "fit" ? false : flowView.zoom <= 1);
  });
}
new ResizeObserver(applyFlowView).observe(flowViewport);

$("flow-panel").addEventListener("click", (event) => {
  const button = event.target.closest("button[data-flow-view]");
  if (!button || button.disabled || !flowView) return;
  const {bounds, zoom} = flowView;
  const action = button.dataset.flowView;
  if (action === "fit") {
    resetFlowView();
  } else if (action === "in" || action === "out") {
    const nextZoom = Math.max(1, Math.min(4, zoom * (action === "in" ? 1.25 : 0.8)));
    flowView.x += bounds.width / zoom / 2 - bounds.width / nextZoom / 2;
    flowView.y += bounds.height / zoom / 2 - bounds.height / nextZoom / 2;
    flowView.zoom = nextZoom;
  } else {
    if (action === "left") flowView.x -= bounds.width / zoom * 0.15;
    if (action === "right") flowView.x += bounds.width / zoom * 0.15;
    if (action === "up") flowView.y -= bounds.height / zoom * 0.15;
    if (action === "down") flowView.y += bounds.height / zoom * 0.15;
  }
  applyFlowView();
});

/* Drag-to-pan on flow viewport when zoomed */
flowViewport.addEventListener("pointerdown", (event) => {
  if (event.button !== 0 || !flowView || flowView.zoom <= 1) return;
  flowPanning = {
    pointerId: event.pointerId,
    startX: event.clientX,
    startY: event.clientY,
    originX: flowView.x,
    originY: flowView.y,
    active: false,
  };
});
flowViewport.addEventListener("pointermove", (event) => {
  if (!flowPanning || flowPanning.pointerId !== event.pointerId || !flowView?.bounds) return;
  if (!event.buttons) { endFlowPan(event); return; }
  const dx = event.clientX - flowPanning.startX;
  const dy = event.clientY - flowPanning.startY;
  if (!flowPanning.active) {
    if (Math.hypot(dx, dy) < 4) return;
    flowPanning.active = true;
    flowViewport.classList.add("panning");
    flowViewport.setPointerCapture(event.pointerId);
  }
  const vw = flowViewport.clientWidth || 1;
  const vh = flowViewport.clientHeight || 1;
  const scaleX = (flowView.bounds.width / flowView.zoom) / vw;
  const scaleY = (flowView.bounds.height / flowView.zoom) / vh;
  flowView.x = flowPanning.originX - dx * scaleX;
  flowView.y = flowPanning.originY - dy * scaleY;
  applyFlowView();
});
function endFlowPan(event) {
  if (!flowPanning || flowPanning.pointerId !== event.pointerId) return;
  const wasActive = flowPanning.active;
  if (flowViewport.hasPointerCapture(event.pointerId)) flowViewport.releasePointerCapture(event.pointerId);
  flowViewport.classList.remove("panning");
  flowPanning = null;
  if (wasActive) {
    suppressFlowClick = true;
    setTimeout(() => { suppressFlowClick = false; }, 0);
  }
}
flowViewport.addEventListener("pointerup", endFlowPan);
flowViewport.addEventListener("pointercancel", endFlowPan);
flowViewport.addEventListener("click", (event) => {
  if (suppressFlowClick) {
    suppressFlowClick = false;
    event.stopPropagation();
    return;
  }
  const target = event.target.closest("[data-node], [data-agent], [data-track]");
  if (!target) return;
  if (target.dataset.node) selectFlow("node", target.dataset.node);
  else if (target.dataset.agent) selectFlow("agent", target.dataset.agent);
  else {
    const ids = flowRouteIds(target);
    selectFlow(ids.length === 1 ? "route" : "track", ids.length === 1 ? ids[0] : target.dataset.track);
  }
});
flowViewport.addEventListener("keydown", (event) => {
  if ((event.key === "Enter" || event.key === " ") && event.target.matches('[role="button"]')) {
    event.preventDefault();
    event.target.dispatchEvent(new MouseEvent("click", {bubbles: true}));
  }
  if (event.key === "Escape") selectFlow(null);
});

function statePill(state, label) {
  const names = {ready: "Live", partial: "Partial", pending: "Waiting", disconnected: "Offline", good: "Healthy", warning: "Warning", critical: "Critical", unknown: "Unknown", stale: "Stale"};
  const key = Object.hasOwn(names, state) ? state : "unknown";
  const title = key === "stale" ? ' title="Last known measurements"' : "";
  return `<span class="state-pill ${key}"${title}>${escapeText(label || names[key])}</span>`;
}
function maxNodeQueue(node) {
  if (node.stale) return null;
  const candidates = [
    ["Ctrl", node.control_queue_delay_us],
    ["TCP", node.transfer_tcp_queue_delay_us],
    ["UDP", node.transfer_udp_queue_delay_us],
  ].filter(([, value]) => value !== null && value !== undefined && value !== UNSET);
  if (!candidates.length) return null;
  candidates.sort((a, b) => b[1] - a[1]);
  return {label: candidates[0][0], us: candidates[0][1]};
}
function queueTone(us) {
  if (us === null || us === undefined) return "";
  if (us >= 100000) return "critical";
  if (us >= 10000) return "warning";
  return "";
}
function inspectorKpis(items) {
  return `<div class="inspector-kpis">${items.map(([label, value, tone]) =>
    `<div class="inspector-kpi${tone ? " " + escapeAttribute(tone) : ""}"><span>${escapeText(label)}</span><strong>${escapeText(value ?? "—")}</strong></div>`
  ).join("")}</div>`;
}
function flowFields(fields, monoValues = false) {
  return `<dl>${fields.map(([name, value]) =>
    `<dt>${escapeText(name)}</dt><dd${monoValues ? ' class="mono"' : ""}>${escapeText(value ?? "—")}</dd>`
  ).join("")}</dl>`;
}
function flowRouteButtons(map, ids) {
  const routes = map.routes.filter((route) => ids.includes(route.id));
  return routes.length ? routes.map((route) =>
    `<button type="button" class="flow-pick" data-select-route="${escapeAttribute(route.id)}" title="${escapeAttribute(route.consumer.peer + " → " + route.path.join(" → ") + " → " + route.producer.peer)}"><span class="route-dot" style="--route-color:${escapeAttribute(routeColor(route))}"></span><span class="pick-main"><strong>${escapeText(route.service)}</strong><small>${escapeText(route.path.join(" → "))}</small><small class="pick-peers">${escapeText(route.consumer.peer)} → ${escapeText(route.producer.peer)}</small></span><span class="pick-meta">${escapeText(route.protocol.toUpperCase())} · ${route.count}</span></button>`
  ).join("") : "<p>No routes</p>";
}
const ms = (value) => value == null ? "—" : `${value.toFixed(1)} ms`;
const pct = (value) => {
  if (value == null) return "—";
  if (value > 0 && value < 0.001) return "<0.1%";
  if (value >= 0.0095 && value < 0.01) return "<1%";
  if (value >= 0.0995 && value < 0.1) return "<10%";
  return (value * 100).toFixed(1) + "%";
};
function linkValue(link, metric, lastKnown = false) {
  const value = link[metric];
  if ((link.stale && !lastKnown) || value == null) return "—";
  if (metric === "mtu") return `${value} B`;
  if (metric === "loss_rate") return pct(value);
  return metric === "quality_score" ? value.toFixed(1) : ms(value);
}
function linkMetrics(link, lastKnown = false) {
  const lossTone = linkMetricTone(link, "loss_rate");
  return [
    ["RTT", linkValue(link, "rtt_ms", lastKnown)],
    ["PMTU", linkValue(link, "mtu", lastKnown)],
    ["Jitter", linkValue(link, "jitter_ms", lastKnown)],
    ["Loss", linkValue(link, "loss_rate", lastKnown), lossTone],
    ["Quality score", linkValue(link, "quality_score", lastKnown)],
  ];
}
function flowLinkDetails(link, selected = false) {
  const showLoss = !link.stale && Number.isFinite(link.loss_rate) && link.loss_rate > 0;
  const lossBadge = showLoss
    ? `<span class="link-loss${link.loss_rate >= 0.1 ? " critical" : ""}" title="Packet loss">${escapeText(pct(link.loss_rate))}</span>`
    : "";
  return `<details class="link-detail" data-detail-key="${escapeAttribute(link.id)}"${selected ? " open" : ""}><summary><span>${escapeText(link.source)} → ${escapeText(link.destination)}</span><span class="link-rtt" title="RTT">${linkValue(link, "rtt_ms")}</span>${lossBadge}${statePill(link.stale ? "stale" : link.state)}</summary>`
    + (link.stale ? "<p>Last known measurements</p>" : "")
    + flowFields([
      ...(selected && !link.stale ? [] : linkMetrics(link, true)),
      ["Quality cost", ms(link.quality_cost)],
      ["Confidence", pct(link.confidence)],
      ["Usable", link.state === "unknown" ? "Unknown" : link.usable ? "Yes" : "No"],
      ["Sent / recv / done", `${link.transmitted} / ${link.received} / ${link.completed}`],
      ["Last probe", fmtAge(link.age_s)],
    ]) + "</details>";
}
function nodeHealth(map) {
  const priority = {critical: 0, warning: 1, unknown: 2, good: 3};
  const nodes = [...map.nodes].sort((a, b) => (priority[a.state] ?? 4) - (priority[b.state] ?? 4));
  const counts = {critical: 0, warning: 0};
  nodes.forEach((n) => {
    if (n.state === "critical") counts.critical++;
    else if (n.state === "warning") counts.warning++;
  });
  let statusPill = statePill(map.state === "ready" ? "unknown" : map.state);
  if (nodes.length) {
    if (counts.critical) statusPill = statePill("critical", counts.critical + " critical");
    else if (counts.warning) statusPill = statePill("warning", counts.warning + " warning");
    else if (nodes.every((n) => n.state === "good" && !n.stale)) statusPill = statePill("good", nodes.length + " healthy");
    else statusPill = statePill(nodes[0].stale ? "stale" : nodes[0].state);
  }
  const rows = nodes.map((node) => {
    const percent = node.available == null ? null : Math.round(node.available * 100);
    const flows = node.connection_count == null ? "—" : (node.partial ? "≥" : "") + node.connection_count;
    const state = node.stale ? "stale" : node.state;
    const maxQ = maxNodeQueue(node);
    const qChip = maxQ
      ? `<span class="queue-chip ${queueTone(maxQ.us)}" title="Highest executor queue delay">${escapeText(maxQ.label)} ${escapeText(fmtUs(maxQ.us))}</span>`
      : `<span class="queue-chip">${node.stale ? "Report expired" : "Queue —"}</span>`;
    return `<button type="button" class="health-row ${state}" data-select-node="${escapeAttribute(node.node_id)}" title="Inspect ${escapeAttribute(node.node_id)}">
      <span class="node-summary"><span class="dot"></span><span class="node-name">${escapeText(node.node_id)}</span>${qChip}</span>
      <span>${escapeText(flows)}<span class="sr-only"> flows</span></span>
      <span class="pct"><span class="bar"><i style="width:${percent ?? 0}%"></i></span><span>${percent == null ? "—" : percent + "%"}<span class="sr-only"> headroom</span></span></span>
    </button>`;
  }).join("");
  return {
    head: `<h3><svg class="icon" aria-hidden="true"><use href="#icon-pulse"/></svg>Node health</h3>${statusPill}`,
    body: `<div class="health-caption"><span>Node / delay</span><span>Flows</span><span>Headroom</span></div>`
      + (rows || "<p>No node reports</p>")
      + (map.missing_nodes.length ? flowFields([["Missing nodes", map.missing_nodes.join(", ")]], true) : "")
      + (map.unmatched_count ? flowFields([["Unmatched", map.unmatched_count]]) : "")
      + (flowNotice ? `<p>${escapeText(flowNotice)}</p>` : ""),
  };
}
function applyFlowVisualState() {
  const lockedRouteId = flowSelection?.type === "route" ? flowSelection.id : null;
  const preview = routePreview?.isConnected && !routePreview.hidden ? routePreview.dataset : {};
  const group = legendGroups.get(preview.legendService || openService);
  const routeId = preview.selectRoute || preview.route;
  const previewing = routeId || preview.legendService || openService;
  const active = new Set();
  if (routeId) active.add(routeId);
  else if (group && (preview.legendService || !group.routes.some(r => r.id === lockedRouteId))) {
    for (const route of group.routes) active.add(route.id);
  } else if (lockedRouteId) active.add(lockedRouteId);
  flowViewport.querySelectorAll(".flow-shared-track, .flow-station, .flow-track-bed").forEach((element) => {
    const selected = active.size ? flowRouteIds(element).some(id => active.has(id))
      : Boolean(flowSelection && element.dataset[flowSelection.type] === flowSelection.id);
    element.classList.toggle("selected", selected);
    element.classList.toggle("flow-dimmed", Boolean(active.size && !selected));
    if (element.hasAttribute("role")) element.setAttribute("aria-pressed", String(!previewing && selected));
  });
  flowViewport.querySelectorAll(".flow-band").forEach(element => {
    element.classList.toggle("muted", Boolean(active.size && !active.has(element.dataset.route)));
  });
  flowViewport.querySelectorAll(".flow-route-focus").forEach((element) => {
    element.classList.toggle("selected", active.has(element.dataset.focusRoute));
  });
  syncLegendSelection();
}
function flowSelectedObject(map) {
  if (!flowSelection) return null;
  const {type, id} = flowSelection;
  const [items, key] = type === "route" ? [map.routes, "id"]
    : type === "node" ? [map.nodes, "node_id"]
    : type === "agent" ? [map.agents, "id"]
    : type === "link" ? [map.links, "id"]
    : [map.shared_tracks, "id"];
  return (items || []).find((item) => item[key] === id);
}
function selectFlow(type, id) {
  flowSelection = type ? {type, id} : null;
  flowNotice = "";
  if (currentData && !flowCard.hidden) updateFlowSelection(currentData.flow_map);
}
function renderFlowMap(map) {
  const collected = map.state === "ready" || map.state === "partial";
  const filtered = $("flow-service").value || $("flow-protocol").value;
  const count = filtered ? map.visible_flow_count : map.flow_count;
  const routes = filtered ? map.visible_route_count : map.route_count;
  const status = $("flow-status");
  const summaryText = collected
    ? `${filtered ? `${map.partial ? "≥" : ""}${count} flows · ` : ""}${routes} ${routes === 1 ? "route" : "routes"} · ${map.agents.length} ${map.agents.length === 1 ? "agent" : "agents"}`
    : "";
  status.innerHTML = (collected ? `<span class="summary-pill${map.state === "ready" ? " live" : ""}">${map.state === "ready" ? "Live · " : ""}${escapeText(summaryText)}</span>` : "")
    + (map.state !== "ready" ? statePill(map.state) : "")
    + (map.topology_stale && map.state !== "disconnected" ? statePill("stale") : "");
  status.title = [
    map.missing_nodes.length ? `Missing Nodes: ${map.missing_nodes.join(", ")}` : "",
    map.unmatched_count ? `${map.unmatched_count} unmatched businesses` : "",
    map.topology_stale ? "Topology measurements unavailable or expired" : "",
  ].filter(Boolean).join(" · ");

  if (map.routes.length || map.nodes.length) {
    if (flowSvgText !== map.svg) {
      const focused = flowViewport.contains(document.activeElement) ? document.activeElement : null;
      const focusKey = focused && ["node", "agent", "track"].find((key) => focused.dataset[key]);
      const focusId = focusKey && focused.dataset[focusKey];
      flowViewport.innerHTML = map.svg;
      enhanceFlowSvg(flowViewport, map);
      flowSvgText = map.svg;
      if (!flowView) resetFlowView(!map.routes.length);
      if (focusKey) {
        const replacement = [...flowViewport.querySelectorAll(`[data-${focusKey}]`)].find((el) => el.dataset[focusKey] === focusId);
        if (replacement) replacement.focus({preventScroll: true});
      }
    }
  } else {
    flowSvgText = null;
    flowLaneCache = null;
    flowView = null;
    const empty = document.createElement("div");
    empty.className = "flow-empty";
    empty.textContent = map.state === "disconnected" ? "Disconnected"
      : map.state === "pending" ? "Waiting for reports"
      : map.partial ? "Collection incomplete"
      : "No active flows";
    flowViewport.replaceChildren(empty);
  }
  applyFlowView();

  const service = $("flow-service"), selectedService = service.value;
  const services = [...new Set([...(map.services || []), ...(selectedService ? [selectedService] : [])])].sort();
  const options = '<option value="">All services</option>' + services.map((name) =>
    `<option value="${escapeAttribute(name)}"${name === selectedService ? " selected" : ""}>${escapeText(name)}</option>`
  ).join("");
  updateMarkup(service, options);

  renderLegend(map.routes);
  updateFlowSelection(map);
}
function updateFlowSelection(map) {
  const selected = flowSelectedObject(map);
  if (flowSelection && !selected) {
    flowSelection = null;
    flowNotice = "Selection unavailable";
  }
  applyFlowVisualState();
  let headHtml = "";
  let bodyHtml = "";
  if (!selected) {
    const overview = nodeHealth(map);
    headHtml = overview.head;
    bodyHtml = overview.body;
  } else if (flowSelection.type === "route") {
    const route = selected;
    const stops = [[route.consumer.peer, "Consumer"], ...route.path.map((node) => [node, "Node"]), [route.producer.peer, "Producer"]];
    headHtml = `<h3><span class="route-dot" style="--route-color:${escapeAttribute(routeColor(route))}"></span>${escapeText(route.service)}</h3>${statePill(map.state)}`;
    bodyHtml = inspectorKpis([
      ["Protocol", route.protocol.toUpperCase()],
      ["Connections", `${map.partial ? "≥ " : ""}${route.count}`],
      ["Node hops", String(route.path.length - 1)],
      ["Status", map.state === "ready" ? "Live" : map.state[0].toUpperCase() + map.state.slice(1), map.state === "ready" ? "good" : "warning"],
    ])
      + `<div class="flow-path">${stops.map(([name, role]) => `<span class="path-stop" title="${role}">${escapeText(name)}</span>`).join("")}</div>`;
    if (route.path.length > 1) bodyHtml += "<h4>ICMP links</h4>";
    for (let i = 0; i < route.path.length - 1; i++) {
      const source = route.path[i], destination = route.path[i + 1];
      for (const [from, to] of [[source, destination], [destination, source]]) {
        const link = map.links.find((l) => l.source === from && l.destination === to);
        bodyHtml += link ? flowLinkDetails(link) : flowFields([[`${from} → ${to}`, "Unknown"]]);
      }
    }
    bodyHtml += '<details data-detail-key="businesses"><summary>Business IDs (' + route.businesses.length + ')</summary>'
      + route.businesses.map((b) => `<p class="business-id">${escapeText(b.mode === "single" ? `${b.node} · UUID ${b.uuid}` : `Epoch ${b.epoch} · Flow ${b.flow_id}`)}</p>`).join("")
      + "</details>";
  } else if (flowSelection.type === "node") {
    const node = (currentData.nodes || []).find((n) => n.node_id === selected.node_id);
    const maxQ = maxNodeQueue(selected);
    const headroomTone = selected.stale || selected.available == null ? "" : selected.state;
    headHtml = `<h3 class="mono">${escapeText(selected.node_id)}</h3>${statePill(selected.stale ? "stale" : selected.state)}`;
    bodyHtml = inspectorKpis([
      ["Headroom", selected.available == null ? "—" : `${Math.round(selected.available * 100)}%`, headroomTone],
      ["Connections", selected.connection_count == null ? "—" : `${selected.partial ? "≥ " : ""}${selected.connection_count}`],
      ["Max queue", maxQ ? fmtUs(maxQ.us) : "—", maxQ ? queueTone(maxQ.us) : ""],
      ["Uptime", fmtUptime(node?.uptime_s)],
    ])
      + flowFields([["Address", selected.address || "—"]], true)
      + "<h4>Queue delay</h4>"
      + flowFields([
        ["Control", fmtUs(selected.control_queue_delay_us)],
        ["TCP", fmtUs(selected.transfer_tcp_queue_delay_us)],
        ["UDP", fmtUs(selected.transfer_udp_queue_delay_us)],
      ])
      + '<details data-detail-key="reports"><summary>Report ages</summary>'
      + flowFields([["Topology", fmtAge(selected.report_age_s)], ["Services", fmtAge(node?.report_age_s)]])
      + "</details>"
      + "<h4>Routes</h4>" + flowRouteButtons(map, selected.route_ids)
      + "<h4>ICMP links</h4>" + map.links.filter((l) => l.source === selected.node_id || l.destination === selected.node_id)
        .map((l) => `<button type="button" class="flow-pick" data-select-link="${escapeAttribute(l.id)}"><span class="pick-main mono" style="font-size:11.5px">${escapeText(l.source)} → ${escapeText(l.destination)}</span>${statePill(l.stale ? "stale" : l.state)}</button>`).join("");
  } else if (flowSelection.type === "agent") {
    headHtml = `<h3>Agent</h3>${statePill("ready", selected.roles.map((r) => r[0].toUpperCase() + r.slice(1)).join(" / "))}`;
    bodyHtml = inspectorKpis([
      ["Routes", String(selected.route_ids.length)],
      ["Nodes", String(selected.nodes.length)],
    ])
      + flowFields([["Endpoint", selected.peer], ["Route Nodes", selected.nodes.join(", ")]], true)
      + "<h4>Routes</h4>" + flowRouteButtons(map, selected.route_ids);
  } else if (flowSelection.type === "link") {
    const reverse = map.links.find((l) => l.source === selected.destination && l.destination === selected.source);
    headHtml = `<h3>ICMP link</h3>${statePill(selected.stale ? "stale" : selected.state)}`;
    bodyHtml = inspectorKpis(linkMetrics(selected))
      + flowLinkDetails(selected, true)
      + (reverse ? flowLinkDetails(reverse) : flowFields([[`${selected.destination} → ${selected.source}`, "Unknown"]]))
      + "<h4>Routes</h4>" + flowRouteButtons(map, selected.route_ids);
  } else {
    headHtml = `<h3>Shared section</h3>`;
    bodyHtml = inspectorKpis([
      ["Connections", `${map.partial ? "≥ " : ""}${selected.count}`],
      ["Routes", String(selected.routes.length)],
    ]) + "<h4>Routes</h4>" + flowRouteButtons(map, selected.routes.map((r) => r.id));
  }
  if (selected) {
    bodyHtml = '<button type="button" class="back" data-flow-clear><svg class="icon" aria-hidden="true"><use href="#icon-left"/></svg>Node health</button>' + bodyHtml;
  }
  const html = `<div class="inspector-head">${headHtml}</div><div class="inspector-body">${bodyHtml}</div>`;
  const inspector = $("flow-inspector");
  const selectionKey = flowSelection ? `${flowSelection.type}:${flowSelection.id}` : "overview";
  if (lastMarkup.get(inspector) !== html || selectionKey !== inspector.dataset.selectionKey) {
    const sameSelection = inspector.dataset.selectionKey === selectionKey;
    const scroll = sameSelection ? inspector.scrollTop : 0;
    const focused = inspector.contains(document.activeElement) ? document.activeElement : null;
    const focusNode = focused?.dataset.selectNode, focusRoute = focused?.dataset.selectRoute, focusLink = focused?.dataset.selectLink;
    const focusedSummary = focused?.tagName === "SUMMARY" ? focused.parentElement.dataset.detailKey : null;
    const openKeys = new Set([...inspector.querySelectorAll("details[open]")].map((d) => d.dataset.detailKey));
    updateMarkup(inspector, html);
    inspector.dataset.selectionKey = selectionKey;
    if (sameSelection) inspector.querySelectorAll("details").forEach((d) => { d.open = openKeys.has(d.dataset.detailKey); });
    inspector.scrollTop = scroll;
    if (focused) {
      const next = (focusedSummary && [...inspector.querySelectorAll("details")].find((d) => d.dataset.detailKey === focusedSummary)?.querySelector("summary"))
        || [...inspector.querySelectorAll("button")].find((b) =>
          (focusNode && b.dataset.selectNode === focusNode)
          || (focused?.hasAttribute("data-flow-clear") && b.hasAttribute("data-flow-clear"))
          || (focusRoute && b.dataset.selectRoute === focusRoute)
          || (focusLink && b.dataset.selectLink === focusLink)
        );
      const target = next || inspector.querySelector("h3");
      if (target) { if (!next) target.tabIndex = -1; target.focus({preventScroll: true}); }
    }
  }
}

for (const id of ["flow-legend", "flow-inspector"]) {
  $(id).addEventListener("click", (event) => {
    const route = event.target.closest("[data-select-route]");
    const link = event.target.closest("[data-select-link]");
    const node = event.target.closest("[data-select-node]");
    if (event.target.closest("[data-flow-clear]")) selectFlow(null);
    else if (node) selectFlow("node", node.dataset.selectNode);
    else if (route) {
      const routeId = route.dataset.selectRoute;
      if (id === "flow-legend" && flowSelection?.type === "route" && flowSelection.id === routeId) {
        selectFlow(null);
      } else {
        selectFlow("route", routeId);
      }
    }
    else if (link) selectFlow("link", link.dataset.selectLink);
  });
}
/* Service legend. The empty service key opens the overflow list. */
const legend = $("flow-legend"), legendBar = $("legend-bar");
const legendPopup = $("legend-popup"), legendList = $("legend-list");
let legendGroups = new Map();
let openService = null, routePreview = null;

function groupFlowRoutes(routes) {
  const groups = new Map();
  for (const route of routes) {
    if (!groups.has(route.service)) groups.set(route.service, {routes: [], count: 0});
    const group = groups.get(route.service);
    group.routes.push(route);
    group.count += route.count;
  }
  return groups;
}

function legendServiceButton(group) {
  const route = group.routes[0], name = escapeAttribute(route.service);
  return `<button type="button" data-legend-service="${name}" title="${name}" aria-controls="legend-popup">
    <span class="route-dot" style="--route-color:${escapeAttribute(routeColor(route))}"></span>
    <span class="route-name">${escapeText(route.service)}</span>
    <span class="route-count">${group.count}<span class="sr-only"> flows</span></span></button>`;
}

function legendTrigger(service) {
  return [...legendBar.children].find(b => !b.hidden && b.dataset.legendService === service) || $("legend-more");
}

function visibleServiceCount(edges, end, reserve) {
  if (!edges.length || edges.at(-1) <= end) return edges.length;
  return edges.findIndex(right => right > end - reserve);
}

function layoutLegend() {
  const more = $("legend-more");
  if (!more || !legendBar.clientWidth) return;
  const buttons = [...legendBar.children].slice(0, -1);
  const focused = document.activeElement;
  // Measure natural widths together, including room for the overflow button.
  for (const button of buttons) button.hidden = false;
  more.hidden = false;
  more.textContent = `+${buttons.length} more`;
  const end = legendBar.getBoundingClientRect().right;
  const reserve = more.getBoundingClientRect().width + parseFloat(getComputedStyle(legendBar).gap);
  const edges = buttons.map(button => button.getBoundingClientRect().right);
  const visible = visibleServiceCount(edges, end, reserve);
  buttons.forEach((button, i) => { button.hidden = i >= visible; });
  more.hidden = visible === buttons.length;
  more.textContent = visible ? `+${buttons.length - visible} more` : `Services · ${buttons.length}`;
  if (focused.parentElement === legendBar && focused.hidden) {
    (more.hidden ? buttons.at(-1) : more).focus({preventScroll: true});
  }
  renderLegendPopup();
  syncLegendSelection();
}

function legendRouteRows(routes, mixed) {
  return routes.map(route => {
    const path = route.path.join(" → "), peer = route.consumer.peer, producer = route.producer.peer;
    const label = `${route.protocol.toUpperCase()} · ${peer} → ${path} → ${producer}`;
    return `<button type="button" data-select-route="${escapeAttribute(route.id)}" title="${escapeAttribute(label)}">
      <span class="legend-peer">${escapeText(peer)} → ${escapeText(producer)}</span>
      <span class="legend-path">${escapeText((mixed ? route.protocol.toUpperCase() + " · " : "") + path)}</span>
      <span class="legend-flows">${route.count}<span class="sr-only"> flows</span></span></button>`;
  });
}

function renderLegendPopup() {
  if (openService === null) return;
  const group = legendGroups.get(openService);
  const trigger = legendTrigger(openService);
  if (openService ? !group : trigger.hidden) {
    closeLegend();
    return;
  }
  const overflow = trigger.id === "legend-more";
  $("legend-back").hidden = !group || !overflow;
  const title = $("legend-title");
  title.textContent = openService || (legendBar.firstElementChild.hidden ? "Services" : "More services");
  title.title = title.textContent;
  const routes = group?.routes || [];
  const mixed = routes.some(r => r.protocol !== routes[0].protocol);
  const protocol = group && !mixed ? routes[0].protocol.toUpperCase() + " · " : "";
  $("legend-summary").textContent = group
    ? `${protocol}${routes.length} route${routes.length === 1 ? "" : "s"} · ${group.count} flow${group.count === 1 ? "" : "s"}` : "";
  const rows = group ? legendRouteRows(routes, mixed)
    : [...legendBar.children].filter(b => b.hidden).map(b => legendServiceButton(legendGroups.get(b.dataset.legendService)));
  const focused = legendList.contains(document.activeElement) ? document.activeElement : null;
  if (updateMarkup(legendList, rows.join("")) && focused) {
    const next = [...legendList.children].find(b => b.dataset.selectRoute === focused.dataset.selectRoute
      && b.dataset.legendService === focused.dataset.legendService);
    (next || $("legend-close")).focus({preventScroll: true});
  }
  legendPopup.hidden = false;
  legendPopup.style.left = Math.min(trigger.offsetLeft, legend.parentElement.clientWidth - legendPopup.offsetWidth - 8) + "px";
}

function syncLegendSelection() {
  const locked = flowSelection?.type === "route" ? flowSelection.id : null;
  const selected = locked && [...legendGroups].find(([, group]) => group.routes.some(r => r.id === locked))?.[0];
  const active = selected && legendTrigger(selected);
  const expanded = openService !== null && legendTrigger(openService);
  for (const button of legendBar.children) {
    button.classList.toggle("selected", button === active);
    button.setAttribute("aria-expanded", String(button === expanded));
  }
  if (legendPopup.hidden) return;
  for (const button of legendList.children) {
    if (button.dataset.selectRoute) button.setAttribute("aria-pressed", String(button.dataset.selectRoute === locked));
    else button.classList.toggle("selected", button.dataset.legendService === selected);
  }
}

function renderLegend(routes) {
  legendGroups = groupFlowRoutes(routes);
  const focused = legendBar.contains(document.activeElement) ? document.activeElement : null;
  const buttons = [...legendGroups.values()].map(legendServiceButton);
  if (buttons.length) buttons.push('<button type="button" id="legend-more" data-legend-service="" aria-controls="legend-popup" hidden></button>');
  if (updateMarkup(legendBar, buttons.join(""))) {
    if (!buttons.length) closeLegend();
    else layoutLegend();
    if (focused) legendTrigger(focused.dataset.legendService)?.focus({preventScroll: true});
  } else renderLegendPopup();
}
new ResizeObserver(layoutLegend).observe(legendBar);

function closeLegend(restoreFocus = false) {
  const trigger = restoreFocus && legendTrigger(openService);
  openService = null;
  legendPopup.hidden = true;
  if (trigger) trigger.focus({preventScroll: true});
  routePreview = null;
  applyFlowVisualState();
}
legend.addEventListener("click", event => {
  const button = event.target.closest("button");
  if (!button || button.dataset.selectRoute) return;
  const service = button.id === "legend-back" ? "" : button.dataset.legendService;
  if (service === undefined || openService === service) {
    closeLegend(true);
    return;
  }
  openService = service;
  renderLegendPopup();
  legendList.scrollTop = 0;
  legendPopup.scrollIntoView({block: "nearest"});
  $("legend-close").focus({preventScroll: true});
  routePreview = null;
  applyFlowVisualState();
});
legend.addEventListener("keydown", event => {
  if (event.key === "Escape" && openService !== null) closeLegend(true);
});
for (const type of ["click", "focusin"]) {
  document.addEventListener(type, event => {
    if (openService !== null && !event.composedPath().includes(legend)) closeLegend();
  });
}
function previewRoute(event) {
  if (event.pointerType === "touch" || flowPanning) return;
  const target = event.target.closest("[data-select-route], [data-legend-service], [data-route]");
  if (target === routePreview) return;
  routePreview = target;
  applyFlowVisualState();
}
function clearRoutePreview() {
  if (!routePreview) return;
  routePreview = null;
  applyFlowVisualState();
}
for (const container of [legend, $("flow-inspector"), flowViewport]) {
  container.addEventListener("pointerover", previewRoute);
  container.addEventListener("focusin", previewRoute);
  container.addEventListener("pointerleave", clearRoutePreview);
  container.addEventListener("focusout", clearRoutePreview);
}

for (const id of ["flow-service", "flow-protocol"]) {
  $(id).addEventListener("change", () => {
    selectFlow(null);
    refresh();
  });
}

/* Charting */
function windowHistory(hist, domain) {
  return hist.filter((point) => point.t >= domain.start && point.t <= domain.end);
}
$("svc-select-bandwidth").onchange = (event) => {
  bandwidthSelection = event.target.value || null;
  resetChart("chart-bandwidth");
};
$("node-select").onchange = (event) => {
  selectedNodeKey = event.target.value;
  resetChart("chart-queue");
};
function populateServiceSelect(services) {
  const sel = $("svc-select-bandwidth");
  const signature = services.map((item) => item.key + "\n" + item.label).join("\n");
  if (sel.dataset.lastServices === signature && services.some((item) => item.key === bandwidthSelection)) return;
  sel.dataset.lastServices = signature;
  if (!services.length) {
    bandwidthSelection = null;
    sel.replaceChildren(new Option("No services", ""));
    return;
  }
  if (!services.some((item) => item.key === bandwidthSelection)) bandwidthSelection = services[0].key;
  sel.replaceChildren(...services.map((item) => {
    const option = new Option(item.label, item.key);
    option.selected = item.key === bandwidthSelection;
    return option;
  }));
}
function nodeName(node) { return node.node_id || node.key || "unknown"; }
function nodeState(node) { return node.connected ? "connected" : (node.connecting ? "connecting" : "disconnected"); }
function populateNodeSelect(nodes) {
  const sel = $("node-select");
  if (!nodes.length) {
    selectedNodeKey = null;
    updateMarkup(sel, `<option value="">No nodes</option>`);
    return;
  }
  if (!selectedNodeKey || !nodes.some((node) => node.key === selectedNodeKey)) {
    const useful = nodes.find((node) => node.connected && (node.service_traffic || []).length)
      || nodes.find((node) => node.connected);
    selectedNodeKey = (useful || nodes[0]).key;
  }
  const html = nodes.map((node) => {
    const selected = node.key === selectedNodeKey ? " selected" : "";
    return `<option value="${escapeAttribute(node.key)}"${selected}>${escapeText(nodeName(node))}</option>`;
  }).join("");
  updateMarkup(sel, html);
}
function makeScale(domainMin, domainMax, rangeMin, rangeMax) {
  const span = Math.max(1e-9, domainMax - domainMin);
  return (v) => rangeMin + ((v - domainMin) / span) * (rangeMax - rangeMin);
}
function historyGaps(history) {
  const gaps = new Set();
  if (history.length < 2) return gaps;
  if ("gapBefore" in history[0]) {
    history.forEach((p, i) => { if (p.gapBefore) gaps.add(i - 1); });
  } else {
    const steps = history.slice(1).map((p, i) => p.t - history[i].t);
    const sorted = steps.filter(step => step > 0).sort((a, b) => a - b);
    const threshold = Math.max(15, (sorted[Math.floor(sorted.length / 2)] || 2) * 8);
    steps.forEach((step, i) => { if (step > threshold) gaps.add(i); });
  }
  return gaps;
}
function linePathGapped(pts, gapIdx, baseline) {
  let line = "", area = "", segment = "";
  // Limit each tangent to the smaller adjacent slope. This keeps every
  // Bézier segment inside the sample range, including at peaks and gaps.
  function tangent(i) {
    const a = pts[i - 1], b = pts[i], c = pts[i + 1];
    if (!a || !c || gapIdx.has(i - 1) || gapIdx.has(i) || a.x >= b.x || b.x >= c.x) return 0;
    const left = (b.y - a.y) / (b.x - a.x), right = (c.y - b.y) / (c.x - b.x);
    return left * right > 0 ? Math.sign(left) * Math.min(Math.abs(left), Math.abs(right)) : 0;
  }
  const xy = (x, y) => x.toFixed(2) + " " + y.toFixed(2);
  let startX;
  pts.forEach((p, i) => {
    if (!p) return;
    const prev = pts[i - 1];
    if (!prev || gapIdx.has(i - 1)) {
      segment = "M" + xy(p.x, p.y);
      startX = p.x;
    } else {
      const dx = (p.x - prev.x) / 3;
      segment += " C" + xy(prev.x + dx, prev.y + dx * tangent(i - 1))
        + " " + xy(p.x - dx, p.y - dx * tangent(i)) + " " + xy(p.x, p.y);
    }
    if (!pts[i + 1] || gapIdx.has(i)) {
      // A lone sample needs a round line cap to remain visible.
      line += segment + (startX === p.x ? " h0" : "");
      area += segment + " L" + xy(p.x, baseline) + " L" + xy(startX, baseline) + " Z";
    }
  });
  return {line, area};
}
function niceTicks(min, max, count) {
  if (min === max) { min = min - 1; max = max + 1; }
  const span = max - min;
  const step0 = span / count;
  const mag = Math.pow(10, Math.floor(Math.log10(step0)));
  const norm = step0 / mag;
  let step;
  if (norm < 1.5) step = 1; else if (norm < 3) step = 2; else if (norm < 7) step = 5; else step = 10;
  step *= mag;
  const start = Math.floor(min / step) * step;
  const ticks = [];
  for (let v = start; v <= max + 1e-9; v += step) if (v >= min - 1e-9) ticks.push(v);
  return ticks;
}
function niceCeil(v) {
  if (v <= 0) return 1;
  const mag = Math.pow(10, Math.floor(Math.log10(v)));
  return [1.5, 2, 3, 5, 10, 15].find((step) => step * mag > v) * mag;
}
function drawChart(svg, tipEl, history, series, fmtY, fmtAxisY, domain, gaps = historyGaps(history)) {
  const isBandwidth = svg.id === "chart-bandwidth";
  let dataMax = 0, hasData = false;
  /* Update legend with Last + Avg / Peak */
  const items = svg.closest(".chart-card").querySelectorAll(".legend .item");
  series.forEach((line, i) => {
    const item = items[i];
    if (!item) return;
    let count = 0, sum = 0, peak = 0, lastSample = null;
    for (const point of history) {
      const value = point[line.key];
      if (!Number.isFinite(value) || value === UNSET) continue;
      lastSample = point;
      count++;
      sum += value;
      peak = Math.max(peak, value);
    }
    if (count) hasData = true;
    dataMax = Math.max(dataMax, peak);
    let valEl = item.querySelector("strong");
    if (!valEl) valEl = item.appendChild(document.createElement("strong"));
    valEl.textContent = lastSample ? fmtY(lastSample[line.key]) : "—";
    valEl.title = lastSample ? "Last sample · " + fmtChartTime(lastSample.t) : "No samples";
    let statEl = item.querySelector(".stat");
    if (!statEl) {
      statEl = document.createElement("span");
      statEl.className = "stat";
      item.appendChild(statEl);
    }
    statEl.textContent = !count ? "" : isBandwidth
      ? `· avg ${fmtBpsCompact(sum / count)} · peak ${fmtBpsCompact(peak)}`
      : `(peak ${fmtAxisY(peak)})`;
  });

  // Legend wrapping changes the available plot height, especially on phones.
  const W = svg.clientWidth, H = svg.clientHeight;
  const m = {l: isBandwidth ? 74 : 56, r: 18, t: 10, b: 36};
  const pw = W - m.l - m.r, ph = H - m.t - m.b;
  if (pw <= 0 || ph <= 0) return;
  svg.setAttribute("viewBox", `0 0 ${W} ${H}`);
  const yMin = 0, yMax = niceCeil(dataMax);
  const sx = makeScale(domain.start, domain.end, m.l, m.l + pw);
  const invert = makeScale(m.l, m.l + pw, domain.start, domain.end);
  const sy = makeScale(yMin, yMax, m.t + ph, m.t);
  const tickCount = Math.max(2, Math.min(4, Math.floor(ph / 24)));
  const yticks = niceTicks(yMin, yMax, tickCount).filter((v, i, ticks) => !i || fmtAxisY(v) !== fmtAxisY(ticks[i - 1]));
  let parts = "";
  for (const tv of yticks) {
    const y = sy(tv);
    parts += `<line class="gridline" x1="${m.l}" x2="${m.l + pw}" y1="${y.toFixed(2)}" y2="${y.toFixed(2)}"/>`;
    parts += `<text class="tick" x="${m.l - 8}" y="${(y + 3.5).toFixed(2)}" text-anchor="end">${escapeText(fmtAxisY(tv))}</text>`;
  }
  const xtickCount = Math.min(6, Math.max(2, Math.floor(pw / 88)));
  const xticks = [];
  for (let i = 0; i <= xtickCount; i++) xticks.push(invert(m.l + pw * i / xtickCount));
  const multiDay = xticks.length > 1 && fmtAxisDate(xticks[0]) !== fmtAxisDate(xticks[xticks.length - 1]);
  let prevDate = null;
  for (const timestamp of xticks) {
    const x = sx(timestamp);
    const dateStr = fmtAxisDate(timestamp);
    const timeStr = fmtAxisTime(timestamp);
    const showDate = multiDay && dateStr !== prevDate;
    prevDate = dateStr;
    parts += `<text class="tick" x="${x.toFixed(2)}" y="${(m.t + ph + 16).toFixed(2)}" text-anchor="middle">${escapeText(timeStr)}${showDate ? `<tspan x="${x.toFixed(2)}" dy="13">${escapeText(dateStr)}</tspan>` : ""}</text>`;
  }
  parts += `<line class="axis" x1="${m.l}" x2="${m.l + pw}" y1="${(m.t + ph).toFixed(2)}" y2="${(m.t + ph).toFixed(2)}"/>`;

  if (!hasData) {
    parts = `<text x="${W / 2}" y="${H / 2}" text-anchor="middle" class="tick">No samples in this interval</text>`;
  }
  for (const s of series) {
    const pts = history.map((p) => {
      const v = p[s.key];
      if (v === UNSET || v == null) return null;
      return {x: sx(p.t), y: sy(v)};
    });
    const color = `var(${s.colorVar})`;
    const path = linePathGapped(pts, gaps, m.t + ph);
    const fill = svg.id + "-" + s.key;
    parts += `<defs><linearGradient id="${fill}" x2="0" y2="1"><stop stop-color="${color}" stop-opacity=".14"/><stop offset="1" stop-color="${color}" stop-opacity="0"/></linearGradient></defs>`
      + `<path fill="url(#${fill})" d="${path.area}"/><path class="series" stroke="${color}"${s.dashed ? ' stroke-dasharray="5 4"' : ""} d="${path.line}"/>`;
  }
  parts += `<line class="crosshair" data-crosshair x1="0" x2="0" y1="${m.t}" y2="${m.t + ph}"/>`;
  for (const s of series) {
    parts += `<circle class="hover-dot" data-hover-dot="${s.key}" r="4" fill="var(${s.colorVar})" cx="0" cy="0"/>`;
  }
  parts += `<rect class="hover-hit" x="${m.l}" y="${m.t}" width="${pw}" height="${ph}"/>`;
  parts += `<rect class="zoom-selection" x="0" y="${m.t}" width="0" height="${ph}"/>`;
  svg.innerHTML = parts;
  tipEl.style.display = "none";

  const chx = svg.querySelector("[data-crosshair]");
  const hit = svg.querySelector(".hover-hit");
  const hoverDots = new Map(series.map((s) => [s.key, svg.querySelector(`[data-hover-dot="${s.key}"]`)]));

  function move(ev) {
    if (!history.length) return;
    const rect = svg.getBoundingClientRect();
    const px = (ev.clientX - rect.left) / rect.width * W;
    let best = 0, bd = Infinity;
    for (let i = 0; i < history.length; i++) {
      const d = Math.abs(sx(history[i].t) - px);
      if (d < bd) { bd = d; best = i; }
    }
    const sample = history[best];
    const x = sx(sample.t);
    chx.setAttribute("x1", x);
    chx.setAttribute("x2", x);
    chx.style.opacity = 1;
    const rows = series.map((sp) => {
      const v = sample[sp.key];
      const dot = hoverDots.get(sp.key);
      if (dot) {
        if (v === UNSET || v == null) {
          dot.style.opacity = 0;
        } else {
          dot.setAttribute("cx", x);
          dot.setAttribute("cy", sy(v));
          dot.style.opacity = 1;
        }
      }
      const valTxt = (v === UNSET || v == null) ? "no data" : fmtY(v);
      return `<div class="row"><span class="name"><span class="key" style="background:var(${sp.colorVar})"></span>${escapeText(sp.name)}</span><span class="val">${escapeText(valTxt)}</span></div>`;
    }).join("");
    tipEl.innerHTML = `<div class="t-head">${escapeText(fmtChartTime(sample.t))}</div>${rows}`;
    tipEl.style.display = "block";
    const tw = tipEl.offsetWidth, th = tipEl.offsetHeight;
    let tx = ev.clientX - rect.left + 12, ty = ev.clientY - rect.top - th - 10;
    if (tx + tw > rect.width) tx = ev.clientX - rect.left - tw - 12;
    if (ty < 0) ty = ev.clientY - rect.top + 12;
    tipEl.style.left = Math.max(0, tx) + "px";
    tipEl.style.top = Math.max(0, Math.min(ty, rect.height - th)) + "px";
  }
  function leave() {
    chx.style.opacity = 0;
    hoverDots.forEach((dot) => { if (dot) dot.style.opacity = 0; });
    tipEl.style.display = "none";
  }
  const selection = svg.querySelector(".zoom-selection");
  function plotX(event) {
    const rect = svg.getBoundingClientRect();
    return Math.max(m.l, Math.min(m.l + pw, (event.clientX - rect.left) / rect.width * W));
  }
  svg.onpointerdown = (event) => {
    if (event.button !== 0 || !event.target.closest(".hover-hit")) return;
    chartDragging = {cid: svg.id, start: plotX(event), invert};
    svg.setPointerCapture(event.pointerId);
    leave();
  };
  svg.onpointermove = (event) => {
    if (chartDragging?.cid !== svg.id) { if (event.target === hit) move(event); else leave(); return; }
    chartDragging.end = plotX(event);
    selection.setAttribute("x", Math.min(chartDragging.start, chartDragging.end));
    selection.setAttribute("width", Math.abs(chartDragging.end - chartDragging.start));
  };
  svg.onpointerup = (event) => {
    if (chartDragging?.cid !== svg.id) return;
    const drag = chartDragging;
    drag.end = plotX(event);
    chartDragging = null;
    selection.setAttribute("width", 0);
    if (svg.hasPointerCapture(event.pointerId)) svg.releasePointerCapture(event.pointerId);
    if (Math.abs(drag.end - drag.start) >= 5) {
      setChartView(svg.id, drag.invert(Math.min(drag.start, drag.end)), drag.invert(Math.max(drag.start, drag.end)));
    }
  };
  svg.onpointercancel = () => { chartDragging = null; selection.setAttribute("width", 0); };
  svg.onpointerleave = leave;
  svg.ondblclick = () => resetChart(svg.id);
  /* Do not hijack normal vertical page scrolling; zoom only with a modifier key. */
  svg.onwheel = (event) => {
    if (!(event.ctrlKey || event.metaKey || event.shiftKey)) return;
    event.preventDefault();
    if (chartDragging || pollInFlight) return;
    const anchor = invert(plotX(event));
    const factor = event.deltaY < 0 ? 0.75 : 1 / 0.75;
    const span = Math.min(MAX_HISTORY_SECONDS, Math.max(1, (domain.end - domain.start) * factor));
    const fraction = (anchor - domain.start) / (domain.end - domain.start);
    const now = Number(currentData?.now) || Date.now() / 1000;
    const end = Math.min(now, Math.max(now - MAX_HISTORY_SECONDS + span, anchor + (1 - fraction) * span));
    setChartView(svg.id, end - span, end);
  };
}

/* Polling & snapshot merging */
let currentData = null;
let historyCursor = null;
let pollInFlight = false;
let pollPending = false;
let pollTimer = null;
let pollGeneration = 0;

function compactHistory(points) {
  if (points.length <= HISTORY_HIGH_WATER) return points;
  const compacted = [];
  const last = points.length - 1;
  for (let i = 0; i < HISTORY_COMPACT_TO; i++) {
    compacted.push(points[Math.round(i * last / (HISTORY_COMPACT_TO - 1))]);
  }
  return compacted;
}
function mergeHistory(previous, updates, rangeSeconds, now) {
  let merged;
  if (!previous || !previous.length) {
    merged = (updates || []).slice();
  } else if (!updates || !updates.length) {
    merged = previous.slice();
  } else if (updates[0].t > previous[previous.length - 1].t) {
    merged = previous.concat(updates);
  } else {
    const byTimestamp = new Map(previous.map((point) => [point.t, point]));
    updates.forEach((point) => byTimestamp.set(point.t, point));
    merged = Array.from(byTimestamp.values()).sort((a, b) => a.t - b.t);
  }
  if (rangeSeconds != null) {
    const cutoff = now - rangeSeconds;
    merged = merged.filter((point) => point.t >= cutoff && point.t <= now);
  }
  return compactHistory(merged);
}
function mergeSnapshot(previous, update) {
  if (!previous || update.history_mode !== "delta") return update;
  const previousNodes = new Map((previous.nodes || []).map((node) => [node.key, node]));
  const now = Number(update.now) || Date.now() / 1000;
  // Drop expired samples before compaction can thin out individual nodes
  // differently in a long-running live chart. A zoomed window stays fixed.
  const trafficRange = chartViews["chart-bandwidth"] ? MAX_HISTORY_SECONDS : chartRanges["chart-bandwidth"];
  update.nodes = (update.nodes || []).map((node) => {
    const old = previousNodes.get(node.key);
    if (!old) return node;
    node.history = mergeHistory(old.history, node.history, MAX_HISTORY_SECONDS, now);
    const oldTraffic = old.traffic_history || {};
    const newTraffic = node.traffic_history || {};
    const currentServices = new Set((node.service_traffic || []).map((service) => service.service));
    const names = new Set([...Object.keys(oldTraffic), ...Object.keys(newTraffic)]);
    node.traffic_history = {};
    names.forEach((name) => {
      const history = mergeHistory(oldTraffic[name], newTraffic[name], trafficRange, now);
      if (history.length || currentServices.has(name)) node.traffic_history[name] = history;
    });
    return node;
  });
  return update;
}
function resetHistoryAndPoll() {
  historyCursor = null;
  refresh();
}
function refresh() {
  pollGeneration++;
  clearTimeout(pollTimer);
  poll();
}

let paused = false;
function updateTime() {
  $("updated").textContent = requestError
    ? "Update failed"
    : currentData ? (paused ? "" : "Updated ") + fmtAxisTime(currentData.now) : "Waiting";
}
$("pause").addEventListener("click", () => {
  paused = !paused;
  $("pause").setAttribute("aria-pressed", String(paused));
  $("pause").setAttribute("aria-label", paused ? "Resume auto-refresh" : "Pause auto-refresh");
  $("pause").title = paused ? "Resume auto-refresh" : "Pause auto-refresh (2s)";
  $("pause").querySelector("use").setAttribute("href", paused ? "#icon-play" : "#icon-pause");
  updateTime();
  clearTimeout(pollTimer);
  if (!paused && !pollInFlight) poll();
});

/* Pagination */
function createPager(navId, prefix, size, filters, renderList) {
  let page = 0;
  const prev = $(prefix + "-prev"), next = $(prefix + "-next");
  function go(index) {
    page = index;
    if (currentData) renderList(currentData);
  }
  prev.onclick = () => go(page - 1);
  next.onclick = () => go(page + 1);
  for (const id of filters) $(id).addEventListener("input", () => go(0));
  return {
    reset: () => go(0),
    slice: (items) => {
      const pages = Math.max(1, Math.ceil(items.length / size));
      page = Math.max(0, Math.min(page, pages - 1));
      const start = page * size, visible = items.slice(start, start + size);
      $(navId).hidden = pages <= 1;
      $(prefix + "-range").textContent = items.length ? `${start + 1}–${start + visible.length} of ${items.length}` : "0";
      $(prefix + "-number").textContent = `${page + 1} / ${pages}`;
      prev.disabled = page === 0;
      next.disabled = page === pages - 1;
      return {start, visible};
    },
  };
}
const eventPager = createPager("event-pages", "event", 12, ["event-node", "event-search"], renderEvents);
const servicePager = createPager("service-pagination", "service-page", 10, ["svc-search", "svc-activity"], renderServices);

/* Alerts & Events */
const eventLevels = {info: "Info", warn: "Warning", error: "Error"};
function currentAlerts(data) {
  const map = data.flow_map, alerts = [];
  for (const node of data.nodes) {
    if (data.entry_connected && !node.connected) {
      alerts.push({name: nodeName(node), reason: node.last_error || "No service report", level: "error"});
    }
  }
  for (const node of map.nodes) {
    const issues = [];
    if (node.stale && data.entry_connected) {
      issues.push("Topology report expired");
    } else {
      if (node.available != null && node.available < 0.3) issues.push(Math.round(node.available * 100) + "% headroom");
      for (const [label, delay] of [["Control", node.control_queue_delay_us], ["TCP", node.transfer_tcp_queue_delay_us], ["UDP", node.transfer_udp_queue_delay_us]]) {
        if (delay !== UNSET && delay >= 10000) issues.push(label + " queue " + fmtUs(delay));
      }
    }
    if (issues.length) {
      alerts.push({name: node.node_id, reason: issues.join(" · "), level: node.state === "critical" ? "error" : "warn", type: "node", id: node.node_id});
    }
  }
  for (const link of map.links) {
    if (link.stale && link.completed > 0 && !map.topology_stale) {
      alerts.push({name: link.source + " → " + link.destination, reason: "No recent probe reply", level: "warn", type: "link", id: link.id});
      continue;
    }
    if (!["critical", "warning"].includes(link.state)) continue;
    const reason = [
      link.usable ? "" : "Unusable",
      link.loss_rate >= 0.01 ? (link.loss_rate * 100).toFixed(1) + "% loss" : "",
      link.rtt_ms >= 200 ? "RTT " + link.rtt_ms.toFixed(1) + " ms" : "",
      link.jitter_ms >= 50 ? "Jitter " + link.jitter_ms.toFixed(1) + " ms" : "",
    ];
    alerts.push({
      name: link.source + " → " + link.destination,
      reason: reason.filter(Boolean).join(" · "),
      level: link.state === "critical" ? "error" : "warn",
      type: "link",
      id: link.id,
    });
  }
  if (!data.entry_connected) alerts.push({name: "Entry", reason: data.entry_error || "Disconnected", level: "error"});
  if (map.partial) alerts.push({name: "Collection", reason: "Incomplete flow reports", level: "warn"});
  return alerts.sort((a, b) => Number(b.level === "error") - Number(a.level === "error"));
}
function renderAlerts(data) {
  const alerts = currentAlerts(data);
  const badge = $("alert-badge");
  badge.hidden = !alerts.length;
  badge.textContent = alerts.length;
  const errors = alerts.filter(item => item.level === "error").length;
  const warnings = alerts.length - errors;
  badge.dataset.level = errors ? "error" : "warn";
  if (currentView === "overview") {
    const first = alerts[0];
    $("incident").hidden = !first;
    if (first) {
      $("incident").dataset.level = badge.dataset.level;
      $("incident-count").textContent = [
        errors && (errors === 1 ? "1 error" : errors + " errors"),
        warnings && (warnings === 1 ? "1 warning" : warnings + " warnings"),
      ].filter(Boolean).join(" · ");
      $("incident-text").textContent = first.name + " · " + first.reason;
    }
    return;
  }
  if (currentView !== "events") return;
  $("alert-count").textContent = alerts.length + " current";
  const html = alerts.map((item) => {
    const tag = item.type ? "button" : "div";
    const action = item.type ? `type="button" data-inspect="${item.type}" data-id="${escapeAttribute(item.id)}"` : "";
    return `<${tag} ${action} class="alert-row"><span class="severity ${item.level}">${eventLevels[item.level]}</span>`
      + `<strong class="mono" style="font-size:12px">${escapeText(item.name)}</strong><span>${escapeText(item.reason)}</span>${item.type ? '<span class="more">Inspect →</span>' : ""}</${tag}>`;
  }).join("") || `<div class="empty">${data.entry_connected && data.nodes.length ? "No active alerts in reported data" : "No current reports"}</div>`;
  updateMarkup($("alerts"), html);
}

document.querySelector("main").addEventListener("click", (event) => {
  const target = event.target.closest("[data-inspect]");
  if (!target) return;
  selectFlow(target.dataset.inspect, target.dataset.id);
  const inspect = () => {
    const panel = $("flow-inspector");
    panel.focus({preventScroll: true});
    panel.scrollIntoView({block: "center"});
  };
  if (currentView === "topology") inspect();
  else {
    window.addEventListener("hashchange", inspect, {once: true});
    location.hash = "topology";
  }
});

const levelPills = $("event-level-pills");
levelPills.onclick = (event) => {
  const btn = event.target.closest("button[data-level]");
  if (!btn || btn.getAttribute("aria-pressed") === "true") return;
  for (const other of levelPills.children) other.setAttribute("aria-pressed", String(other === btn));
  eventPager.reset();
};
$("event-list").addEventListener("click", async (event) => {
  const btn = event.target.closest(".copy-btn");
  if (!btn) return;
  const text = btn.dataset.copy || "";
  try {
    await navigator.clipboard.writeText(text);
    btn.title = "Copy event";
    btn.classList.add("copied");
    btn.querySelector("use").setAttribute("href", "#icon-check");
    setTimeout(() => {
      btn.classList.remove("copied");
      btn.querySelector("use").setAttribute("href", "#icon-copy");
    }, 1200);
  } catch (_) {
    const selection = window.getSelection();
    selection.selectAllChildren(btn.closest(".event-row"));
    btn.title = "Copy unavailable. Use Ctrl+C or Command+C to copy the selected event.";
  }
});

function nodeFilterValue(picker, nodes, events = []) {
  const selected = picker.value;
  const names = [...new Set([...nodes.map(nodeName), ...events.map(e => e.node_id), selected].filter(Boolean))].sort();
  const options = '<option value="">All nodes</option>' + names.map((name) =>
    `<option value="${escapeAttribute(name)}">${escapeText(name)}</option>`
  ).join("");
  if (updateMarkup(picker, options)) picker.value = selected;
  return selected;
}

function renderEvents(data) {
  const events = data.events || [];
  const selected = nodeFilterValue($("event-node"), data.nodes, events);
  const query = $("event-search").value.trim().toLowerCase(), level = levelPills.querySelector('[aria-pressed="true"]').dataset.level;
  const matches = events.filter((e) =>
    (!selected || selected === e.node_id)
    && (!level || (level === "issues" ? e.level !== "info" : e.level === level))
    && (!query || [e.code, e.detail, e.node_id].some((s) => s.toLowerCase().includes(query)))
  );
  const {visible} = eventPager.slice(matches);
  const activeNodes = new Set(data.flow_map.nodes.map((node) => node.node_id));
  const supported = data.nodes.filter((n) => n.journal_dropped != null);
  const overwritten = supported.reduce((sum, n) => sum + n.journal_dropped, 0);
  $("event-count").textContent = matches.length + " of " + events.length;
  const rows = visible.map((e) => {
    const seconds = e.time_ms / 1000;
    const copyText = `${fmtChartTime(seconds)} [${e.level.toUpperCase()}] ${e.node_id} ${e.code}: ${e.detail} (#${e.seq})`;
    return `<div class="event-row">
      <time title="${escapeAttribute(new Date(e.time_ms).toLocaleString())}">${fmtAxisDate(seconds)} <b>${fmtAxisTime(seconds)}</b></time>
      <span class="severity ${e.level}">${eventLevels[e.level]}</span>
      ${activeNodes.has(e.node_id) ? `<button type="button" class="inspect-node" data-inspect="node" data-id="${escapeAttribute(e.node_id)}" title="Inspect node">${escapeText(e.node_id)}</button>` : `<strong class="mono" style="font-size:12px">${escapeText(e.node_id)}</strong>`}
      <code class="event-code" title="${escapeAttribute(e.code)}">${escapeText(e.code)}</code>
      <span>${escapeText(e.detail)}</span>
      <span class="event-actions"><span class="event-seq" title="Instance ${escapeAttribute(e.instance)} · uptime ${fmtUptime(e.uptime_ms / 1000)}">#${escapeText(e.seq)}</span><button type="button" class="copy-btn" data-copy="${escapeAttribute(copyText)}" title="Copy event" aria-label="Copy event"><svg class="icon" aria-hidden="true"><use href="#icon-copy"/></svg></button></span>
    </div>`;
  }).join("") || `<div class="empty">${data.events === null ? "Loading events…" : events.length ? "No matching events" : supported.length ? "No events recorded" : "No journal reports received"}</div>`;
  updateMarkup($("event-list"), rows);
  $("event-note").textContent = `Node local clocks shown in your time zone · Latest 512 collected events · ${supported.length}/${data.nodes.length} nodes with journals`
    + (overwritten ? ` · ${overwritten} entries overwritten in node buffers since startup` : "");
}

/* Link quality: one directed measurement per point. */
const matrixBody = $("matrix-body");
const scatter = $("link-scatter");
const matrixTip = $("matrix-tooltip");
const matrixLinkIndex = new Map();
const matrixPairIndex = new Map();
let linkScatterFilter = "all";
let activeLink = null;

function reverseLink(link) {
  return matrixPairIndex.get(JSON.stringify([link.destination, link.source]));
}

function linkMetricTone(link, key) {
  if (link.stale) return "";
  if (key === "loss_rate") return link.loss_rate >= 0.1 ? "critical" : link.loss_rate >= 0.01 ? "warning" : "";
  if (key === "rtt_ms" && link.rtt_ms >= 200 || key === "jitter_ms" && link.jitter_ms >= 50) return "warning";
  return "";
}

function positionMatrixTooltip(target) {
  const rect = target.querySelector(".scatter-dot")?.getBoundingClientRect() || target.getBoundingClientRect();
  const width = matrixTip.offsetWidth, height = matrixTip.offsetHeight;
  const right = rect.right + 12;
  const left = right + width <= innerWidth - 8 ? right : rect.left - width - 12;
  const above = rect.top - height - 12;
  const y = left >= 8 ? rect.top - height / 2 : above >= 8 ? above : rect.bottom + 12;
  matrixTip.style.left = Math.max(8, Math.min(innerWidth - width - 8, left)) + "px";
  matrixTip.style.top = Math.max(8, Math.min(innerHeight - height - 8, y)) + "px";
}

function showMatrixTooltip(target) {
  const link = matrixLinkIndex.get(target.dataset.id);
  if (!link) return;
  const reverse = reverseLink(link);
  const columns = reverse ? [link, reverse] : [link];
  const rows = [
    ["RTT", "rtt_ms"], ["Loss", "loss_rate"], ["Jitter", "jitter_ms"],
    ["PMTU", "mtu"], ["Quality score", "quality_score"], ["Last probe", "age_s"],
  ];
  const heading = `${escapeText(link.source)} → ${escapeText(link.destination)}`;
  const headers = reverse ? '<span></span><span class="col-head">Forward</span><span class="col-head rev">Reverse</span>' : "";
  const cells = rows.map(([name, key]) => `<span class="metric-name">${name}</span>`
    + columns.map((l) => {
      const value = key === "age_s" ? fmtAge(l.age_s) : linkValue(l, key);
      return `<span class="metric-val ${linkMetricTone(l, key)}">${escapeText(value)}</span>`;
    }).join("")).join("");
  const routes = link.route_ids?.length || 0;
  const note = routes ? `<div class="matrix-tooltip-note">${routes} active route${routes === 1 ? "" : "s"}</div>` : "";
  updateMarkup(matrixTip, `<div class="matrix-tooltip-head"><span>${heading}</span>${statePill(link.stale ? "stale" : link.state)}</div>`
    + `<div class="matrix-tooltip-grid${reverse ? "" : " single"}">${headers}${cells}</div>` + note);
  if (activeLink !== target) {
    hideMatrixTooltip();
    activeLink = target;
    target.setAttribute("aria-describedby", "matrix-tooltip");
    if (scatter.contains(target)) {
      target.classList.add("hovered");
      scatter.classList.add("highlighting");
      const other = reverse && scatter.querySelector(`[data-id="${CSS.escape(reverse.id)}"]`);
      if (other) {
        other.classList.add("reverse-highlight");
        const a = target.transform.baseVal.getItem(0).matrix, b = other.transform.baseVal.getItem(0).matrix;
        const dx = b.e - a.e, dy = b.f - a.f;
        const bend = Math.min(0.22, 28 / (Math.hypot(dx, dy) || 1));
        const x = (a.e + b.e) / 2 - dy * bend;
        const y = (a.f + b.f) / 2 - Math.abs(dx) * bend;
        scatter.querySelector(".reverse-arc").setAttribute("d", `M${a.e},${a.f} Q${x},${y} ${b.e},${b.f}`);
      }
    }
  }
  matrixTip.hidden = false;
  positionMatrixTooltip(target);
}

function hideMatrixTooltip() {
  if (!activeLink) return;
  activeLink.removeAttribute("aria-describedby");
  activeLink.classList.remove("hovered");
  activeLink = null;
  scatter.classList.remove("highlighting");
  scatter.querySelector(".reverse-highlight")?.classList.remove("reverse-highlight");
  scatter.querySelector(".reverse-arc")?.removeAttribute("d");
  matrixTip.hidden = true;
}

matrixBody.addEventListener("pointerover", (ev) => {
  if (ev.pointerType === "touch") return;
  const target = ev.target.closest("[data-id]");
  if (!target) hideMatrixTooltip();
  else if (activeLink !== target) showMatrixTooltip(target);
});
matrixBody.addEventListener("pointerleave", hideMatrixTooltip);
matrixBody.addEventListener("focusin", (ev) => {
  if (ev.target.matches("[data-id]:focus-visible")) showMatrixTooltip(ev.target);
});
matrixBody.addEventListener("focusout", hideMatrixTooltip);
matrixBody.addEventListener("click", hideMatrixTooltip);
matrixBody.addEventListener("keydown", (ev) => {
  if ((ev.key === "Enter" || ev.key === " ") && ev.target.matches(".scatter-point")) {
    ev.preventDefault();
    ev.target.dispatchEvent(new MouseEvent("click", {bubbles: true}));
  }
});
document.addEventListener("keydown", (ev) => {
  if (ev.key === "Escape") hideMatrixTooltip();
});
window.addEventListener("scroll", () => {
  if (activeLink?.matches(":focus-visible")) positionMatrixTooltip(activeLink);
  else hideMatrixTooltip();
}, {passive: true});

$("link-filter").addEventListener("click", (ev) => {
  const btn = ev.target.closest("button[data-filter]");
  if (!btn || btn.getAttribute("aria-pressed") === "true") return;
  hideMatrixTooltip();
  linkScatterFilter = btn.dataset.filter;
  $("link-filter").querySelectorAll("button").forEach((b) => b.setAttribute("aria-pressed", String(b === btn)));
  if (currentData) renderMatrix(currentData.flow_map);
});

function scatterData(links, issuesOnly) {
  const measured = [], unavailable = [];
  let maxRtt = 0, maxLoss = 0, issues = 0;
  for (const link of links) {
    if (link.stale || link.state === "unknown" || !Number.isFinite(link.rtt_ms) || !Number.isFinite(link.loss_rate)) {
      unavailable.push(link);
      issues++;
      continue;
    }
    // Keep the axes fixed when switching between All and Issues.
    maxRtt = Math.max(maxRtt, link.rtt_ms);
    maxLoss = Math.max(maxLoss, link.loss_rate * 100);
    const issue = !link.usable || link.state !== "good";
    if (issue) issues++;
    if (issue || !issuesOnly) measured.push(link);
  }
  return {measured, unavailable, maxRtt, maxLoss, issues};
}

function scatterPlot({measured, maxRtt, maxLoss}, width, height) {
  const left = 52, right = width - 20, top = 16, bottom = height - 44;
  const pw = right - left, ph = bottom - top;
  const xMax = Math.max(300, niceCeil(maxRtt * 1.05));
  const yMax = Math.min(100, Math.max(15, niceCeil(maxLoss * 1.05)));
  // Keep the full focus ring inside the plot, including at zero loss.
  const inset = 14;
  const sx = (rtt) => left + inset + (pw - 2 * inset) * rtt / xMax;
  const sy = (loss) => bottom - inset - (ph - 2 * inset) * Math.pow(Math.max(0, loss / yMax), 0.38);
  const x200 = sx(200), y1 = sy(1), y10 = sy(10);
  const zone = (tone, x, y, w, h) => `<rect class="zone-${tone}" x="${x}" y="${y}" width="${w}" height="${h}"/>`;
  let parts = zone("critical", left, top, pw, y10 - top)
    + zone("warning", left, y10, pw, y1 - y10)
    + zone("warning", x200, y1, right - x200, bottom - y1)
    + zone("good", left, y1, x200 - left, bottom - y1);

  // Thresholds are labelled on the axes, leaving the plot clear for link names.
  const xticks = niceTicks(0, xMax, Math.min(7, Math.max(2, Math.floor(pw / 64))));
  const xLabels = [200, ...xticks.filter((v) => Math.abs(sx(v) - x200) >= 32 && sx(xMax) - sx(v) >= 32), xMax];
  for (const value of xLabels) {
    const x = sx(value), tone = value === 200 ? "warning" : "";
    parts += `<line class="${tone ? "threshold warning" : "gridline"}" x1="${x}" x2="${x}" y1="${top}" y2="${bottom}"/>`
      + `<text class="tick ${tone}" x="${x}" y="${bottom + 18}" text-anchor="middle">${value}</text>`;
  }
  const yTicks = [0, 1, 5, 10, 25, 50].filter((v) => sy(v) - sy(yMax) >= 16);
  for (const value of [...yTicks, yMax]) {
    const y = sy(value), tone = value === 10 ? "critical" : value === 1 ? "warning" : "";
    parts += `<line class="${tone ? "threshold " + tone : "gridline"}" x1="${left}" x2="${right}" y1="${y}" y2="${y}"/>`
      + `<text class="tick ${tone}" x="${left - 8}" y="${y + 4}" text-anchor="end">${value}%</text>`;
  }
  parts += `<path class="axis" fill="none" d="M${left} ${top}V${bottom}H${right}"/>`
    + `<text class="axis-title" x="${left + pw / 2}" y="${height - 4}" text-anchor="middle">RTT (ms)</text>`
    + `<text class="axis-title" transform="rotate(-90)" x="${-(top + ph / 2)}" y="11" text-anchor="middle">Loss (nonlinear scale)</text>`
    + '<path class="reverse-arc"/>';

  // Reserve space for high-priority measurements first, then paint them last.
  const rank = {critical: 2, warning: 1, good: 0};
  const ordered = [...measured].sort((a, b) => rank[b.state] - rank[a.state]
    || Number(!!b.route_ids?.length) - Number(!!a.route_ids?.length) || a.id.localeCompare(b.id));
  const points = [], occupied = new Map();
  function* nearby(x, y) {
    const col = Math.floor(x / 20), row = Math.floor(y / 20);
    for (let i = col - 1; i <= col + 1; i++) {
      for (let j = row - 1; j <= row + 1; j++) {
        const cell = occupied.get(i + ":" + j);
        if (cell) yield* cell;
      }
    }
  }
  // Bound the radial offset to 20 px, including diagonals. Try the true position first.
  const offsets = [[0, 0]];
  for (const d of [8, 14, 20]) {
    offsets.push([d, 0], [-d, 0], [0, -d], [0, d]);
    if (d < 20) offsets.push([d, -d], [-d, -d], [d, d], [-d, d]);
  }
  for (const link of ordered) {
    const x = sx(link.rtt_ms), y = sy(link.loss_rate * 100);
    const routed = !!link.route_ids?.length;
    const point = {link, x, y, routed, radius: routed ? 10 : 7, hitRadius: 12};
    let bestGap = -Infinity;
    for (const [dx, dy] of offsets) {
      const cx = x + dx, cy = y + dy;
      if (cx < left + 12 || cx > right - 12 || cy < top + 12 || cy > bottom - 12) continue;
      if ((cx < x200) !== (x < x200) || (cy > y1) !== (y > y1) || (cy > y10) !== (y > y10)) continue;
      if (dy && (Math.abs(cy - y1) < 10 || Math.abs(cy - y10) < 10)) continue;
      // Prefer clear markers, then the smallest overlap within the displacement budget.
      let gap = Infinity;
      for (const p of nearby(cx, cy)) {
        gap = Math.min(gap, Math.hypot(cx - p.x, cy - p.y) - point.radius - p.radius);
        if (gap <= bestGap) break;
      }
      if (gap <= bestGap) continue;
      bestGap = gap;
      point.x = cx;
      point.y = cy;
      if (gap >= 0) break;
    }
    // Avoid covering a neighbor's center with a transparent hit target.
    if (bestGap < 0) {
      for (const p of nearby(point.x, point.y)) {
        const hit = Math.max(5, Math.floor(Math.hypot(point.x - p.x, point.y - p.y)) - 1);
        point.hitRadius = Math.min(point.hitRadius, hit);
        p.hitRadius = Math.min(p.hitRadius, hit);
      }
    }
    const key = Math.floor(point.x / 20) + ":" + Math.floor(point.y / 20);
    if (!occupied.has(key)) occupied.set(key, []);
    occupied.get(key).push(point);
    points.push(point);
  }

  const labels = [];
  // Even a phone has room for several vertically staggered warning labels.
  const limit = Math.min(12, Math.max(6, Math.floor(pw / 56)));
  for (const p of points) {
    if (labels.length >= limit) break;
    if (!p.routed && p.link.state === "good") continue;
    const text = `${p.link.source} → ${p.link.destination}`;
    const w = text.length * 7 + 4;
    if (w + 16 > pw) continue;
    const shifts = p.link.state === "good" ? [0, -20, 20] : [0, -20, 20, -40, 40, -60, 60];
    for (const dy of shifts) {
      const sides = [16, -16 - w];
      if (dy) sides.push(-w / 2);
      for (const dx of sides) {
        const x = p.x + dx, y = p.y + dy;
        if (x < left + 4 || x + w > right - 4 || y < top + 9 || y > bottom - 9) continue;
        if (labels.some((b) => x < b.end + 6 && x + w > b.x - 6 && Math.abs(y - b.y) < 18)) continue;
        if (points.some((q) => q.x > x - 12 && q.x < x + w + 12 && Math.abs(q.y - y) < 17)) continue;
        labels.push({x, y, end: x + w});
        const end = Math.max(dx, Math.min(0, dx + w));
        p.leader = dy ? `<path class="scatter-leader" d="M0 0L${end} ${dy}"/>` : "";
        p.label = `<text class="scatter-label" x="${dx + 2}" y="${dy + 4}">${escapeText(text)}</text>`;
        break;
      }
      if (p.label) break;
    }
  }
  for (const {link, x, y, routed, label, leader, hitRadius} of points.reverse()) {
    const aria = `${link.source} to ${link.destination}, ${link.state}, RTT ${linkValue(link, "rtt_ms")}, loss ${linkValue(link, "loss_rate")}${routed ? ", active route" : ""}`;
    const marker = link.state === "good" ? '<circle class="scatter-dot" r="5"/>'
      : `<rect class="scatter-dot" x="-5" y="-5" width="10" height="10" rx="${link.state === "warning" ? 1 : 2}" transform="rotate(${link.state === "warning" ? 45 : 0})"/>`;
    parts += `<g class="scatter-point ${escapeAttribute(link.state)}" transform="translate(${x.toFixed(2)} ${y.toFixed(2)})" data-inspect="link" data-id="${escapeAttribute(link.id)}" role="button" tabindex="0" aria-label="${escapeAttribute(aria)}">`
      + `<circle class="scatter-hit" r="${hitRadius}"/>`
      + (routed ? '<circle class="scatter-route-ring" r="8.5"/>' : "")
      + (leader || "") + marker + (label || "") + "</g>";
  }
  return parts;
}

function renderMatrix(map) {
  const width = scatter.clientWidth, height = scatter.clientHeight;
  if (!width || !height) return;
  const focused = matrixBody.contains(document.activeElement) ? document.activeElement.dataset.id : null;
  const active = activeLink?.dataset.id;
  matrixLinkIndex.clear();
  matrixPairIndex.clear();
  for (const link of map.links) {
    matrixLinkIndex.set(link.id, link);
    matrixPairIndex.set(JSON.stringify([link.source, link.destination]), link);
  }

  const onlyIssues = linkScatterFilter === "issues";
  const data = scatterData(map.links, onlyIssues);
  const total = map.links.length;
  const summary = `${total} link${total === 1 ? "" : "s"}`;
  const count = onlyIssues ? `${data.issues} of ${summary}`
    : total ? `${summary} · ${data.issues} issue${data.issues === 1 ? "" : "s"}` : summary;
  if ($("matrix-scale").textContent !== count) $("matrix-scale").textContent = count;

  const unavailable = $("scatter-unmeasured");
  unavailable.hidden = !data.unavailable.length;
  updateMarkup(unavailable, unavailable.hidden ? "" : `<span>Unmeasured or stale (${data.unavailable.length})</span>`
    + data.unavailable.map((link) =>
      `<button type="button" class="scatter-unmeasured-pill" data-inspect="link" data-id="${escapeAttribute(link.id)}">${escapeText(link.source)} → ${escapeText(link.destination)}</button>`
    ).join(""));

  scatter.setAttribute("viewBox", `0 0 ${width} ${height}`);
  const empty = map.nodes.length < 2 ? "Two nodes needed to compare links"
    : onlyIssues && total && !data.issues ? "No current link issues"
    : onlyIssues && total > data.unavailable.length ? "No measured issues" : "No current measurements";
  updateMarkup(scatter, data.measured.length ? scatterPlot(data, width, height)
    : `<text x="${width / 2}" y="${height / 2}" text-anchor="middle" class="tick">${empty}</text>`);

  // A live snapshot may replace the SVG or move a focused link into the stale list.
  const find = (id) => matrixBody.querySelector(`[data-id="${CSS.escape(id)}"]`);
  if (focused && !matrixBody.contains(document.activeElement)) {
    (find(focused) || $("link-filter").querySelector('[aria-pressed="true"]')).focus({preventScroll: true});
  }
  if (active) {
    const target = find(active);
    if (target) showMatrixTooltip(target);
    else hideMatrixTooltip();
  }
}

new ResizeObserver(() => {
  if (currentData && ["topology", "analytics"].includes(currentView)) renderMatrix(currentData.flow_map);
}).observe(scatter);


function renderRanks(nodes) {
  const groups = new Map(), by = $("rank-by").value;
  for (const node of nodes.filter((n) => n.connected)) {
    for (const item of node.service_traffic) {
      const name = by === "node" ? nodeName(node) : by === "protocol" ? item.protocol.toUpperCase() : nodeName(node) + " · " + item.service;
      const group = groups.get(name) || {name, rx: 0, tx: 0};
      group.rx += item.rx_bytes_per_second;
      group.tx += item.tx_bytes_per_second;
      groups.set(name, group);
    }
  }
  const top = [...groups.values()].sort((a, b) => (b.rx + b.tx) - (a.rx + a.tx)).slice(0, 5);
  const peak = top.length ? Math.max(1, top[0].rx + top[0].tx) : 1;
  $("ranking").innerHTML = top.map(({name, rx, tx}, i) =>
    `<div class="rank">
      <span class="rank-badge">${i + 1}</span>
      <span class="rank-title" title="${escapeAttribute(name)}">${escapeText(name)}</span>
      <span class="rank-total">${fmtBps(rx + tx)}</span>
      <span class="rank-sub"><span>RX <b>${fmtBpsCompact(rx)}</b></span><span>TX <b>${fmtBpsCompact(tx)}</b></span></span>
      <div class="rank-bar"><i style="width:${100 * rx / peak}%"></i><i style="width:${100 * tx / peak}%"></i></div>
    </div>`
  ).join("") || '<div class="empty">No online services</div>';
}
$("rank-by").onchange = () => { if (currentData) renderRanks(currentData.nodes); };

/* Cluster aggregate bandwidth & KPI summary */
function clusterRounds(sources, domain, step) {
  const reports = [];
  for (const node of sources) {
    // All services in a node report share one timestamp, including legacy data.
    const byTime = new Map();
    for (const history of Object.values(node.traffic_history || {})) {
      for (const p of history) {
        if (p.t < domain.start || p.t > domain.end) continue;
        const report = byTime.get(p.t) || {t: p.t, key: node.key, rx: 0, tx: 0};
        report.rx += p.rx_bps;
        report.tx += p.tx_bps;
        byTime.set(p.t, report);
      }
    }
    for (const report of byTime.values()) reports.push(report);
  }

  // New samples have identical round timestamps. Older databases used arrival
  // times. Allow skew from the first reply, never two reports from one node.
  const tolerance = step * 0.75;
  reports.sort((a, b) => a.t - b.t);
  const points = [];
  for (let i = 0; i < reports.length;) {
    const t = reports[i].t;
    const seen = new Set();
    let rx = 0, tx = 0;
    while (i < reports.length) {
      const report = reports[i];
      if (report.t - t > tolerance || seen.has(report.key)) break;
      seen.add(report.key);
      rx += report.rx;
      tx += report.tx;
      i++;
    }
    const complete = seen.size === sources.length;
    // An entirely missed poll has no partial report to break the line.
    const gapBefore = points.length > 0 && t - points.at(-1).t > 1.5 * step;
    points.push({t, rx_bps: complete ? rx : null, tx_bps: complete ? tx : null, gapBefore});
  }
  return points;
}
function clusterRates(nodes, domain, interval = POLL_MS / 1000) {
  const sources = nodes.filter((n) => n.connected && (n.service_traffic.length || Object.keys(n.traffic_history || {}).length));
  const span = domain.end - domain.start;
  // Beyond the store's sample limit, services may be independently downsampled.
  if (span <= 3600 && span <= interval * HISTORY_COMPACT_TO) return clusterRounds(sources, domain, interval);
  const step = Math.max(interval, span / 1000);
  const bins = new Map();
  for (const node of sources) {
    for (const history of Object.values(node.traffic_history || {})) {
      const samples = new Map();
      for (const p of history) {
        if (p.t < domain.start || p.t > domain.end) continue;
        const index = Math.floor((domain.end - p.t) / step);
        const avg = samples.get(index) || {t: 0, count: 0, rx: 0, tx: 0};
        avg.t = Math.max(p.t, avg.t);
        avg.rx += p.rx_bps;
        avg.tx += p.tx_bps;
        avg.count++;
        samples.set(index, avg);
      }
      for (const [index, avg] of samples) {
        const total = bins.get(index) || {t: 0, nodes: new Set(), rx_bps: 0, tx_bps: 0};
        total.t = Math.max(total.t, avg.t);
        total.nodes.add(node.key);
        total.rx_bps += avg.rx / avg.count;
        total.tx_bps += avg.tx / avg.count;
        bins.set(index, total);
      }
    }
  }
  return [...bins.values()].sort((a, b) => a.t - b.t).map((p) => p.nodes.size === sources.length
    ? {t: p.t, rx_bps: p.rx_bps, tx_bps: p.tx_bps}
    : {t: p.t, rx_bps: null, tx_bps: null});
}
function sparkline(id, points, field, domain, gaps) {
  const el = $(id), maximum = Math.max(1, ...points.map((p) => p[field] || 0));
  const scale = makeScale(domain.start, domain.end, 1, 119);
  const coords = points.map((p) => p[field] == null ? null : {x: scale(p.t), y: 22 - 19 * p[field] / maximum});
  const path = linePathGapped(coords, gaps, 24);
  const gradId = "spark-" + id;
  el.innerHTML = coords.filter(Boolean).length >= 2
    ? `<svg viewBox="0 0 120 24" preserveAspectRatio="none" aria-hidden="true"><defs><linearGradient id="${gradId}" x2="0" y2="1"><stop stop-color="currentColor" stop-opacity=".16"/><stop offset="1" stop-color="currentColor" stop-opacity="0"/></linearGradient></defs><path d="${path.area}" fill="url(#${gradId})"/><path d="${path.line}" stroke="currentColor" stroke-width="1.7" vector-effect="non-scaling-stroke" stroke-linejoin="round" fill="none"/></svg>`
    : "Online service rate";
}
function renderSummary(data, rates, domain, gaps) {
  const {flow_map: map, nodes, connected_nodes: online, total_nodes: total} = data;
  $("total-nodes").innerHTML = `${online} <small>/ ${total}</small>`;
  $("total-flows").textContent = ["ready", "partial"].includes(map.state)
    ? (map.partial ? "≥" : "") + map.flow_count : "—";
  const services = nodes.filter((node) => node.connected).flatMap((node) => node.service_traffic || []);
  $("note-nodes").textContent = !total ? "Awaiting reports" : online === total ? "All online" : (total - online) + " offline";
  $("note-nodes").className = "metric-note " + (!total ? "" : online === total ? "good" : "critical");
  $("note-flows").textContent = ["ready", "partial"].includes(map.state)
    ? map.route_count + (map.route_count === 1 ? " route" : " routes") + (map.partial ? " · partial" : "") : "No current report";
  $("total-services").textContent = online ? (online < total ? "≥" : "") + services.length : "—";
  $("note-services").textContent = online ? services.filter((s) => Object.keys(s.accessors).length).length + " with clients" : "No current report";
  const links = map.links;
  let unknown = 0, usable = 0, degraded = 0;
  for (const link of links) {
    if (link.stale || link.state === "unknown") unknown++;
    else if (link.usable) {
      usable++;
      if (link.state === "warning" || link.state === "critical") degraded++;
    }
  }
  const measured = links.length - unknown;
  const unavailable = measured - usable;
  const issues = [unavailable && unavailable + " unusable", degraded && degraded + " degraded",
    unknown && unknown + " unknown"].filter(Boolean);
  const critical = links.some(link => !link.stale && link.state === "critical");
  const tone = !measured ? "neutral" : !usable || critical ? "critical" : issues.length ? "warning" : "good";
  $("total-links").innerHTML = links.length ? `${measured ? usable : "—"} <small>/ ${links.length}</small>` : "—";
  $("note-links").textContent = links.length ? issues.join(" · ") || "All usable" : "No link samples";
  $("note-links").title = $("note-links").textContent;
  $("note-links").className = "metric-note " + tone;
  for (const direction of ["rx", "tx"]) {
    const el = $("total-" + direction);
    const rate = services.reduce((sum, item) => sum + item[direction + "_bytes_per_second"], 0);
    const [value, unit] = fmtBps(rate).split(" ");
    el.innerHTML = online ? `${online < total ? "≥" : ""}${value} <small>${unit}</small>` : "—";
    el.title = "Sum of service rates on online nodes";
    sparkline("note-" + direction, rates, direction + "_bps", domain, gaps);
    $("note-" + direction).title = "Estimated aggregate over the selected bandwidth window";
  }
}

/* Services Table with clickable header sorting & rate data bars */
const serviceOrder = $("svc-order");
const sortHeaders = document.querySelectorAll(".traffic-table .sort-btn");
function serviceSort() {
  const [field, dir] = serviceOrder.value.split(":");
  return {field: field || "node", dir: dir || (field ? "desc" : "asc")};
}
function syncServiceSort() {
  const {field, dir} = serviceSort();
  for (const btn of sortHeaders) {
    const active = field === btn.dataset.sortField;
    const th = btn.closest("th");
    if (active) th.setAttribute("aria-sort", dir === "asc" ? "ascending" : "descending");
    else th.removeAttribute("aria-sort");
    btn.querySelector(".sort-arrow").textContent = !active ? "↕" : dir === "asc" ? "↑" : "↓";
  }
  servicePager.reset();
}
serviceOrder.onchange = syncServiceSort;
for (const btn of sortHeaders) {
  btn.onclick = () => {
    const field = btn.dataset.sortField;
    const primary = field === "node" ? "" : field;
    const reverse = field === "node" ? "node:desc" : field + ":asc";
    serviceOrder.value = serviceOrder.value === primary ? reverse : primary;
    syncServiceSort();
  };
}
syncServiceSort();

function serviceTree(t, expanded) {
  const key = JSON.stringify([t.node, t.service, t.protocol]);
  const accessors = Object.entries(t.accessors);
  const connections = accessors.reduce((sum, [, count]) => sum + count, 0);
  const children = accessors.length
    ? accessors.map(([client, count]) => {
      const location = t.accessor_locations?.[client] || {label: "—", title: "Location lookup pending"};
      const label = location.label.replace(/^🌐\s*---$/, "—").replace(/^🏠\s*/, "");
      return `<li><span class="accessor-location" title="${escapeAttribute(location.title)}">${escapeText(label)}</span><span>${escapeText(client)}</span><span class="connection-count">(${count})</span></li>`;
    }).join("")
    : `<li class="no-accessor">No active accessors</li>`;
  return `<details class="service-tree" data-service="${escapeAttribute(key)}"${expanded.has(key) ? ' open=""' : ""}>`
    + `<summary class="service-tree-root"><span>${escapeText(t.service)}</span><span class="access-count">${connections} ${t.connected ? "active" : "last seen"}</span></summary>`
    + `<ul class="service-tree-children">${children}</ul>`
    + `</details>`;
}

function rateCell(direction, rate, max) {
  const width = max > 0 ? Math.min(100, rate * 100 / max) : 0;
  return `<td data-label="${direction.toUpperCase()} rate" class="num">
    <span class="rate-cell ${direction}" style="--rate:${width.toFixed(2)}%"><span class="key"></span><span class="metric-value">${fmtBps(rate)}</span></span>
  </td>`;
}
let policy = null;
let policyBusy = false;
const policyActions = {
  disable: {
    label: "Disable device", result: "Device disabled", restrict: true,
    impact: "Block all certificates for this device ID across the cluster. Active sessions may disconnect.",
  },
  revoke: {
    label: "Revoke certificate", result: "Certificate revoked", restrict: true, certificate: true,
    impact: "Block this certificate across the cluster. Sessions using it may disconnect. Other certificates are unaffected.",
  },
  enable: {
    label: "Enable device", result: "Device enabled",
    impact: "Remove the cluster-wide block on this device ID. The device must reconnect with a valid, unrevoked certificate.",
  },
  unrevoke: {
    label: "Restore certificate", result: "Certificate restored", certificate: true,
    impact: "Remove this fingerprint from the cluster’s revocation list. The certificate must still be valid and the device ID enabled.",
  },
};

function certificateDevices() {
  const devices = new Map();
  for (const node of currentData.nodes) {
    for (const agent of node.agents) devices.set(agent.fingerprint, agent.id);
  }
  for (const [fingerprint, id] of Object.entries(policy?.revoked_devices || {})) devices.set(fingerprint, id);
  return devices;
}

function canManagePolicy() {
  return currentView === "agents" && currentData?.dashboard_admin;
}

function confirmPolicy(action, value, deviceId) {
  const dialog = $("policy-confirm");
  const spec = policyActions[action];
  const previous = [$("agent-dialog"), $("policy-dialog")].find(element => element.open);
  previous?.close();
  dialog.dataset.intent = spec.restrict ? "restrict" : "restore";
  $("confirm-title").textContent = spec.label + "?";
  $("confirm-device").textContent = deviceId || "Unknown device";
  $("confirm-fingerprint").hidden = !spec.certificate;
  $("confirm-value").textContent = spec.certificate ? value : "";
  $("confirm-impact").textContent = spec.impact;
  $("confirm-submit").textContent = spec.label;
  dialog.returnValue = "";
  return new Promise(resolve => {
    dialog.onclose = () => {
      dialog.onclose = null;
      const active = canManagePolicy() && policy;
      const accepted = Boolean(active && dialog.returnValue === "apply");
      if (active && !accepted) previous?.showModal();
      resolve(accepted);
    };
    dialog.showModal();
  });
}

function renderPolicySync(data) {
  if (!policy) return;
  const nodes = data.nodes;
  const version = BigInt(policy.version);
  const stale = nodes.some(n => n.connected && BigInt(n.revocation_version || 0) > version);
  const synced = nodes.filter(n => n.connected && n.revocation_version === policy.version).length;
  const summary = $("policy-sync-summary");
  summary.dataset.state = nodes.length && synced === nodes.length ? "good" : "warning";
  summary.textContent = stale ? "Newer restrictions available · Refresh to update"
    : nodes.length ? `${synced} of ${nodes.length} nodes in sync` : "Waiting for node reports";
  $("policy-versions").textContent = ["Loaded version " + policy.version, ...nodes.map(n =>
    nodeName(n) + " " + (n.connected && n.revocation_version ? "v" + n.revocation_version : "offline or unreported")
  )].join(" · ");
}

function renderRestrictions() {
  const devices = certificateDevices();
  const rows = (items, action) => items.map(value => {
    const spec = policyActions[action];
    const device = spec.certificate ? devices.get(value) : value;
    const badge = spec.certificate ? statePill("critical", "Revoked") : statePill("warning", "Disabled");
    const fingerprint = spec.certificate ? `<span class="policy-fingerprint mono">${escapeText(value)}</span>` : "";
    return `<tr><td>${badge}</td><td><strong>${escapeText(device || "Unknown device")}</strong>${fingerprint}</td>
      <td><button class="quiet-btn" data-action="${action}" data-value="${escapeAttribute(value)}">${spec.label}</button></td></tr>`;
  }).join("");
  $("policy-body").innerHTML = (rows(policy.disabled_ids, "enable") + rows(policy.revoked_fingerprints, "unrevoke"))
    || '<tr><td colspan="3" class="empty">No restrictions</td></tr>';
}

function clearPolicy() {
  policy = null;
  $("policy-confirm").close();
  $("policy-dialog").close();
  $("policy-status").textContent = "";
  $("policy-body").replaceChildren();
}

function renderPolicyControls() {
  const admin = canManagePolicy();
  const panel = $("revocations");
  $("access-info").hidden = admin;
  if (!admin) {
    if (!panel.hidden) {
      panel.hidden = true;
      clearPolicy();
      for (const button of $("agent-dialog").querySelectorAll("[data-action]")) button.hidden = true;
    }
    $("access-label").textContent = currentData.entry_connected ? "Read-only" : "Disconnected";
    return;
  }
  if (panel.hidden) {
    panel.hidden = false;
    $("access-note").hidden = true;
    $("access-info").setAttribute("aria-expanded", "false");
  }
  $("policy-refresh").textContent = policyBusy && !policy ? "Loading…" : "Refresh";
  $("policy-add").hidden = $("policy-panel").hidden = !policy;
  for (const control of document.querySelectorAll("#revocations button, #policy-form input, #policy-form select, #agent-dialog [data-action]")) {
    control.disabled = policyBusy;
  }
}

async function managePolicy(action, value, selectedDevice) {
  if (policyBusy || !canManagePolicy()) return;
  policyBusy = true;
  renderPolicyControls();
  const status = $("policy-status");
  status.textContent = "";
  status.dataset.error = "false";
  try {
    if (!action || !policy) {
      const loaded = await loadPolicy();
      if (!action || !loaded) return;
    }
    const spec = policyActions[action];
    const device = spec.certificate ? selectedDevice || certificateDevices().get(value) : value;
    const edit = {action, value, version: policy.version};
    if (action === "revoke" && device) edit.device_id = device;
    if (!await confirmPolicy(action, value, device)) return;
    if (!await loadPolicy(edit)) return;
    const target = device || value.slice(0, 8) + "…" + value.slice(-8);
    status.textContent = spec.result + " · " + target;
    $("policy-value").value = $("policy-device").value = "";
  } catch (error) {
    if (!canManagePolicy()) return;
    $("agent-dialog").close();
    status.dataset.error = "true";
    status.textContent = error.message;
  } finally {
    policyBusy = false;
    renderPolicyControls();
  }
  $("revocations").scrollIntoView({block: "nearest"});
}

async function loadPolicy(edit) {
  let response;
  try {
    response = await fetch("/api/revocations", edit
      ? {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(edit)}
      : {cache: "no-store"});
  } catch {
    throw new Error(edit ? "Connection lost. Refresh to check whether the change was saved." : "Could not reach the Dashboard.");
  }
  if (!response.headers.get("Content-Type")?.includes("application/json")) throw new Error("Request rejected.");
  const result = await response.json();
  if (!canManagePolicy()) return false;
  if (result.policy) {
    policy = result.policy;
    renderRestrictions();
    renderPolicySync(currentData);
  }
  if (!response.ok) throw new Error(result.error || "Request failed.");
  return true;
}

$("access-info").onclick = () => {
  const note = $("access-note");
  note.hidden = !note.hidden;
  $("access-info").setAttribute("aria-expanded", String(!note.hidden));
};
$("policy-refresh").onclick = () => managePolicy();
$("policy-add").onclick = () => $("policy-dialog").showModal();
$("policy-cancel").onclick = () => $("policy-dialog").close();
function normalizeFingerprint(input) {
  const match = /^(?:sha256(?: fingerprint)?=)?([a-f0-9]{64}|(?:[a-f0-9]{2}:){31}[a-f0-9]{2})$/i.exec(input.trim());
  return match ? match[1].replaceAll(":", "").toLowerCase() : "";
}

$("policy-action").onchange = () => {
  const revoke = $("policy-action").value === "revoke";
  $("policy-value").value = $("policy-device").value = "";
  $("policy-value").placeholder = revoke ? "SHA-256 hex or OpenSSL fingerprint" : "Device ID";
  $("policy-value").pattern = revoke ? ".*" : $("policy-device").pattern;
  $("policy-value").setCustomValidity("");
  $("policy-device").hidden = !revoke;
  $("policy-device").required = revoke;
  $("policy-help").textContent = revoke
    ? "Check the device ID against the certificate record. Only this fingerprint will be blocked."
    : "Device restrictions apply to all certificates with the same ID.";
};
$("policy-action").onchange();
$("policy-value").oninput = () => {
  if ($("policy-action").value !== "revoke") return;
  const fingerprint = normalizeFingerprint($("policy-value").value);
  $("policy-value").setCustomValidity(fingerprint ? "" : "Expected 64 hex digits or 32 colon-separated bytes.");
  $("policy-device").value = certificateDevices().get(fingerprint) || "";
};
$("policy-form").onsubmit = event => {
  event.preventDefault();
  const action = $("policy-action").value;
  const value = $("policy-value").value.trim();
  if (action === "revoke") {
    const fingerprint = normalizeFingerprint(value);
    if (!fingerprint) return;
    return managePolicy(action, fingerprint, $("policy-device").value.trim());
  }
  return managePolicy(action, value);
};
$("policy-body").onclick = $("agent-dialog").onclick = event => {
  const button = event.target.closest("button[data-action]");
  if (button) return managePolicy(button.dataset.action, button.dataset.value, button.dataset.device);
};

let agentFilter = "all";
let visibleAgents = [];
const agentPager = createPager("agent-pages", "agent-page", 12, ["agent-search", "agent-node"], renderAgents);
$("agent-filters").onclick = event => {
  const target = event.target.closest("button[data-filter]");
  if (!target) return;
  agentFilter = target.dataset.filter;
  for (const button of $("agent-filters").querySelectorAll("button")) {
    button.setAttribute("aria-pressed", String(button === target));
  }
  agentPager.reset();
};

$("device-close").onclick = () => $("agent-dialog").close();
$("agent-body").onclick = event => {
  const button = event.target.closest("button[data-index]");
  if (!button) return;
  const agent = visibleAgents[button.dataset.index];
  const dialog = $("agent-dialog");
  const fields = [
    ["Device ID", agent.id], ["Certificate role", agent.role], ["Node", agent.node], ["Peer", agent.peer],
    ["Connected since", new Date(agent.connected_at * 1000).toLocaleString()],
    ["Certificate expires", new Date(agent.expires_at * 1000).toLocaleString()],
    ["SHA-256", agent.fingerprint],
  ];
  $("device-details").innerHTML = fields.map(([label, value]) =>
    `<dt>${label}</dt><dd>${escapeText(value)}</dd>`).join("");
  for (const action of dialog.querySelectorAll("[data-action]")) {
    action.hidden = !currentData.dashboard_admin;
    action.dataset.device = agent.id;
    action.dataset.value = action.dataset.action === "disable" ? agent.id : agent.fingerprint;
  }
  dialog.showModal();
};

function renderAgents(data) {
  const node = nodeFilterValue($("agent-node"), data.nodes);
  const query = $("agent-search").value.trim().toLowerCase();
  const matches = [];
  let count = 0, due = 0, expired = 0;
  for (const entry of data.nodes) {
    const name = nodeName(entry);
    if (node && node !== name) continue;
    for (const agent of entry.agents) {
      if (query && ![agent.id, agent.role, name, agent.peer].some(v => v.toLowerCase().includes(query))) continue;
      count++;
      const group = agent.remaining_days <= 0 ? "expired" : agent.remaining_days <= 30 ? "due" : "valid";
      if (group === "due") due++;
      if (group === "expired") expired++;
      if (agentFilter === "all" || agentFilter === group) matches.push({...agent, node: name});
    }
  }
  $("agent-count").textContent = count;
  $("agent-due").textContent = due;
  $("agent-expired").textContent = expired;
  matches.sort((a, b) => a.expires_at - b.expires_at || a.id.localeCompare(b.id));
  visibleAgents = agentPager.slice(matches).visible;

  const body = $("agent-body");
  const focused = body.contains(document.activeElement) ? document.activeElement.dataset.key : null;
  const rows = visibleAgents.map((agent, index) => {
    const days = agent.remaining_days;
    const tone = days <= 7 ? "critical" : days <= 30 ? "warning" : "good";
    const remaining = days <= 0 ? "Expired" : days === 1 ? "≤ 1 day" : days + " days";
    const date = new Date(agent.expires_at * 1000);
    const key = JSON.stringify([agent.node, agent.peer, agent.fingerprint, agent.connected_at]);
    return `<tr>
      <td data-label="Device ID"><strong>${escapeText(agent.id)}</strong></td>
      <td data-label="Certificate role">${escapeText(agent.role)}</td>
      <td data-label="Node"><span class="node-cell-name">${escapeText(agent.node)}</span></td>
      <td data-label="Peer" class="mono">${escapeText(agent.peer)}</td>
      <td data-label="Connected">${fmtUptime(data.now - agent.connected_at)}</td>
      <td data-label="Certificate expires">${date.getFullYear()}-${fmtAxisDate(agent.expires_at)} <span class="hint">${fmtAxisTime(agent.expires_at)}</span></td>
      <td data-label="Remaining">${statePill(tone, remaining)}</td>
      <td><button class="quiet-btn" data-index="${index}" data-key="${escapeAttribute(key)}" aria-haspopup="dialog"
        aria-label="Details for ${escapeAttribute(agent.id)} on ${escapeAttribute(agent.node)}"><svg class="icon" aria-hidden="true"><use href="#icon-more"/></svg></button></td>
    </tr>`;
  }).join("") || `<tr><td colspan="8" class="empty">${query || node || agentFilter !== "all" ? "No matching agents" : "No online agents reported"}</td></tr>`;
  if (updateMarkup(body, rows) && focused) {
    [...body.querySelectorAll("button")].find(b => b.dataset.key === focused)?.focus({preventScroll: true});
  }
  if (!data.dashboard_admin) renderPolicyControls();
  else if ($("revocations").hidden) managePolicy();
  else renderPolicySync(data);
}

function renderServices(data) {
  const nodes = data.nodes;
  const query = $("svc-search").value.trim().toLowerCase();
  const activity = $("svc-activity").value;
  const services = [];
  let maxRx = 1, maxTx = 1, total = 0;
  for (const node of nodes) {
    const name = nodeName(node);
    for (const item of node.service_traffic) {
      total++;
      maxRx = Math.max(maxRx, item.rx_bytes_per_second);
      maxTx = Math.max(maxTx, item.tx_bytes_per_second);
      if (activity || query) {
        const clients = Object.keys(item.accessors);
        const state = !node.connected ? "offline" : clients.length ? "active" : "idle";
        if (activity && state !== activity) continue;
        if (query && ![name, item.service, item.protocol, ...clients].some(v => v.toLowerCase().includes(query))) continue;
      }
      services.push({...item, node: name, connected: node.connected});
    }
  }
  const {field, dir} = serviceSort();
  const sign = dir === "asc" ? 1 : -1;
  services.sort((a, b) => {
    if (field !== "node" && a[field] !== b[field]) return (a[field] - b[field]) * sign;
    return a.node.localeCompare(b.node) * (field === "node" ? sign : 1)
      || a.service.localeCompare(b.service) || a.protocol.localeCompare(b.protocol);
  });
  const {start, visible} = servicePager.slice(services);
  $("svc-hint").textContent = query || activity ? `${services.length} of ${total}` : total + " total";
  $("svc-hint").title = "Across " + (data.total_nodes || nodes.length) + " Nodes";
  const body = $("svc-body");
  const expanded = new Set([...body.querySelectorAll("details[open]")].map((item) => item.dataset.service));
  const focus = body.contains(document.activeElement) ? document.activeElement.parentElement.dataset.service : null;
  const rows = visible.length ? visible.map((service, index) => {
    return `<tr class="${service.connected ? "" : "offline"}">
      <td data-label="#">${start + index + 1}</td>
      <td data-label="Node"><span class="node-cell-name">${escapeText(service.node)}</span></td>
      <td data-label="Service / accessors">${serviceTree(service, expanded)}</td>
      <td data-label="Protocol"><span class="proto-pill">${escapeText(service.protocol)}</span></td>
      ${rateCell("rx", service.rx_bytes_per_second, maxRx)}
      ${rateCell("tx", service.tx_bytes_per_second, maxTx)}
      <td data-label="RX total" class="num cum-cell"><span class="total-value">${fmtBytes(service.rx_bytes)}</span></td>
      <td data-label="TX total" class="num cum-cell"><span class="total-value">${fmtBytes(service.tx_bytes)}</span></td>
    </tr>`;
  }).join("") : `<tr><td colspan="8" class="empty">${query || activity ? "No matching services" : "No services"}</td></tr>`;
  if (updateMarkup(body, rows) && focus) {
    [...body.querySelectorAll("details")].find(item => item.dataset.service === focus)?.querySelector("summary").focus({preventScroll: true});
  }
}

/* Status & routing */
let currentView = "overview";
let requestError = "";
function showView() {
  const links = [...$("tabs").querySelectorAll("a")];
  const active = links.find((link) => link.hash === location.hash) || links[0];
  if (currentView === "agents") {
    $("agent-dialog").close();
    clearPolicy();
  }
  if (openService !== null) closeLegend();
  currentView = active.hash.slice(1);
  document.body.dataset.view = currentView;
  hideMatrixTooltip();
  for (const link of links) {
    if (link === active) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  document.querySelectorAll("[data-views]").forEach((section) => {
    section.hidden = !section.dataset.views.split(" ").includes(currentView) || section.id === "revocations";
  });
  if ($("tabs").scrollWidth > $("tabs").clientWidth) active.scrollIntoView({inline: "nearest", block: "nearest"});
  window.scrollTo(0, 0);
  if (currentData) {
    render(currentData);
    if (currentView === "events" && currentData.events === null && !pollInFlight) refresh();
  }
}
window.addEventListener("hashchange", showView);

function renderStatus(data) {
  const errors = [];
  if (requestError) errors.push(requestError);
  if (data && currentView !== "overview" && currentView !== "events") {
    if (data.entry_error) errors.push("Entry: " + data.entry_error);
    const unavailable = data.nodes.filter((item) => !item.connected);
    if (unavailable.length) {
      errors.push("Unavailable nodes: " + unavailable.map((item) =>
        nodeName(item) + " (" + (item.last_error || nodeState(item)) + ")"
      ).join("; "));
    }
  }
  const banner = $("error-banner");
  banner.textContent = errors.join(" · ");
  banner.hidden = !errors.length;
  const connected = data?.total_nodes && data.connected_nodes === data.total_nodes;
  $("conn-badge").dataset.state = requestError ? "disconnected"
    : data?.entry_connected ? (connected ? "connected" : "connecting")
    : (data?.entry_connecting ? "connecting" : "disconnected");
  updateTime();
}

function render(data) {
  if (chartDragging) return;
  if (!flowCard.hidden) renderFlowMap(data.flow_map);
  renderAlerts(data);
  if (currentView === "events") renderEvents(data);
  if (["topology", "analytics"].includes(currentView)) renderMatrix(data.flow_map);
  const nodes = data.nodes || [];
  renderStatus(data);
  $("peer").textContent = data.entry_node_id ? "Entry: " + data.entry_node_id : (data.entry_peer || "—");
  if (currentView === "agents") renderAgents(data);
  if (currentView === "services") renderServices(data);
  if (["analytics", "services"].includes(currentView)) renderRanks(nodes);

  if (["overview", "analytics"].includes(currentView)) renderCharts(data);
}

function renderCharts(data) {
  const nodes = data.nodes;
  const renderNow = Number(data.now) || Date.now() / 1000;
  populateNodeSelect(nodes);
  const bandwidthDomain = chartDomain("chart-bandwidth", renderNow);
  const node = nodes.find((item) => item.key === selectedNodeKey) || nodes[0];
  const hist = node ? node.history || [] : [];

  const queueDomain = chartDomain("chart-queue", renderNow);
  const queueHist = windowHistory(hist, queueDomain);
  drawChart(
    $("chart-queue"), $("tip-queue"), queueHist,
    [
      {name: "Control queue", colorVar: "--series-1", key: "cqd"},
      {name: "TCP transfer queue", colorVar: "--series-2", key: "tcp_qd"},
      {name: "UDP transfer queue", colorVar: "--series-4", key: "udp_qd"},
    ],
    fmtUs, fmtUsAxis, queueDomain
  );

  const bandwidthServices = [];
  nodes.forEach((item) => {
    Object.entries(item.traffic_history || {}).forEach(([service, history]) => {
      bandwidthServices.push({
        key: JSON.stringify([item.key, service]),
        label: nodeName(item) + " · " + service,
        history,
      });
    });
  });
  bandwidthServices.sort((a, b) => a.label.localeCompare(b.label));
  if (nodes.some((n) => n.connected)) bandwidthServices.unshift({key: "cluster", label: "Cluster estimate"});
  populateServiceSelect(bandwidthServices);
  const aggregate = bandwidthSelection === "cluster";
  const rates = currentView === "overview" || aggregate ? clusterRates(nodes, bandwidthDomain, data.poll_interval) : [];
  const gaps = historyGaps(rates);
  if (currentView === "overview") renderSummary(data, rates, bandwidthDomain, gaps);
  const service = bandwidthServices.find((item) => item.key === bandwidthSelection);
  const bwWindow = aggregate ? rates : windowHistory(service?.history || [], bandwidthDomain);
  drawChart(
    $("chart-bandwidth"), $("tip-bandwidth"), bwWindow,
    [
      {name: "RX (service → client)", colorVar: "--series-5", key: "rx_bps"},
      {name: "TX (client → service)", colorVar: "--series-6", key: "tx_bps", dashed: true},
    ],
    fmtBps, fmtBpsCompact, bandwidthDomain, aggregate ? gaps : undefined
  );
}

async function poll() {
  if (pollInFlight) { pollPending = true; return; }
  pollInFlight = true;
  pollPending = false;
  const generation = pollGeneration;
  try {
    const query = new URLSearchParams({flow_centerlines: "1"});
    for (const name of ["queue", "bandwidth"]) {
      const cid = "chart-" + name, view = chartViews[cid];
      query.set(name + "_range", view ? view.end - view.start : chartRanges[cid]);
      if (view) query.set(name + "_until", view.end);
    }
    if ($("flow-service").value) query.set("flow_service", $("flow-service").value);
    if ($("flow-protocol").value) query.set("flow_protocol", $("flow-protocol").value);
    const wantEvents = currentView === "events";
    if (!wantEvents) query.set("include_events", "0");
    else if (currentData?.events && currentData.journal_version) query.set("journal_version", currentData.journal_version);
    if (historyCursor !== null) query.set("history_after", String(historyCursor));
    const r = await fetch("/api/snapshot?" + query, {cache: "no-store"});
    if (!r.ok) throw new Error("HTTP " + r.status);
    const data = await r.json();
    if (generation !== pollGeneration) return;
    if (data.events === null && currentData?.journal_version === data.journal_version) data.events = currentData.events;
    if (!wantEvents && currentView === "events" && data.events === null) pollPending = true;
    currentData = mergeSnapshot(currentData, data);
    if (data.history_cursor !== null && data.history_cursor !== undefined) {
      historyCursor = Number(data.history_cursor);
    }
    requestError = "";
    render(currentData);
    document.querySelectorAll(".card").forEach((c) => c.classList.remove("stale"));
  } catch (e) {
    if (generation !== pollGeneration) return;
    document.querySelectorAll(".card").forEach((c) => c.classList.add("stale"));
    requestError = "Dashboard request failed: " + (e && e.message ? e.message : String(e));
    renderStatus(currentData);
  } finally {
    pollInFlight = false;
    if (pollPending) {
      poll();
    } else if (!paused) {
      pollTimer = setTimeout(poll, POLL_MS);
    }
  }
}

showView();
poll();
window.addEventListener("resize", () => {
  if (currentData && !chartDragging && ["overview", "analytics"].includes(currentView)) renderCharts(currentData);
});
