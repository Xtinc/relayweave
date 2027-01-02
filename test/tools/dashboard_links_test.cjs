// Run the Dashboard's own filtering and SVG layout without a browser dependency.
const test = require("node:test");
const assert = require("node:assert/strict");
const {readFileSync} = require("node:fs");
const {join} = require("node:path");
const {runInNewContext} = require("node:vm");

const source = readFileSync(join(__dirname, "../../dashboard/templates/dashboard.js"), "utf8");
function section(start, end) {
  return source.slice(source.indexOf(start), source.indexOf(end));
}
const scope = {escapeText: String, escapeAttribute: String};
runInNewContext(section("const ms = (value)", "function linkMetrics(")
  + section("function niceTicks(", "function drawChart(")
  + section("function scatterData(", "function renderMatrix("), scope);
const {scatterData, scatterPlot, linkValue} = scope;
const link = (id, fields = {}) => ({
  id, source: id, destination: "master", usable: true, state: "good", rtt_ms: 20, loss_rate: 0, ...fields,
});

test("time presets only replace chart controls, leaving All / Issues intact", () => {
  const selectors = [];
  const document = {querySelectorAll(selector) { selectors.push(selector); return []; }};
  runInNewContext(section('document.querySelectorAll(".range-segmented', 'document.querySelectorAll("[data-reset-chart]'), {document});
  assert.deepEqual(selectors, [".range-segmented[data-chart]"]);
});

test("issues keep the full scale and separate incomplete links from measured failures", () => {
  const links = [link("a", {rtt_ms: 185}), link("b", {state: "warning", jitter_ms: 55}),
    link("c", {stale: true, rtt_ms: 900}), link("d", {loss_rate: null}), link("e", {state: "unknown"}),
    link("f", {usable: false, state: "critical", loss_rate: 0.11})];
  const all = scatterData(links, false), issues = scatterData(links, true);
  assert.equal(all.measured.length, 3);
  assert.equal(issues.issues, 5);
  assert.deepEqual(Array.from(issues.measured, l => l.id), ["b", "f"]);
  assert.deepEqual(Array.from(issues.unavailable, l => l.id), ["c", "d", "e"]);
  assert.equal(issues.maxRtt, 185);
  assert.equal(issues.maxRtt, all.maxRtt);
  assert.equal(issues.maxLoss, all.maxLoss);
  assert.equal(scatterData([link("a")], true).issues, 0);
  assert.equal(scatterData([link("a", {stale: true})], true).issues, 1);
});

test("display rounding never promotes loss across a threshold or hides a small loss", () => {
  const loss = rate => linkValue(link("a", {loss_rate: rate}), "loss_rate");
  assert.deepEqual([null, 0, 0.0002, 0.0098, 0.01, 0.0999, 0.1].map(loss),
    ["—", "0.0%", "<0.1%", "<1%", "1.0%", "<10%", "10.0%"]);
});

test("threshold labels, active rings and critical priority survive narrow and extreme scales", () => {
  const data = scatterData([link("down", {state: "critical", loss_rate: 1, rtt_ms: 1900}),
    link("slow", {state: "warning", rtt_ms: 200}), link("ok", {route_ids: ["r"]})], false);
  for (const width of [262, 1024]) {
    const svg = scatterPlot(data, width, 264);
    assert.doesNotMatch(svg, /NaN|Infinity|undefined/);
    for (const label of ["200", "1%", "10%", "100%"]) assert.ok(svg.includes(">" + label + "</text>"));
    assert.match(svg, /scatter-route-ring/);
    assert.deepEqual([...svg.matchAll(/data-id="(.*?)"/g)].map(m => m[1]), ["ok", "slow", "down"]);
    assert.equal(svg.match(/role="button" tabindex="0"/g).length, 3);
  }
});

function markers(svg) {
  const pattern = /translate\(([\d.]+) ([\d.]+)\)" data-inspect="link" data-id="([^"]+)"[^>]*><circle class="scatter-hit" r="(\d+)"/g;
  return [...svg.matchAll(pattern)].map(([, x, y, id, hit]) => ({x: +x, y: +y, id, hit: +hit}));
}

test("neighboring hit targets stay accessible on a narrow plot without crossing thresholds", () => {
  const data = scatterData([5, 9, 21, 28, 29, 29].map((rtt_ms, i) => link(String(i), {rtt_ms})), false);
  const svg = scatterPlot(data, 262, 264);
  const points = markers(svg);
  const [rttLimit, lossLimit] = [...svg.matchAll(/class="threshold warning" x1="([\d.]+)".*? y1="([\d.]+)"/g)];
  assert.equal(points.length, 6);
  for (const [i, {x, y, hit}] of points.entries()) {
    assert.ok(x < Number(rttLimit[1]) && y > Number(lossLimit[2]));
    assert.ok(hit >= 5);
    for (const p of points.slice(0, i)) assert.ok(Math.hypot(x - p.x, y - p.y) > Math.max(hit, p.hit));
  }
});

test("crowding never shifts a point more than 20 px and leaves room for alerts first", () => {
  const links = Array.from({length: 16}, (_, i) => link(String(i), {rtt_ms: 40, route_ids: ["active"]}));
  links.push(link("warning", {rtt_ms: 40, state: "warning", jitter_ms: 55}),
    link("critical", {rtt_ms: 40, state: "critical", usable: false}));
  const data = scatterData(links, false);
  for (const width of [262, 420, 1024]) {
    const points = markers(scatterPlot(data, width, 264));
    const [origin] = markers(scatterPlot({...data, measured: [links[0]]}, width, 264));
    assert.equal(points.length, links.length);
    for (const p of points) {
      const distance = Math.hypot(p.x - origin.x, p.y - origin.y);
      assert.ok(distance <= 20.01);
      if (p.id === "critical") assert.equal(distance, 0);
      if (p.id === "warning") assert.ok(distance >= 13.99);
    }
  }
});

test("dense zero-loss links leave room for rings and both directions of a warning", () => {
  const links = Array.from({length: 8}, (_, i) =>
    link(String(i), {rtt_ms: 8 + i, route_ids: i < 3 ? ["active"] : []}));
  links.push(link("y", {source: "aliyun", destination: "gcpyun", state: "warning", rtt_ms: 205}),
    link("z", {source: "gcpyun", destination: "aliyun", state: "warning", rtt_ms: 205}),
    link("c", {state: "warning", rtt_ms: 313, loss_rate: 0.06}),
    link("d", {state: "warning", rtt_ms: 313, loss_rate: 0.07}),
    link("e", {state: "warning", rtt_ms: 90, loss_rate: 0.02}));
  const data = scatterData(links, false);
  const svg = scatterPlot(data, 534, 296);
  assert.match(svg, /nonlinear scale/);
  for (const plot of [svg, scatterPlot(data, 332, 264)]) {
    assert.match(plot, />aliyun → gcpyun<\/text>/);
    assert.match(plot, />gcpyun → aliyun<\/text>/);
  }
  const points = markers(svg);
  assert.equal(points.length, links.length);
  for (const [i, {x, y, hit}] of points.entries()) {
    assert.ok(x >= 52 + 12 && y <= 296 - 44 - 12);
    for (const p of points.slice(0, i)) assert.ok(Math.hypot(x - p.x, y - p.y) > Math.max(hit, p.hit));
  }
});

test("overview separates degraded, unusable and unknown links and follows alert severity", () => {
  const elements = {};
  const $ = id => elements[id] ??= {dataset: {}};
  const ui = {$, currentView: "overview", sparkline() {}, fmtBps: () => "0 b/s"};
  runInNewContext(section("function currentAlerts(", 'document.querySelector("main").addEventListener')
    + section("function renderSummary(", "/* Services Table"), ui);
  const links = [link("a"), link("b", {state: "warning", rtt_ms: 205})];
  const data = {entry_connected: true, nodes: [], flow_map: {nodes: [], links}};
  const render = () => { ui.renderAlerts(data); ui.renderSummary(data); };
  render();
  assert.equal($("incident").dataset.level, "warn");
  assert.equal($("incident-count").textContent, "1 warning");
  assert.equal($("note-links").textContent, "1 degraded");
  links.push(link("c", {state: "critical", usable: false}), link("d", {stale: true}));
  render();
  assert.equal($("incident").dataset.level, "error");
  assert.equal($("alert-badge").dataset.level, "error");
  assert.equal($("incident-count").textContent, "1 error · 1 warning");
  assert.equal($("note-links").textContent, "1 unusable · 1 degraded · 1 unknown");
  links.length = 1;
  render();
  assert.equal($("incident").hidden, true);
  assert.equal($("note-links").textContent, "All usable");
});
