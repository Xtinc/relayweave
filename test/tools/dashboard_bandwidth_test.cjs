const test = require("node:test");
const assert = require("node:assert/strict");
const {readFileSync} = require("node:fs");
const {join} = require("node:path");
const {runInNewContext} = require("node:vm");

const source = readFileSync(join(__dirname, "../../dashboard/templates/dashboard.js"), "utf8");
const section = (from, to) => source.slice(source.indexOf(from), source.indexOf(to));
const chart = {chartRanges: {"chart-bandwidth": 60}, chartViews: {}};
runInNewContext([
  section("const POLL_MS", "const $ ="),
  section("const MAX_HISTORY_SECONDS", "const RANGE_PRESETS"),
  section("function historyGaps(", "function niceTicks("),
  section("function compactHistory(", "function resetHistoryAndPoll("),
  section("function clusterRounds(", "function sparkline("),
].join("\n"), chart);

const series = (times, rate) => times.map(t => ({t, rx_bps: rate, tx_bps: 2 * rate}));
const node = (key, times, rate = 1) => ({
  key, connected: true, service_traffic: [{service: "svc"}], traffic_history: {svc: series(times, rate)},
});
const domain = {start: 0, end: 60};
const path = points => chart.linePathGapped(
  points.map(p => p.rx_bps == null ? null : {x: p.t, y: p.rx_bps}), chart.historyGaps(points), 100
);

test("arrival skew across moving bucket edges does not split a round on range changes", () => {
  const times = Array.from({length: 29}, (_, i) => 1.95 + 2.002 * i);
  const a = node("a", times, 3);
  a.traffic_history.other = series(times, 5);
  const b = node("b", times.map((t, i) => t + (i === 12 ? 1.14 : 0.08)), 7);
  const nodes = [a, b];
  for (const view of [domain, {start: -3540, end: 60}, {start: 0.2, end: 60.2}]) {
    const rates = chart.clusterRates(nodes, view);
    assert.deepEqual(Array.from(rates, p => p.t), times);
    assert.ok(rates.every(p => p.rx_bps === 15 && p.tx_bps === 30));
    assert.equal(path(rates).line.match(/M/g).length, 1);
  }
});

test("missing peers stay null, reported zero is valid, and no sample is reused", () => {
  const a = node("a", [1, 3, 5, 7, 9, 11], 0);
  const b = node("b", [1.1, 3.1, 9.6, 11.1], 0);
  const rates = chart.clusterRates([b, a], domain);
  for (const field of ["rx_bps", "tx_bps"]) {
    assert.deepEqual(Array.from(rates, p => p[field]), [0, 0, null, null, 0, 0]);
  }
  assert.equal(path(rates).line.match(/M/g).length, 2);
  assert.equal(path(rates).area.match(/Z/g).length, 2);
  assert.ok(chart.clusterRates([a, node("pending", [])], domain).every(p => p.rx_bps === null));
});

test("even one entirely missing round breaks both the stroke and fill", () => {
  const times = [1, 3, 7, 9, 11];
  const rates = chart.clusterRates([node("a", times), node("b", times)], domain);
  assert.equal(rates.length, times.length);
  assert.equal(path(rates).line.match(/M/g).length, 2);
  assert.equal(path(rates).area.match(/Z/g).length, 2);
});

test("a delayed peer completes its own round after a delta without double counting", () => {
  const old = {nodes: [node("a", [1, 3, 5]), node("b", [1, 3])]};
  const update = {now: 6, history_mode: "delta", nodes: [node("a", [3, 5]), node("b", [3, 5])]};
  const merged = chart.mergeSnapshot(old, update);
  assert.deepEqual(Array.from(chart.clusterRates(merged.nodes, domain), p => p.rx_bps), [2, 2, 2]);
});

test("live charts age out old samples before browser compaction can drop recent rounds", () => {
  const times = Array.from({length: 2500}, (_, i) => 2 * i);
  const old = {nodes: [node("a", times), node("b", times.slice(-30))]};
  const update = {now: 5001, history_mode: "delta", nodes: [node("a", [5000]), node("b", [5000])]};
  const merged = chart.mergeSnapshot(old, update);
  const rates = chart.clusterRates(merged.nodes, {start: 4941, end: 5001});
  assert.equal(rates.length, 30);
  assert.ok(rates.every(p => p.rx_bps === 2));
});

test("a sparse window uses the configured collection interval", () => {
  const a = node("a", [1, 11]);
  assert.equal(path(chart.clusterRates([a], domain, 5)).line.match(/M/g).length, 2);
  assert.equal(path(chart.clusterRates([a], domain, 10)).line.match(/M/g).length, 1);
});
