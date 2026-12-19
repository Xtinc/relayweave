// Exercise the same geometry functions the browser uses, without a DOM or packages.
const test = require("node:test");
const assert = require("node:assert/strict");
const {readFileSync} = require("node:fs");
const {join} = require("node:path");
const {runInNewContext} = require("node:vm");

const html = readFileSync(join(__dirname, "../../dashboard/templates/dashboard.html"), "utf8");
const start = html.indexOf("function parseTrackPieces(");
const end = html.indexOf("function enhanceFlowSvg(", start);
assert.ok(start >= 0 && end > start);
const {parseTrackPieces, layoutFlowLanes, flowLanePoint, flowLanePath, planFlowLanes} = runInNewContext(
  html.slice(start, end) + "\n({parseTrackPieces, layoutFlowLanes, flowLanePoint, flowLanePath, planFlowLanes})"
);

function track(d, ...ids) {
  return {pieces: parseTrackPieces(d), ids};
}
function offset(port, id) {
  return flowLanePoint(port, id)[port.cross] - port.point[port.cross];
}

test("two lanes to one keeps the straight route centered for either turn", () => {
  for (const side of [-1, 1]) {
    const stem = track("M0,0 L0,40", "a", "b");
    const straight = track("M0,40 L0,100", "a");
    const fork = track(`M0,40 Q0,60 ${20 * side},60 L${70 * side},60`, "b");
    layoutFlowLanes([stem, straight, fork], new Set());
    assert.equal(flowLanePath(stem.pieces, "a"), "M0,0 L0,40");
    assert.equal(flowLanePath(straight.pieces, "a"), "M0,40 L0,100");
    const x = offset(stem.pieces[0].b, "b");
    assert.ok(x * side > 0);
    assert.equal(offset(fork.pieces[0].a, "b"), x);
  }
});

test("four lanes to two keep the through pair centered and peel off on opposite sides", () => {
  const stem = track("M0,0 L0,40", "n", "z", "a", "m");
  const pair = track("M0,100 L0,40", "m", "n");
  const left = track("M-60,60 L-20,60 Q0,60 0,40", "z");
  const right = track("M0,40 Q0,60 20,60 L60,60", "a");
  layoutFlowLanes([right, left, pair, stem], new Set());
  const x = (id) => offset(stem.pieces[0].a, id);
  assert.ok(x("z") < x("m") && x("m") < 0 && x("n") < x("a"));
  assert.equal(x("m"), -x("n"));
  assert.equal(x("z"), -x("a"));
  for (const id of pair.ids) assert.equal(offset(pair.pieces[0].a, id), x(id));
});

test("an even fork with no continuation is symmetric regardless of route IDs", () => {
  const stem = track("M0,0 L40,0", "a", "z");
  const up = track("M40,0 Q60,0 60,-20", "z");
  const down = track("M40,0 Q60,0 60,20", "a");
  layoutFlowLanes([stem, down, up], new Set());
  assert.equal(offset(up.pieces[0].a, "z"), -2.5);
  assert.equal(offset(down.pieces[0].a, "a"), 2.5);
});

test("reversed shared bend connects to an interior vertex without swapping sides", () => {
  const stem = track("M0,0 L0,40 L0,80", "b", "a");
  const turn = track("M80,60 L20,60 Q0,60 0,40", "a", "b");
  layoutFlowLanes([turn, stem], new Set());
  for (const id of stem.ids) {
    const x = offset(stem.pieces[0].a, id);
    assert.equal(offset(stem.pieces[1].b, id), x);
    assert.equal(offset(turn.pieces[1].b, id), x);
    assert.equal(offset(turn.pieces[0].a, id), -x);
  }
});

test("station alignment follows a matching route and ignores perpendicular crossings", () => {
  const above = track("M0,-80 L0,0", "x");
  const below = track("M0,80 L0,0", "x", "a");
  const right = track("M0,0 L60,0", "a");
  const crossing = track("M-80,-80 L0,-80 L80,-80", "x", "y");
  layoutFlowLanes([above, crossing, right, below], new Set(["0,0"]));
  assert.equal(offset(above.pieces[0].a, "x"), 0);
  assert.equal(offset(below.pieces[0].a, "x"), 0);
  assert.ok(offset(below.pieces[0].b, "a") > 0);
  assert.equal(offset(right.pieces[0].a, "a"), 0);
  assert.equal(offset(crossing.pieces[0].b, "x"), -2.5);
});

test("consecutive short bends preserve positive tangent lengths in both directions", () => {
  const shape = track("M0,0 L0,40 Q0,42 2,42 Q4,42 4,44 L4,80", "a", "b", "c", "d");
  layoutFlowLanes([shape], new Set());
  for (const id of shape.ids) {
    const pieces = parseTrackPieces(flowLanePath(shape.pieces, id));
    const [first, second] = pieces.slice(1, 3);
    assert.equal(first.start[0], first.ctrl[0]);
    assert.equal(first.ctrl[1], first.end[1]);
    assert.ok(first.start[1] < first.end[1] && first.start[0] < first.end[0]);
    assert.ok(second.start[1] < second.end[1] && second.start[0] < second.end[0]);
    assert.equal(first.start[0], second.end[0] - 4);
  }
});

test("successive exits on one side put the earlier exit outside the later exit", () => {
  const stem = track("M0,0 L0,40", "a", "b", "z");
  const mid = track("M0,40 L0,80", "b", "a");
  const tail = track("M0,80 L0,120", "a");
  const early = track("M0,40 Q0,60 20,60 L80,60", "z");
  const late = track("M0,80 Q0,100 20,100 L80,100", "b");
  for (const tracks of [[stem, early, mid, late, tail], [tail, late, mid, early, stem]]) {
    layoutFlowLanes(tracks, new Set());
    const x = offset(mid.pieces[0].b, "b");
    assert.ok(offset(early.pieces[0].a, "z") > x && x > 0);
    assert.equal(offset(stem.pieces[0].a, "b"), x);
    assert.equal(offset(late.pieces[0].a, "b"), x);
    for (const t of [stem, mid, tail]) assert.equal(offset(t.pieces[0].a, "a"), 0);
  }
});

test("four lanes stay orthogonal through both station turns of a merged track", () => {
  for (const d of ["M0,80 L0,0 L100,0 L200,0 L200,80", "M200,80 L200,0 L100,0 L0,0 L0,80"]) {
    const trunk = track(d, "a", "b", "c", "d");
    layoutFlowLanes([trunk], new Set(["0,0", "100,0", "200,0"]));
    const rows = new Set();
    for (const id of trunk.ids) {
      const path = parseTrackPieces(flowLanePath(trunk.pieces, id));
      assert.equal(path.length, 4);
      for (const [i, piece] of path.entries()) {
        const cross = i === 0 || i === 3 ? 0 : 1;
        assert.equal(piece.start[cross], piece.end[cross]);
      }
      rows.add(path[1].start[1]);
    }
    assert.equal(rows.size, 4);
  }
});

test("a local exit takes precedence over an opposite turn at the next station", () => {
  for (const side of [-1, 1]) {
    const upper = track("M0,0 L0,40 L0,100", "api", "through");
    const branch = track(`M0,40 Q0,60 ${20 * side},60`, "api");
    const station = track(`M0,100 L${-100 * side},100`, "api", "web", "sync");
    const lower = track("M0,100 L0,140", "through", "web", "sync");
    const exit = track(`M0,140 Q0,160 ${20 * side},160`, "web");
    const pair = track("M0,140 L0,200", "through", "sync");
    layoutFlowLanes([upper, branch, station, lower, exit, pair], new Set(["0,100"]));
    const x = (id) => offset(lower.pieces[0].a, id);
    assert.ok(side * x("web") > side * x("through"));
    assert.ok(side * x("web") > side * x("sync"));
    assert.equal(offset(branch.pieces[0].a, "api"), x("web"));
    assert.equal(offset(exit.pieces[0].a, "web"), x("web"));
    assert.equal(offset(upper.pieces[0].a, "through"), x("through"));
    assert.equal(x("sync"), -x("web"));
  }
});

test("an interior exit stays outside a later exit on the same side", () => {
  const stem = track("M0,0 L0,40 L0,100", "early", "late", "center");
  const station = track("M0,100 L-100,100", "early");
  const mid = track("M0,100 L0,160", "late", "center");
  const tail = track("M0,160 L0,220", "center");
  const early = track("M0,40 Q0,60 20,60 L60,60", "early");
  const late = track("M0,160 Q0,180 20,180 L60,180", "late");
  layoutFlowLanes([stem, station, mid, tail, early, late], new Set(["0,100"]));
  const x = (id) => offset(stem.pieces[0].a, id);
  assert.ok(x("early") > x("late") && x("late") > x("center"));
});

test("reuse the last lane plan only while geometry, routes and station roles match", () => {
  const inputs = () => [{d: "M0,0 L0,80", ids: ["a"]}];
  const stations = new Map([["0,0", false]]);
  const first = planFlowLanes(inputs(), stations);
  assert.equal(planFlowLanes(inputs(), new Map(stations), first), first);
  assert.equal(first.bands[0].width, 2.6);

  const moved = planFlowLanes([{d: "M0,0 L0,40", ids: ["a"]}], stations, first);
  assert.equal(moved.routes.get("a").d, "M0,0 L0,40");
  const changed = planFlowLanes([{d: "M0,0 L0,80", ids: ["b"]}], stations, first);
  assert.ok(changed.routes.has("b") && !changed.routes.has("a"));
  const agent = planFlowLanes(inputs(), new Map([["0,0", true]]), first);
  assert.equal(agent.bands[0].width, 2.2);
});

test("highlights and arrow anchors follow the same four parallel lanes through turns", () => {
  const ids = ["a", "b", "c", "d"];
  const plan = planFlowLanes([
    {d: "M0,80 L0,0 L100,0", ids},
    {d: "M100,0 L200,0 L200,80", ids},
  ], new Map([["0,0", false], ["200,0", false]]));
  for (const id of ids) {
    const route = plan.routes.get(id);
    assert.equal(route.d, plan.bands.map((band) => band.paths.get(id)).join(" "));
    const pieces = parseTrackPieces(route.d);
    assert.equal(route.lines.length, 4);
    route.lines.forEach(({cross, shifted}, i) => {
      // SVG paths serialize to three decimals. Arrow transforms keep full precision.
      const coordinate = Number(shifted.toFixed(3));
      assert.equal(pieces[i].start[cross], coordinate);
      assert.equal(pieces[i].end[cross], coordinate);
    });
  }
});
