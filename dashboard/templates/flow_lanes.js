"use strict";

function parseTrackPieces(d) {
  const tokens = String(d || "").match(/[MLQ]|[-+]?(?:\d+\.?\d*|\.\d+)(?:e[-+]?\d+)?/gi) || [];
  const pieces = [];
  let i = 0;
  let cursor = null;
  const readNum = () => Number(tokens[i++]);
  while (i < tokens.length) {
    const cmd = tokens[i++];
    if (!["M", "L", "Q"].includes(cmd) || (cmd !== "M" && !cursor)) break;
    if (i + (cmd === "Q" ? 4 : 2) > tokens.length) break;
    const ctrl = cmd === "Q" ? [readNum(), readNum()] : null;
    const end = [readNum(), readNum()];
    if (ctrl || (cmd === "L" && (cursor[0] !== end[0] || cursor[1] !== end[1]))) {
      pieces.push({type: cmd, start: cursor, ctrl, end});
    }
    cursor = end;
  }
  return pieces;
}
/* Parallel lanes. Coordinates are absolute: +x on vertical runs, +y on horizontal
 * ones. Reversing the order of a path must never swap its physical sides. */
function layoutFlowLanes(tracks, stations) {
  const ports = [], joints = new Map();
  function port(point, neighbor, ids) {
    const cross = point[0] === neighbor[0] ? 0 : 1;
    const position = point[1 - cross];
    const direction = Math.sign(neighbor[1 - cross] - position);
    const p = {point, cross, position, direction, ids, adjacent: new Set()};
    ports.push(p);
    // Join only the same route on the same axis. A straight can pass through
    // a station, but a perpendicular crossing cannot merge the two runs.
    const key = point.join(",");
    if (!joints.has(key)) joints.set(key, [new Map(), new Map()]);
    const axes = joints.get(key);
    p.peers = axes[cross];
    if (stations.has(key)) p.station = axes;
    for (const id of ids) {
      const other = p.peers.get(id);
      if (other) {
        p.adjacent.add(other);
        other.adjacent.add(p);
      } else p.peers.set(id, p);
    }
    return p;
  }

  // A straight carries the same slots from end to end. Each rounded turn
  // instead couples two independent runs, one for each tangent.
  for (const {pieces, ids} of tracks) {
    for (const piece of pieces) {
      const a = piece.a = port(piece.start, piece.ctrl || piece.end, ids);
      const b = piece.b = port(piece.end, piece.ctrl || piece.start, ids);
      if (piece.type === "L") {
        a.adjacent.add(b);
        b.adjacent.add(a);
      } else {
        a.bend = b;
        b.bend = a;
      }
    }
  }

  const runs = [];
  for (const seed of ports) {
    if (seed.run) continue;
    const run = collectFlowRun(seed);
    rankFlowRun(run);
    runs.push(run);
  }

  // Carry the relative order around corners, starting at the most constrained
  // trunk. This also works for consecutive turns with no straight between them.
  runs.sort((a, b) => b.priority - a.priority
    || b.order.length - a.order.length || a.key.localeCompare(b.key));
  for (const root of runs) {
    if (root.assigned) continue;
    const queue = [root];
    root.assigned = true;
    for (const run of queue) {
      if (run.priority === 3) orderFlowExits(run);
      placeFlowLanes(run);
      for (const p of run.ports) {
        if (!p.bend) continue;
        const next = p.bend.run;
        if (next.assigned || p.ids.length < 2) continue;
        const shared = new Set(p.ids);
        const ordered = run.order.filter((lane) => shared.has(lane.id));
        if (p.side !== p.bend.side) ordered.reverse();
        let index = 0;
        next.order = next.order.map((lane) => shared.has(lane.id) ? next.lanes.get(ordered[index++].id) : lane);
        next.assigned = true;
        queue.push(next);
      }
    }
  }
}

// Flood one straight run and record the span and shared slots of each lane.
function collectFlowRun(seed) {
  const run = {lanes: new Map(), ports: [seed], longest: 0, limit: 6.4, lo: Infinity, hi: -Infinity};
  seed.run = run;
  for (const p of run.ports) {
    for (const other of p.adjacent) {
      if (other.run) continue;
      other.run = run;
      run.ports.push(other);
    }
    const {position} = p;
    run.lo = Math.min(run.lo, position);
    run.hi = Math.max(run.hi, position);
    if (p.bend) {
      const reach = p.bend.point[p.cross] - p.point[p.cross];
      p.side = Math.sign(reach);
      // Retain a positive tangent even on a turn smaller than the usual 24.
      run.limit = Math.min(run.limit, Math.abs(reach) * 0.75);
    }
    for (const id of p.ids) {
      if (!run.lanes.has(id)) {
        run.lanes.set(id, {id, lo: position, hi: position, rank: 0, turns: 0, exit: 0, groups: new Set()});
      }
      const lane = run.lanes.get(id);
      // Only a station can hide a handoff between disjoint tracks.
      lane.groups.add(p.station ? p.ids : p.peers);
      lane.lo = Math.min(lane.lo, position);
      lane.hi = Math.max(lane.hi, position);
      run.longest = Math.max(run.longest, lane.hi - lane.lo);
    }
  }
  run.key = [seed.cross, seed.point[seed.cross], run.lo, run.hi].join(",");
  run.order = [...run.lanes.values()];
  return run;
}

function rankFlowRun(run) {
  // Shorter routes peel off on their exit side. A route touching an interior
  // branch but continuing straight keeps its place in the through bundle.
  for (const p of run.ports) {
    if (!p.bend && !p.station) continue;
    // A visible exit must be outside the other lanes at this vertex, even
    // if its route continues straight or turns back at a distant station.
    const neighbors = [];
    if (p.bend && p.peers.size > p.ids.length) {
      const exiting = new Set(p.ids);
      for (const id of p.peers.keys()) {
        if (!exiting.has(id) && run.lanes.has(id)) neighbors.push(run.lanes.get(id));
      }
    }
    const {position} = p;
    for (const id of p.ids) {
      const lane = run.lanes.get(id);
      const side = p.side || p.station?.[1 - p.cross].get(id)?.direction;
      if (!side) continue;
      if (neighbors.length) lane.exit += side;
      for (const other of neighbors) {
        const [left, right] = side < 0 ? [lane, other] : [other, lane];
        (left.after ??= new Set()).add(right);
      }
      const inset = position === lane.lo ? lane.lo - run.lo : position === lane.hi ? run.hi - lane.hi : 0;
      lane.turns += side;
      if (inset > Math.abs(lane.rank) || (inset === Math.abs(lane.rank) && side < 0)) {
        lane.rank = side * inset;
      }
    }
  }
  run.order.sort((a, b) => a.exit - b.exit || a.rank - b.rank
    || a.turns - b.turns || a.id.localeCompare(b.id));
  run.priority = run.order.some((lane) => lane.after) ? 3
    : run.order.some((lane) => lane.rank !== 0) ? 2
    : Number(run.order.some((lane) => lane.turns !== run.order[0].turns));
}

// Stable topological sort. Retain the bend/trunk order among free lanes and
// use it to break ties if opposite exits impose conflicting requirements.
function orderFlowExits(run) {
  const pending = run.order;
  run.order = [];
  for (const lane of pending) {
    for (const next of lane.after || []) next.blocked = (next.blocked || 0) + 1;
  }
  while (pending.length) {
    const index = pending.findIndex((lane) => !lane.blocked);
    const [lane] = pending.splice(Math.max(0, index), 1);
    run.order.push(lane);
    for (const next of lane.after || []) next.blocked--;
  }
}

// Maintain order on every shared segment. Disjoint routes on opposite
// sides of a station may reuse a slot without leaving a gap in either bundle.
function placeFlowLanes(run) {
  const next = new Map();
  let last = 0, lo = Infinity, hi = -Infinity;
  for (const lane of run.order) {
    let slot = 0;
    for (const group of lane.groups) slot = Math.max(slot, next.get(group) || 0);
    for (const group of lane.groups) next.set(group, slot + 1);
    lane.slot = slot;
    last = Math.max(last, slot);
    if (lane.hi - lane.lo === run.longest) {
      lo = Math.min(lo, slot);
      hi = Math.max(hi, slot);
    }
  }
  // Center the longest through lanes, including half slots for even counts.
  const center = (lo + hi) / 2;
  const pitch = Math.min(last <= 1 ? 5 : last === 2 ? 4.6 : 3.8, run.limit / Math.max(1, center, last - center));
  for (const lane of run.order) lane.offset = (lane.slot - center) * pitch;
}

function flowLaneCoordinate(port, id) {
  return port.point[port.cross] + port.run.lanes.get(id).offset;
}

function flowLanePoint(port, id) {
  const point = port.point.slice();
  point[port.cross] = flowLaneCoordinate(port, id);
  return point;
}

function flowLanePath(pieces, id, lines) {
  const xy = (pt) => pt.map((n) => Number(n.toFixed(3))).join(",");
  const commands = ["M" + xy(flowLanePoint(pieces[0].a, id))];
  for (const [i, {a, b, type}] of pieces.entries()) {
    const end = flowLanePoint(b, id);
    if (type === "L") {
      // A merged track can turn sharply inside a station. Intersect both
      // shifted axes there so neither straight tapers towards the node.
      const next = pieces[i + 1]?.a;
      if (next && next.cross !== b.cross) end[next.cross] = flowLaneCoordinate(next, id);
      // Arrow anchors refer to the original centerline, before the turn is shifted.
      lines.push({cross: a.cross, fixed: a.point[a.cross], start: a.position, end: b.position,
        shifted: end[a.cross]});
      commands.push("L" + xy(end));
    } else {
      // The shifted tangents intersect at the unique quadratic control point.
      const ctrl = end.slice();
      ctrl[a.cross] = flowLaneCoordinate(a, id);
      commands.push("Q" + xy(ctrl) + " " + xy(end));
    }
  }
  return commands.join(" ");
}

// Counts, health and SVG paint order can change without changing the geometry.
// Keep only the last plan, without retaining DOM elements or the layout graph.
function planFlowLanes(tracks, stations, previous) {
  const key = JSON.stringify([tracks, [...stations]]);
  if (previous?.key === key) return previous;

  const parsed = tracks.map(({d, ids}) => ({pieces: parseTrackPieces(d), ids}));
  layoutFlowLanes(parsed, stations);
  const routes = new Map();
  const bands = parsed.map(({pieces, ids}) => {
    if (!pieces.length || !ids.length) return null;
    const touchesAgent = stations.get(pieces[0].start.join(",")) || stations.get(pieces.at(-1).end.join(","));
    const width = [0, touchesAgent ? 2.2 : 2.6, 2.4, 2.2, 1.9][ids.length]
      ?? Math.max(1.2, Math.min(1.7, 9.6 / ids.length));
    const paths = new Map();
    for (const id of ids) {
      if (!routes.has(id)) routes.set(id, {d: "", lines: []});
      const route = routes.get(id);
      const d = flowLanePath(pieces, id, route.lines);
      paths.set(id, d);
      route.d += route.d ? " " + d : d;
    }
    return {width, paths};
  });
  return {key, bands, routes};
}
