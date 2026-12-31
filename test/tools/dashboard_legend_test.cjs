// Exercise the topology legend with the same helpers as the Dashboard.
const test = require("node:test");
const assert = require("node:assert/strict");
const {readFileSync} = require("node:fs");
const {join} = require("node:path");
const {runInNewContext} = require("node:vm");

const source = readFileSync(join(__dirname, "../../dashboard/templates/dashboard.js"), "utf8");
const scope = {escapeText: String, escapeAttribute: String};
runInNewContext(source.slice(source.indexOf("function groupFlowRoutes("), source.indexOf("function renderLegendPopup(")), scope);
const {groupFlowRoutes, legendRouteRows, visibleServiceCount} = scope;

function route(id, count, protocol = "tls", producer = "origin") {
  return {id, service: "web", count, protocol, consumer: {peer: "client-" + id},
    producer: {peer: producer}, path: ["entry", "exit"]};
}

test("totals use only visible routes and retain distinct endpoints and protocols", () => {
  const web = [route("a", 8), route("b", 4), route("c", 10, "tcp", "other")];
  const groups = groupFlowRoutes([...web, {...route("d", 1), service: "dashboard"}]);
  assert.equal(groups.size, 2);
  assert.equal(groups.get("web").count, 22);
  assert.equal(groups.get("dashboard").count, 1);
  assert.equal(groupFlowRoutes(web.slice(0, 2)).get("web").count, 12);
  assert.equal(groupFlowRoutes([]).size, 0);
  const rows = legendRouteRows(groups.get("web").routes, true);
  assert.equal(rows.length, 3);
  assert.match(rows[0], /data-select-route="a"/);
  assert.match(rows[1], /client-b → origin<\/span>/);
  assert.match(rows[2], /TCP · entry → exit<\/span>/);
  assert.match(rows[2], /client-c → other<\/span>/);
  assert.match(legendRouteRows(web.slice(0, 2), false)[0], /class="legend-path">entry → exit</);
});

test("the last service can use the overflow space when all fit", () => {
  const ends = [104, 210, 323, 448, 548];
  assert.equal(visibleServiceCount([], 120, 72), 0);
  assert.equal(visibleServiceCount(ends, 548, 72), 5);
  assert.equal(visibleServiceCount(ends, 547, 72), 4);
  assert.equal(visibleServiceCount(ends, 395, 72), 3);
  assert.equal(visibleServiceCount(ends, 120, 72), 0);
});
