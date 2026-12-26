// Run the policy controls with a small DOM stand-in, without browser dependencies.
const test = require("node:test");
const assert = require("node:assert/strict");
const {readFileSync} = require("node:fs");
const {join} = require("node:path");
const {runInNewContext} = require("node:vm");

const source = readFileSync(join(__dirname, "../../dashboard/templates/dashboard.js"), "utf8");
function dashboard(admin) {
  const elements = {};
  const $ = id => elements[id] ??= {dataset: {}, hidden: true, scrollIntoView() {}};
  const context = {
    $, window: {confirm: () => true},
    document: {querySelectorAll: () => [$("policy-refresh"), $("policy-value")]},
    currentData: {dashboard_admin: admin, entry_connected: true, nodes: [
      {node_id: "master", revocation_version: "1", connected: true, agents: [{id: "test", fingerprint: "a".repeat(64), expires_at: 2000000000}]}
    ]},
    escapeText: String, escapeAttribute: String, nodeName: () => "master", statePill: String, fmtUptime: String,
  };
  runInNewContext(source.slice(source.indexOf("let policy = null;"), source.indexOf("function renderServices(")), context);
  context.renderAgents(context.currentData);
  return context;
}

test("read-only connections never render device actions", () => {
  const ui = dashboard(false);
  assert.equal(ui.$("policy-refresh").hidden, true);
  assert.match(ui.$("policy-status").textContent, /Read-only/);
  assert.doesNotMatch(ui.$("agent-body").innerHTML, /data-action/);
});

test("device and policy rows submit the selected ID with the latest version", async () => {
  const ui = dashboard(true);
  const edits = [];
  ui.fetch = async (_, options) => {
    if (options.body) edits.push(JSON.parse(options.body));
    const policy = {version: String(edits.length + 1), disabled_ids: edits.length === 1 ? ["test"] : [], revoked_fingerprints: []};
    return {ok: true, headers: {get: () => "application/json"}, json: async () => ({policy})};
  };
  for (const table of ["agent-body", "policy-body"]) {
    const body = ui.$(table);
    const [, action, value] = body.innerHTML.match(/data-action="(\w+)" data-value="([^"]+)"/);
    await body.onclick({target: {closest: () => ({dataset: {action, value}})}});
  }
  assert.deepEqual(edits, [{action: "disable", value: "test", version: "1"}, {action: "enable", value: "test", version: "2"}]);
});

test("controls stay disabled across polls and errors are displayed once", async () => {
  const ui = dashboard(true);
  assert.match(ui.$("agent-body").innerHTML, /data-action="revoke"/);
  for (const error of ["Stale version. Refresh and retry.", "Management requires the configured Dashboard."]) {
    let finish;
    ui.fetch = () => new Promise(resolve => { finish = resolve; });
    const pending = ui.managePolicy();
    ui.renderAgents(ui.currentData);
    assert.equal(ui.$("policy-refresh").disabled, true);
    assert.equal(ui.$("policy-value").disabled, true);
    finish({ok: false, headers: {get: () => "application/json"}, json: async () => ({error})});
    await pending;
    assert.equal(ui.$("policy-refresh").disabled, false);
    assert.equal(ui.$("policy-status").textContent, error);
  }
});
