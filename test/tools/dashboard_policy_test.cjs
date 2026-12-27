// Run the policy controls with a small DOM stand-in, without browser dependencies.
const test = require("node:test");
const assert = require("node:assert/strict");
const {readFileSync} = require("node:fs");
const {join} = require("node:path");
const {runInNewContext} = require("node:vm");

const source = readFileSync(join(__dirname, "../../dashboard/templates/dashboard.js"), "utf8");
function dashboard(admin) {
  const elements = {};
  const actions = ["disable", "revoke"].map(action => ({dataset: {action}, hidden: true}));
  const $ = id => elements[id] ??= {
    dataset: {}, value: "", hidden: true, setCustomValidity(message) { this.validation = message; }, scrollIntoView() {}, setAttribute() {},
    replaceChildren() { this.innerHTML = ""; }, contains: () => false, querySelectorAll: () => id === "agent-dialog" ? actions : [],
    close(value) {
      if (!this.open) return;
      this.open = false;
      if (value) this.returnValue = value;
      this.onclose?.();
    },
    showModal() { this.open = true; },
  };
  $("revocations").hidden = !admin;
  const context = {
    $, actions, currentView: "agents",
    createPager: () => ({slice: visible => ({visible})}),
    updateMarkup(el, html) { el.innerHTML = html; return true; },
    fmtAxisDate: String, fmtAxisTime: String,
    openDetails: () => $("agent-body").onclick({target: {closest: () => ({dataset: {index: 0}})}}),

    document: {querySelectorAll: () => [$("policy-refresh"), $("policy-value")]},
    currentData: {dashboard_admin: admin, entry_connected: true, nodes: [
      {node_id: "master", revocation_version: "1", connected: true, agents: [{id: "test", role: "consumer", peer: "localhost", remaining_days: 30, fingerprint: "a".repeat(64), expires_at: 2000000000}]}
    ]},
    escapeText: String, escapeAttribute: String, nodeName: n => n.node_id, statePill: (tone, label) => label, fmtUptime: String,
  };
  const filter = source.slice(source.indexOf("function nodeFilterValue("), source.indexOf("function renderEvents("));
  runInNewContext(filter + source.slice(source.indexOf("let policy = null;"), source.indexOf("function renderServices(")), context);
  context.renderAgents(context.currentData);
  return context;
}

test("agent connections and revocations have their own dashboard tab", () => {
  const html = readFileSync(join(__dirname, "../../dashboard/templates/dashboard.html"), "utf8");
  assert.match(html, /href="#agents">Agents<\/a>/);
  for (const [id, view] of [["agent-body", "agents"], ["policy-status", "agents"], ["svc-body", "services"]]) {
    const position = html.indexOf(`id="${id}"`);
    assert.ok(position >= 0, id);
    const start = html.lastIndexOf("<section ", position);
    const section = html.slice(start, html.indexOf(">", start));
    assert.ok(section.includes(`data-views="${view}"`), id);
    assert.match(section, /\bhidden\b/);
  }
});

test("read-only connections never render device actions", () => {
  const ui = dashboard(false);
  assert.equal(ui.$("revocations").hidden, true);
  assert.equal(ui.$("access-label").textContent, "Read-only");
  ui.openDetails();
  assert.equal(ui.$("agent-dialog").open, true);
  assert.ok(ui.actions.every(action => action.hidden));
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
  ui.openDetails();
  assert.equal(ui.actions[0].hidden, false);
  const disable = ui.$("agent-dialog").onclick({target: {closest: () => ui.actions[0]}});
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(ui.$("policy-confirm").open, true);
  assert.equal(ui.$("policy-confirm").dataset.intent, "restrict");
  assert.equal(ui.$("confirm-device").textContent, "test");
  assert.equal(ui.$("confirm-fingerprint").hidden, true);
  assert.equal(edits.length, 0);
  ui.$("policy-confirm").close("apply");
  await disable;
  const body = ui.$("policy-body");
  const [, action, value] = body.innerHTML.match(/data-action="(\w+)" data-value="([^"]+)"/);
  const enable = body.onclick({target: {closest: () => ({dataset: {action, value}})}});
  assert.equal(ui.$("policy-confirm").dataset.intent, "restore");
  ui.$("policy-confirm").close("apply");
  await enable;
  assert.deepEqual(edits, [{action: "disable", value: "test", version: "1"}, {action: "enable", value: "test", version: "2"}]);
});

test("controls stay disabled across polls and errors are displayed once", async () => {
  const ui = dashboard(true);
  ui.openDetails();
  assert.equal(ui.actions[1].dataset.value, "a".repeat(64));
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

test("expiry counts exclude expired certificates and follow search", () => {
  const ui = dashboard(false);
  const agents = ui.currentData.nodes[0].agents;
  agents.push({...agents[0], id: "old", remaining_days: 0}, {...agents[0], id: "valid", remaining_days: 31});
  ui.renderAgents(ui.currentData);
  assert.equal(ui.$("agent-count").textContent, 3);
  assert.equal(ui.$("agent-due").textContent, 1);
  assert.equal(ui.$("agent-expired").textContent, 1);
  ui.$("agent-search").value = "OLD";
  ui.renderAgents(ui.currentData);
  assert.equal(ui.$("agent-count").textContent, 1);
  assert.equal(ui.$("agent-due").textContent, 0);
  assert.match(ui.$("agent-body").innerHTML, /old/);
});

test("late policy response cannot reveal controls on the services tab", async () => {
  const ui = dashboard(true);
  ui.fetch = async () => ({ok: true, headers: {get: () => "application/json"},
    json: async () => ({policy: {version: "1", disabled_ids: [], revoked_fingerprints: []}})});
  const pending = ui.managePolicy();
  ui.currentView = "services";
  await pending;
  assert.equal(ui.$("revocations").hidden, true);
});

test("cancel, Escape and loss of access never submit a pending change", async () => {
  const ui = dashboard(true);
  const writes = [];
  ui.fetch = async (_, options) => {
    if (options.body) writes.push(options.body);
    const policy = {version: "1", disabled_ids: [], revoked_fingerprints: []};
    return {ok: true, headers: {get: () => "application/json"}, json: async () => ({policy})};
  };
  await ui.managePolicy();
  ui.openDetails();
  for (const result of ["cancel", undefined]) {
    const pending = ui.managePolicy("revoke", "a".repeat(64));
    assert.equal(ui.$("agent-dialog").open, false);
    assert.equal(ui.$("confirm-value").textContent, "a".repeat(64));
    ui.$("policy-confirm").close(result);
    await pending;
    assert.equal(ui.$("agent-dialog").open, true);
  }
  const pending = ui.managePolicy("disable", "test");
  ui.currentData.dashboard_admin = false;
  ui.renderAgents(ui.currentData);
  await pending;
  assert.equal(ui.$("policy-confirm").open, false);
  assert.equal(ui.$("agent-dialog").open, false);
  assert.deepEqual(writes, []);
});

test("certificate identity survives disconnection, including the restore confirmation", async () => {
  const ui = dashboard(true);
  const fingerprint = "a".repeat(64);
  const writes = [];
  ui.fetch = async (_, options) => {
    if (options.body) writes.push(JSON.parse(options.body));
    const policy = {version: String(1 + writes.length), disabled_ids: [], revoked_fingerprints: []};
    if (writes.length === 1) {
      policy.revoked_fingerprints.push(fingerprint);
      policy.revoked_devices = {[fingerprint]: writes[0].device_id};
    }
    return {ok: true, headers: {get: () => "application/json"}, json: async () => ({policy})};
  };
  await ui.managePolicy();
  ui.openDetails();
  ui.currentData.nodes[0].agents = [];
  const revoke = ui.$("agent-dialog").onclick({target: {closest: () => ui.actions[1]}});
  assert.equal(ui.$("confirm-device").textContent, "test");
  ui.$("policy-confirm").close("apply");
  await revoke;
  assert.match(ui.$("policy-body").innerHTML, /test/);
  assert.equal(ui.$("policy-sync-summary").textContent, "0 of 1 nodes in sync");
  const fresh = dashboard(true);
  fresh.currentData.nodes[0].agents = [];
  fresh.fetch = ui.fetch;
  await fresh.managePolicy();
  assert.match(fresh.$("policy-body").innerHTML, /test/);
  const restore = fresh.managePolicy("unrevoke", fingerprint);
  assert.equal(fresh.$("confirm-device").textContent, "test");
  assert.equal(fresh.$("confirm-value").textContent, fingerprint);
  fresh.$("policy-confirm").close("apply");
  await restore;
  assert.deepEqual(writes, [{action: "revoke", value: fingerprint, version: "1", device_id: "test"}, {action: "unrevoke", value: fingerprint, version: "2"}]);
  assert.equal(fresh.certificateDevices().get(fingerprint), undefined);
  ui.currentData.nodes[0].revocation_version = "4";
  ui.renderAgents(ui.currentData);
  assert.match(ui.$("policy-sync-summary").textContent, /Refresh/);
  const unknown = ui.managePolicy("revoke", "b".repeat(64));
  assert.equal(ui.$("confirm-device").textContent, "Unknown device");
  ui.$("policy-confirm").close("cancel");
  await unknown;
});

test("manual revocation prefills an online ID and submits the offline ID with the fingerprint", async () => {
  const ui = dashboard(true);
  const writes = [];
  ui.fetch = async (_, options) => {
    if (options.body) writes.push(JSON.parse(options.body));
    const policy = {version: "1", disabled_ids: [], revoked_fingerprints: []};
    return {ok: true, headers: {get: () => "application/json"}, json: async () => ({policy})};
  };
  await ui.managePolicy();
  const select = ui.$("policy-action"), value = ui.$("policy-value"), device = ui.$("policy-device");
  select.value = "revoke";
  select.onchange();
  assert.equal(device.required, true);
  value.value = "A".repeat(64);
  value.oninput();
  assert.equal(device.value, "test");
  assert.match(ui.$("agent-body").innerHTML, /Certificate role">consumer/);
  for (const bad of ["a".repeat(63), "SHA1=" + "a".repeat(64), "aa:".repeat(32), "a:".repeat(63) + "a"]) {
    value.value = bad;
    value.oninput();
    assert.ok(value.validation);
    ui.$("policy-form").onsubmit({preventDefault() {}});
    assert.ok(!ui.$("policy-confirm").open);
  }
  value.value = "sha256 Fingerprint=" + Array(32).fill("BB").join(":");
  value.oninput();
  assert.equal(device.value, "");
  device.value = "offline-phone";
  const pending = ui.$("policy-form").onsubmit({preventDefault() {}});
  assert.equal(ui.$("confirm-value").textContent, "b".repeat(64));
  assert.equal(ui.$("confirm-device").textContent, "offline-phone");
  ui.$("policy-confirm").close("apply");
  await pending;
  assert.deepEqual(writes, [{action: "revoke", value: "b".repeat(64), device_id: "offline-phone", version: "1"}]);
  select.value = "disable";
  select.onchange();
  assert.ok(device.hidden && !device.required);
});
