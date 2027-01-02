// Exercise the upgrade page with native Node test tools and synthetic HTTP events.
const test = require("node:test");
const assert = require("node:assert/strict");
const {readFileSync} = require("node:fs");
const {join} = require("node:path");
const {runInNewContext} = require("node:vm");

const template = ext => readFileSync(join(__dirname, "../../dashboard/templates/upgrade." + ext), "utf8");
const html = template("html");
const source = template("js");
const tags = [...html.matchAll(/<button [^>]*value="(\w+)"[^>]*>/g)];
const tick = () => new Promise(resolve => setImmediate(resolve));

async function page(state = {}) {
  const events = {}, elements = {}, posts = [];
  const $ = id => elements[id] ??= {dataset: {}, textContent: "", value: "", replaceChildren() {}};
  const buttons = Object.fromEntries(tags.map(([, value]) => [value, {value}]));
  const steps = ["Prepare", "Confirm", "Upgrade", "Verify"].map(textContent => ({
    textContent, dataset: {}, setAttribute(k, v) { this[k] = v; }, removeAttribute(k) { delete this[k]; },
  }));
  $("up-steps").children = steps;
  $("up-member").options = [];
  $("up-member").replaceChildren = function (...options) { this.options = options; };
  $("up-file").files = [];
  Object.assign($("up-form"), {
    addEventListener(name, fn) { events[name] = fn; },
    querySelectorAll: () => Object.values(buttons), querySelector: $,
  });
  const ui = {
    $, buttons, steps, events, posts, location: {hash: "#upgrade"}, AbortController, URLSearchParams,
    state: {phase: "idle", members: [], online: [], admin: true, ...state},
    window: {addEventListener() {}, confirm: () => true},
    document: {createElement: () => ({insertCell: () => ({}), classList: {toggle() {}, add() {}}})},
    Option: class { constructor(label, value) { this.value = value; } },
    setInterval(fn) { ui.poll = fn; },
    fetch: async (url, options) => {
      if (options.method === "POST") posts.push({url, ...options});
      return {ok: !ui.offline, json: async () => ui.state};
    },
    XMLHttpRequest: class {
      upload = {};
      headers = {};
      open(method, url) { this.method = method; this.url = url; }
      setRequestHeader(key, value) { this.headers[key] = value; }
      send(file) { this.file = file; posts.push(this); }
    },
    click: value => events.click({target: {closest: () => buttons[value]}}),
    states: () => steps.map(s => s.dataset.state),
  };
  runInNewContext(source, ui);
  await tick();
  return ui;
}

test("credential Enter and implicit submit never trigger actions, even on confirmation", async () => {
  assert.equal(tags.length, 7);
  for (const [tag] of tags) assert.match(tag, /type="button"/);
  const ui = await page({phase: "confirm", run: "r"});
  for (const field of ["#up-user", "#up-token"]) {
    let blocked = false;
    ui.events.keydown({key: "Enter", target: {matches: s => s.includes(field)}, preventDefault() { blocked = true; }});
    assert.ok(blocked);
  }
  let prevented = false;
  ui.events.submit({submitter: ui.buttons.confirm, preventDefault() { prevented = true; }});
  assert.ok(prevented);
  for (const button of Object.values(ui.buttons).filter(b => b.hidden)) {
    assert.ok(button.disabled);
    await ui.click(button.value);
  }
  assert.equal(ui.posts.length, 0);
  await ui.click("confirm");
  assert.match(ui.posts[0].url, /action=confirm&run=r/);
});

test("paused substeps, verification, reconnect and read-only transitions", async () => {
  const ui = await page({phase: "paused", resume: "arm", error: "missing host", upload_error: "old upload"});
  assert.match(ui.$("up-phase").textContent, /Paused.*Waiting for all hosts/);
  assert.equal(ui.$("up-error").textContent, "missing host");
  assert.deepEqual(ui.states(), ["done", "done", "paused", "pending"]);
  assert.equal(ui.steps[2]["aria-current"], "step");
  ui.offline = true;
  await ui.poll();
  assert.match(ui.$("up-note").textContent, /reconnect automatically/);
  assert.ok(Object.values(ui.buttons).every(b => b.disabled));
  ui.offline = false;
  Object.assign(ui.state, {phase: "commit", admin: false, error: "", upload_error: ""});
  await ui.poll();
  assert.deepEqual(ui.states(), ["done", "done", "done", "current"]);
  ui.state.phase = "completed";
  ui.state.removable = ["old"];
  await ui.poll();
  assert.ok(ui.states().every(s => s === "done"));
  assert.equal(ui.$("up-maintenance").hidden, false);
  assert.equal(ui.buttons.remove.disabled, true);
  assert.equal(ui.$("up-form").dataset.busy, "false");
  await ui.click("remove");
  assert.equal(ui.posts.length, 0);
});

test("upload reports bytes, preserves credentials on 507 and clears file and token on 202", async () => {
  const ui = await page(), {$} = ui;
  const file = {name: "release.tar", size: 50 * 2 ** 20};
  $("up-user").value = "operator";
  $("up-token").value = "secret";
  $("up-file").files = [file];
  $("up-file").value = "release.tar";
  $("up-file").onchange();
  assert.equal($("up-filename").textContent, "release.tar");
  const failure = ui.click("prepare");
  const xhr = ui.posts[0];
  assert.equal(xhr.file, file);
  assert.equal(xhr.headers.Authorization, "Bearer secret");
  assert.equal(xhr.headers["Content-Type"], "application/octet-stream");
  assert.ok(ui.buttons.prepare.disabled);
  await ui.click("prepare");
  assert.equal(ui.posts.length, 1);
  xhr.upload.onprogress({lengthComputable: true, loaded: 21 * 2 ** 20, total: file.size});
  assert.equal($("up-feedback").textContent, "Uploading… 42% (21.0 / 50.0 MiB)");
  xhr.upload.onload();
  assert.equal($("up-feedback").textContent, "Verifying package…");
  xhr.status = 507;
  xhr.response = {error: "Not enough space"};
  xhr.onload();
  await failure;
  await tick();
  assert.equal($("up-feedback").textContent, "Not enough space");
  assert.equal($("up-token").value, "secret");
  assert.equal($("up-file").value, "release.tar");
  const success = ui.click("prepare");
  const retry = ui.posts[1];
  retry.upload.onload();
  retry.status = 202;
  ui.state.busy = true;
  retry.onload();
  await success;
  await tick();
  assert.equal($("up-feedback").textContent, "Verifying package…");
  assert.equal($("up-token").value, "");
  assert.equal($("up-file").value, "");
  assert.equal($("up-filename").textContent, "No file selected");
  assert.equal($("up-user").value, "operator");
  Object.assign(ui.state, {phase: "prepare", busy: false});
  await ui.poll();
  assert.equal($("up-feedback").textContent, "");
});
