(() => {
  const form = $("up-form");
  const feedback = $("up-feedback");
  const fileInput = $("up-file");
  function updateFilename() {
    $("up-filename").textContent = fileInput.value && fileInput.files[0]?.name || "No file selected";
  }
  fileInput.onchange = updateFilename;
  const buttons = form.querySelectorAll("button");
  const steps = $("up-steps").children;
  let data, busy = "", refresh;
  const stage = {cancel: 0, rollback: 2, resolve: 2, prepare: 0, confirm: 1, recheck: 2, arm: 2, go: 2, verify: 3, commit: 3, completed: 4};
  const titles = {
    idle: "Ready for a release", prepare: "Preparing files", confirm: "Ready to switch",
    recheck: "Rechecking hosts", arm: "Waiting for all hosts", go: "Upgrading hosts",
    verify: "Verifying cluster", commit: "Saving rollback packages", completed: "Upgrade complete",
    cancel: "Cancelling", cancelled: "Preparation cancelled", paused: "Upgrade paused",
    resolve: "Checking repaired hosts", resolved: "Recovered run closed",
    rollback: "Restoring packages", rolled_back: "Rollback finished", disabled: "Upgrade unavailable"
  };
  function renderSteps(s) {
    const paused = s.phase === "paused";
    const phase = paused ? s.resume : s.phase;
    const preparing = busy === "prepare" || s.busy;
    const uploadFailed = !preparing && !paused && s.upload_error;
    const current = preparing || uploadFailed ? 0 : stage[phase];
    const failed = paused || uploadFailed;
    Array.from(steps).forEach((step, index) => {
      const state = index < current ? "done" : index === current ? (failed ? "paused" : "current") : "pending";
      if (step.dataset.state === state) return;
      step.dataset.state = state;
      step.setAttribute("aria-label", step.textContent + ", " + state);
      if (index === current) step.setAttribute("aria-current", "step");
      else step.removeAttribute("aria-current");
    });
  }

  function renderUpgrade(s) {
    if (data?.run !== s.run) $("up-ack").checked = false;
    data = s;
    const fresh = ["idle", "cancelled", "completed", "rolled_back", "resolved"].includes(s.phase);
    const nodes = fresh ? [...new Set([...s.members, ...s.online])] : s.targets || s.online;
    const removable = s.removable || [];
    const member = $("up-member");
    if (Array.from(member.options, o => o.value).join() !== removable.join()) {
      member.replaceChildren(...removable.map(id => new Option(id, id)));
    }
    $("up-maintenance").hidden = !removable.length;
    const paused = s.phase === "paused";
    const cancel = s.phase === "confirm" || paused && ["prepare","recheck","arm"].includes(s.resume);
    renderSteps(s);
    const title = paused ? "Paused · " + (titles[s.resume] || s.resume) : titles[s.phase] || s.phase;
    const heading = busy === "prepare" ? "Uploading package" : s.busy ? "Verifying package…" :
      [title, s.version].filter(Boolean).join(" · ");
    if ($("up-phase").textContent !== heading) $("up-phase").textContent = heading;
    if (!busy && feedback.dataset.progress) {
      feedback.textContent = s.busy ? "Verifying package…" : "";
      if (!s.busy) delete feedback.dataset.progress;
    }
    $("up-count").textContent = s.online.length + " connected";
    $("up-note").textContent = !s.admin ? "Read-only. A live local Master administrator connection is required for changes." :
      fresh ? "Preparation leaves all running services and live files unchanged." :
      s.phase === "confirm" ? "Confirmation starts the maintenance window. The Dashboard will reconnect automatically." :
      paused ? "Check the affected hosts before continuing." : "Progress is saved. You can close this page.";
    const error = s.error || (busy === "prepare" ? "" : s.upload_error) || "";
    if ($("up-error").textContent !== error) $("up-error").textContent = error;
    $("up-targets").replaceChildren(...nodes.map(id => {
      const row = document.createElement("tr");
      row.insertCell().textContent = id + (id === s.master ? " · Master" : "");
      row.insertCell().textContent = s.online.includes(id) ? "Connected" : "Offline";
      const cell = row.insertCell();
      const result = s.results?.[id];
      if (result) {
        const pill = document.createElement("span");
        const tone = result === "succeeded" ? "good" : ["failed", "interrupted"].includes(result) ? "critical"
          : result === "unconfirmed" ? "warning" : "pending";
        pill.className = "state-pill " + tone;
        pill.textContent = result[0].toUpperCase() + result.slice(1);
        cell.appendChild(pill);
      } else cell.textContent = "—";
      row.classList.toggle("offline", !s.online.includes(id));
      const failure = s.failures?.[id];
      if (failure && paused && failure.step === (s.resume === "go" ? "upgrade" : s.resume)) {
        row.classList.add("failed");
        const {restored = [], errors = {}} = failure.recovery || {};
        row.lastChild.textContent = [failure.error, restored.length ? "Restored " + restored.join(", ") : "",
          ...Object.entries(errors).map(([name, reason]) => name + " · " + reason)].filter(Boolean).join("\n");
      }
      return row;
    }));
    $("up-risk").hidden = s.phase !== "confirm" || !s.missing_baseline?.length;
    $("up-missing").textContent = (s.missing_baseline || []).join(", ");
    $("up-file-label").hidden = !fresh;
    const actions = {prepare:fresh, confirm:s.phase === "confirm", cancel, resume:paused,
                     rollback:paused && ["go","verify"].includes(s.resume),
                     remove:removable.length > 0, resolve:paused && s.resume !== "resolve"};
    form.dataset.busy = String(Boolean(busy));
    const disabled = Boolean(busy || s.busy || !s.admin);
    fileInput.disabled = disabled;
    member.disabled = disabled;
    form.querySelector(".upgrade-actions").hidden = !actions.prepare && !actions.confirm && !actions.resume;
    for (const button of buttons) {
      button.hidden = !actions[button.value];
      button.disabled = button.hidden || disabled;
    }
  }
  async function update() {
    if (refresh || busy || location.hash !== "#upgrade") return;
    const request = new AbortController();
    refresh = request;
    try {
      const response = await fetch("/api/upgrade", {cache: "no-store", signal: request.signal});
      if (!response.ok) throw Error();
      const snapshot = await response.json();
      if (!request.signal.aborted) renderUpgrade(snapshot);
    } catch {
      if (request.signal.aborted) return;
      $("up-phase").textContent = "Reconnecting…";
      $("up-note").textContent = "Waiting for Dashboard to reconnect automatically. No action is needed.";
      $("up-count").textContent = "";
      form.dataset.busy = "false";
      if (feedback.dataset.progress) feedback.textContent = "";
      for (const button of buttons) button.disabled = true;
    } finally {
      if (refresh === request) refresh = null;
    }
  }

  function upload(url, headers, file) {
    return new Promise((resolve, reject) => {
      const xhr = new XMLHttpRequest();
      xhr.open("POST", url);
      xhr.responseType = "json";
      for (const [name, value] of Object.entries(headers)) xhr.setRequestHeader(name, value);
      const unit = file.size >= 2 ** 20 ? "MiB" : "KiB";
      const size = bytes => (bytes / (unit === "MiB" ? 2 ** 20 : 1024)).toFixed(1);
      feedback.dataset.progress = "true";
      feedback.textContent = "Uploading… 0%";
      xhr.upload.onprogress = ({loaded, total, lengthComputable}) => {
        const bytes = lengthComputable && total ? total : file.size;
        if (!bytes) return;
        const percent = Math.min(100, Math.floor(loaded * 100 / bytes));
        feedback.textContent = `Uploading… ${percent}% (${size(loaded)} / ${size(bytes)} ${unit})`;
      };
      xhr.upload.onload = () => {
        feedback.textContent = "Verifying package…";
        $("up-phase").textContent = "Verifying package…";
      };
      xhr.onload = () => resolve({ok: xhr.status >= 200 && xhr.status < 300, error: xhr.response?.error});
      xhr.onerror = xhr.onabort = xhr.ontimeout = reject;
      xhr.send(file);
    });
  }

  // Only deliberate button activation may start a workflow action.
  form.addEventListener("submit", e => e.preventDefault());
  form.addEventListener("keydown", e => {
    if (e.key === "Enter" && !e.isComposing && e.target.matches("#up-user, #up-token")) e.preventDefault();
  });
  form.addEventListener("click", async e => {
    const button = e.target.closest("button");
    if (!button || button.hidden || button.disabled || !data?.admin || busy || data.busy) return;
    const action = button.value;
    const file = fileInput.files[0];
    if (action === "prepare" && !file) { feedback.textContent = "Choose a release package."; return; }
    if (action === "confirm" && !$("up-risk").hidden && !$("up-ack").checked) {
      feedback.textContent = "Review the rollback warning."; return;
    }
    if (["confirm","rollback"].includes(action) && !window.confirm(
      (action === "confirm" ? "Upgrade" : "Roll back") + " all selected nodes? Services will be interrupted.")) return;
    const params = new URLSearchParams({action, run:data.run || "", accept_missing_baseline:$("up-ack").checked?"yes":"no"});
    if (action === "remove") {
      const node = $("up-member").value;
      if (!node || !window.confirm("Remove " + node + " from upgrade membership? Only remove retired nodes.")) return;
      params.set("node", node);
    }
    if (action === "resolve" && !window.confirm(
      "Close this run after manual repair? Deploy will check each host. This does not mark the upgrade successful.")) return;
    const headers = {"Content-Type":action === "prepare" ? "application/octet-stream":"application/json",
      "X-Upgrade-Operator":$("up-user").value, Authorization:"Bearer " + $("up-token").value};
    // A poll started before the click must not restore the previous controls.
    refresh?.abort();
    refresh = null;
    busy = action;
    renderUpgrade(data);
    const url = "/api/upgrade?" + params;
    try {
      let ok, error;
      if (action === "prepare") {
        ({ok, error} = await upload(url, headers, file));
      } else {
        feedback.textContent = "Submitting…";
        const response = await fetch(url, {method: "POST", headers, body: "{}"});
        ok = response.ok;
        error = (await response.json().catch(() => ({})))?.error;
      }
      if (ok) {
        $("up-token").value = "";
        if (action === "prepare") {
          fileInput.value = "";
          updateFilename();
        }
        else feedback.textContent = "";
      } else {
        delete feedback.dataset.progress;
        feedback.textContent = error || "Rejected. Check permissions and token.";
      }
    } catch {
      delete feedback.dataset.progress;
      feedback.textContent = "Connection lost. Check saved progress before retrying.";
    } finally {
      busy = "";
      form.dataset.busy = "false";
      update();
    }
  });
  window.addEventListener("hashchange", update);
  setInterval(update, 2000);
  update();
})();
