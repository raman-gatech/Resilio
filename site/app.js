// Scripted illustration: token labels stand in for random backend UUIDs.
const INITIAL_NODES = () => [
  { id: "ingest", label: "1. ingest", deps: "root", state: "PENDING", worker: "-", token: "" },
  { id: "enrich", label: "2a. enrich", deps: "depends: ingest", state: "PENDING", worker: "-", token: "" },
  { id: "score", label: "2b. score", deps: "depends: ingest", state: "PENDING", worker: "-", token: "" },
  { id: "publish", label: "3. publish", deps: "depends: enrich, score", state: "PENDING", worker: "-", token: "" }
];

const sim = {
  step: 0,
  killed: false,
  timer: null,
  nodes: INITIAL_NODES(),
  workers: {
    w1: { name: "worker-1", alive: true, task: "idle" },
    w2: { name: "worker-2", alive: true, task: "idle" }
  },
  log: []
};

const els = {
  dag: document.getElementById("dag-nodes"),
  workers: document.getElementById("worker-strip"),
  log: document.getElementById("sim-log"),
  wfStatus: document.getElementById("wf-status"),
  wfCounter: document.getElementById("wf-counter"),
  wfStep: document.getElementById("wf-step-label"),
  btnStep: document.getElementById("sim-step"),
  btnKill: document.getElementById("sim-kill"),
  btnAuto: document.getElementById("sim-auto"),
  btnReset: document.getElementById("sim-reset")
};

function pushLog(msg, kind = "") {
  sim.log.unshift({ msg, kind });
  sim.log = sim.log.slice(0, 20);
}

function stopAuto() {
  if (sim.timer) {
    clearInterval(sim.timer);
    sim.timer = null;
  }
  els.btnAuto.textContent = "Auto-Run";
}

function resetSim() {
  stopAuto();
  sim.step = 0;
  sim.killed = false;
  sim.nodes = INITIAL_NODES();
  sim.workers = {
    w1: { name: "worker-1", alive: true, task: "idle" },
    w2: { name: "worker-2", alive: true, task: "idle" }
  };
  sim.log = [];
  pushLog("TX COMMIT: workflow_runs inserted (remaining_tasks=4) + outbox[ingest]");
  render();
}

function nodeById(id) {
  return sim.nodes.find((n) => n.id === id);
}

function advanceSim() {
  const ingest = nodeById("ingest");
  const enrich = nodeById("enrich");
  const score = nodeById("score");
  const publish = nodeById("publish");

  if (publish.state === "SUCCEEDED") {
    stopAuto();
    return;
  }

  sim.step += 1;

  if (ingest.state === "PENDING") {
    ingest.state = "RUNNING";
    ingest.worker = "worker-1";
    ingest.token = "lease-a";
    sim.workers.w1.task = "ingest (token=lease-a)";
    pushLog("OUTBOX -> Redis XADD stream:tasks id=ingest");
    pushLog("CLAIM: worker-1 acquired lease on ingest (token=lease-a)");
  } else if (ingest.state === "RUNNING") {
    ingest.state = "SUCCEEDED";
    sim.workers.w1.task = "idle";
    enrich.state = "QUEUED";
    score.state = "QUEUED";
    pushLog("TX COMMIT: ingest SUCCEEDED (remaining_tasks=3), fan-out outbox[enrich, score]", "ok");
  } else if (enrich.state === "QUEUED" && score.state === "QUEUED") {
    enrich.state = "RUNNING";
    enrich.worker = "worker-1";
    enrich.token = "lease-b";
    score.state = "RUNNING";
    score.worker = "worker-2";
    score.token = "lease-c";
    sim.workers.w1.task = "enrich (token=lease-b)";
    sim.workers.w2.task = "score (token=lease-c)";
    pushLog("CLAIM: worker-1 -> enrich (token=lease-b) | worker-2 -> score (token=lease-c)");
  } else if (enrich.state === "ABANDONED") {
    enrich.state = "RUNNING";
    enrich.worker = "worker-2";
    enrich.token = "lease-d";
    sim.workers.w2.task = "enrich (token=lease-d)";
    pushLog("LEASE_EXPIRED -> RECLAIM: worker-2 owns enrich (token=lease-d); stale token=lease-b rejected (409)", "ok");
  } else if (score.state === "RUNNING") {
    score.state = "SUCCEEDED";
    sim.workers.w2.task = "idle";
    pushLog("TX COMMIT: score SUCCEEDED (remaining_tasks=2)", "ok");
    if (enrich.state === "RUNNING" && sim.workers.w1.alive) {
      enrich.state = "SUCCEEDED";
      sim.workers.w1.task = "idle";
      publish.state = "QUEUED";
      pushLog("TX COMMIT: enrich SUCCEEDED (remaining_tasks=1) -> outbox[publish]", "ok");
    }
  } else if (enrich.state === "RUNNING") {
    enrich.state = "SUCCEEDED";
    sim.workers.w2.task = "idle";
    publish.state = "QUEUED";
    pushLog("TX COMMIT: enrich SUCCEEDED via worker-2 (token=lease-d, remaining_tasks=1) -> outbox[publish]", "ok");
  } else if (publish.state === "QUEUED") {
    publish.state = "RUNNING";
    publish.worker = "worker-2";
    publish.token = "lease-e";
    sim.workers.w2.task = "publish (token=lease-e)";
    pushLog("CLAIM: worker-2 acquired lease on publish (token=lease-e)");
  } else if (publish.state === "RUNNING") {
    publish.state = "SUCCEEDED";
    sim.workers.w2.task = "idle";
    pushLog("WORKFLOW SUCCEEDED: remaining_tasks=0 (0 duplicate commits)", "ok");
    stopAuto();
  }

  render();
}

function injectKill() {
  const enrich = nodeById("enrich");
  if (!sim.workers.w1.alive) return;

  // Fast-forward until worker-1 is actively holding enrich if user clicks Kill early
  while (enrich.state === "PENDING" || enrich.state === "QUEUED") {
    advanceSim();
  }
  if (enrich.state !== "RUNNING" || enrich.worker !== "worker-1") {
    pushLog("SIGKILL skipped: worker-1 already finished enrich", "danger");
    render();
    return;
  }

  sim.killed = true;
  sim.workers.w1.alive = false;
  sim.workers.w1.task = "TERMINATED (SIGKILL)";
  enrich.state = "ABANDONED";
  pushLog("FAULT: SIGKILL sent to worker-1 mid-handler on enrich (token=lease-b)!", "danger");
  pushLog("HEARTBEAT TIMEOUT -> attempt 1 marked ABANDONED; awaiting reclaim", "danger");
  render();
}

function render() {
  const remaining = sim.nodes.filter((n) => n.state !== "SUCCEEDED").length;
  els.wfCounter.textContent = `remaining_tasks = ${remaining}`;
  els.wfStep.textContent = `Step ${sim.step}`;

  els.wfStatus.classList.remove("done", "fault");
  if (remaining === 0) {
    els.wfStatus.textContent = "SUCCEEDED";
    els.wfStatus.classList.add("done");
  } else if (sim.nodes.some((n) => n.state === "ABANDONED")) {
    els.wfStatus.textContent = "RECOVERING FAULT";
    els.wfStatus.classList.add("fault");
  } else {
    els.wfStatus.textContent = "RUNNING";
  }

  els.dag.innerHTML = sim.nodes
    .map(
      (n) => `
      <div class="dag-node state-${n.state}">
        <strong>${n.label}</strong>
        <span class="node-deps">${n.deps}</span>
        <div class="node-meta">${n.state}${n.token ? ` · ${n.worker} · token=${n.token}` : ""}</div>
      </div>`
    )
    .join("");

  els.workers.innerHTML = Object.values(sim.workers)
    .map(
      (w) => `
      <div class="worker-box ${w.alive ? "" : "dead"}">
        <strong>${w.name} (${w.alive ? "ONLINE" : "DEAD"})</strong>
        <span>${w.task}</span>
      </div>`
    )
    .join("");

  els.log.innerHTML = sim.log
    .map((item) => `<li class="${item.kind ? `evt-${item.kind}` : ""}">${item.msg}</li>`)
    .join("");

  els.btnStep.disabled = remaining === 0;
  els.btnKill.disabled = !sim.workers.w1.alive || remaining === 0;
}

els.btnStep.addEventListener("click", () => {
  stopAuto();
  advanceSim();
});
els.btnKill.addEventListener("click", injectKill);
els.btnReset.addEventListener("click", resetSim);
els.btnAuto.addEventListener("click", () => {
  if (sim.timer) {
    stopAuto();
    return;
  }
  if (sim.nodes.every((n) => n.state === "SUCCEEDED")) resetSim();
  els.btnAuto.textContent = "Pause";
  sim.timer = setInterval(() => {
    if (sim.step === 3 && !sim.killed) {
      injectKill();
    } else {
      advanceSim();
    }
  }, 1150);
});

// Tabs
document.querySelectorAll(".tab").forEach((tab) => {
  tab.addEventListener("click", () => {
    const id = tab.dataset.tab;
    document.querySelectorAll(".tab").forEach((t) => {
      const active = t === tab;
      t.classList.toggle("active", active);
      t.setAttribute("aria-selected", String(active));
    });
    document.querySelectorAll(".tab-panel").forEach((p) => {
      p.classList.toggle("hidden", p.id !== `tab-${id}`);
    });
  });
});

// Native <dialog closedby="any"> lightbox with Safari backdrop fallback
const dialog = document.getElementById("lightbox");
const lbImg = document.getElementById("lightbox-img");
const lbCap = document.getElementById("lightbox-caption");

document.querySelectorAll(".chart-btn").forEach((btn) => {
  btn.addEventListener("click", () => {
    lbImg.src = btn.dataset.src;
    lbImg.alt = btn.dataset.caption;
    lbCap.textContent = btn.dataset.caption;
    dialog.showModal();
  });
});
document.getElementById("lightbox-close").addEventListener("click", () => dialog.close());
dialog.addEventListener("click", (e) => {
  if (e.target === dialog) dialog.close();
});

resetSim();
advanceSim();
advanceSim();
advanceSim();
