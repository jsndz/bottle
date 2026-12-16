import { openComponentModal } from "./component-modal.js";
import { $, element, icon, replaceRows } from "./dom.js";
import { highlightStep, mountTopology, nodeName, selectComponent } from "./graph.js";
import { renderInspector } from "./inspector.js";
import { buildReplay, eventCategory } from "./recordings.js";

let traces = [];
let snapshot = null;
let replay = null;
let current = null;
let playTimer = null;
let activeTab = "step";
let selectedNode = null;

function setPanel(name, open) {
  const layout = $("layout");
  const collapsed = open === undefined ? !layout.classList.contains(`${name}-collapsed`) : !open;
  layout.classList.toggle(`${name}-collapsed`, collapsed);
  $(`toggle-${name}`)?.setAttribute("aria-expanded", String(!collapsed));
}

function renderTraceList() {
  $("trace-count").textContent = traces.length;
  const rows = traces.map(trace => {
    const button = element("button", "", `trace-item ${replay?.id === trace.id ? "active" : ""}`);
    button.dataset.item = trace.id;
    const glyph = element("span", "", "trace-glyph");
    const kind = trace.id.split("/")[0];
    glyph.append(icon(kind === "pods" ? "pod" : kind === "services" ? "proxy" : "graph"));
    const body = element("span");
    body.append(
      element("span", kind.toUpperCase(), "trace-kind"),
      element("span", trace.title, "trace-title"),
      element("span", `${trace.steps.length} steps`, "trace-meta"),
    );
    button.append(glyph, body);
    button.onclick = () => selectTrace(trace);
    return button;
  });
  replaceRows($("trace-list"), rows);
}

function renderTimeline() {
  const steps = replay?.steps ?? [];
  const index = current ? steps.findIndex(step => step.id === current.id) : -1;
  $("flow-heading").textContent = replay ? replay.title : "";
  $("step-counter").textContent = `${index >= 0 ? index + 1 : 0} / ${steps.length}`;
  $("status-banner").textContent = current
    ? `${nodeName(current.from)} → ${nodeName(current.to)} · ${current.summary}`
    : "Select a recorded flow or press Play to step through Bottle.";
  const pct = steps.length && index >= 0 ? Math.round(((index + 1) / steps.length) * 100) : 0;
  $("progress-fill").style.width = `${pct}%`;
  $("execution-progress").setAttribute("aria-valuenow", String(pct));

  const rows = steps.map((step, i) => {
    const [category] = eventCategory(step);
    const row = element("button", "", `step-row log-columns ${current?.id === step.id ? "active" : ""}`);
    row.dataset.item = String(step.id);
    const time = new Date(step.timestamp).toLocaleTimeString([], { hour12: false });
    row.append(
      element("span", String(i + 1).padStart(2, "0"), "step-index"),
      element("span", time, "step-time"),
      element("span", step.action, `event-tag event-${category}`),
      element("span", nodeName(step.from), "step-route"),
      element("span", nodeName(step.to), "step-route"),
      element("span", step.summary, "step-summary"),
    );
    row.onclick = () => selectStep(i);
    return row;
  });
  replaceRows($("event-rows"), rows);
  if (current) {
    $("event-rows").querySelector(".step-row.active")?.scrollIntoView({ block: "nearest" });
  }
}

function updateInspector() {
  renderInspector({
    tab: activeTab,
    selectedNode,
    step: current,
    trace: replay,
    snapshot,
    onSelectStep: selectStep,
    onOpenKV: () => activateTab("kv"),
    onOpenModal: openComponentModal,
  });
}

function renderAll(animate = true) {
  renderTraceList();
  renderTimeline();
  if (animate) highlightStep(current);
  updateInspector();
}

function stopPlay() {
  clearTimeout(playTimer);
  playTimer = null;
  $("play-label").textContent = "Play";
  $("btn-play").classList.remove("is-playing");
}

function scheduleNext() {
  playTimer = setTimeout(() => {
    const steps = replay?.steps ?? [];
    const index = steps.findIndex(step => step.id === current?.id);
    if (index < 0 || index >= steps.length - 1) {
      stopPlay();
      return;
    }
    current = steps[index + 1];
    renderAll();
    scheduleNext();
  }, Number($("speed").value));
}

function togglePlay() {
  if (playTimer) return stopPlay();
  if (!replay?.steps.length) return;
  const steps = replay.steps;
  const index = steps.findIndex(step => step.id === current?.id);
  if (index >= steps.length - 1) current = steps[0];
  $("play-label").textContent = "Pause";
  $("btn-play").classList.add("is-playing");
  renderAll();
  scheduleNext();
}

function selectTrace(trace) {
  stopPlay();
  selectedNode = null;
  selectComponent(null);
  replay = buildReplay(trace, traces);
  current = replay.steps[0] ?? null;
  activateTab("step", false);
  renderAll();
}

function selectStep(index) {
  stopPlay();
  const step = replay?.steps[index];
  if (!step) return;
  selectedNode = null;
  selectComponent(null);
  current = step;
  activateTab("step", false);
  renderAll();
}

function activateTab(tab, redraw = true) {
  activeTab = tab;
  document.querySelectorAll(".tabs .tab").forEach(btn => {
    const on = btn.dataset.tab === tab;
    btn.classList.toggle("active", on);
    btn.setAttribute("aria-selected", String(on));
    btn.tabIndex = on ? 0 : -1;
  });
  if (redraw) updateInspector();
}

function inspectNode(id) {
  selectedNode = id;
  setPanel("inspector", true);
  selectComponent(id);
  activateTab("step", true);
}

async function boot() {
  mountTopology(inspectNode, openComponentModal);

  $("toggle-explorer").onclick = () => setPanel("explorer");
  $("hide-explorer").onclick = () => setPanel("explorer", false);
  $("toggle-inspector").onclick = () => setPanel("inspector");
  $("hide-inspector").onclick = () => setPanel("inspector", false);
  $("event-toggle").onclick = () => {
    const collapsed = $("event-panel").classList.toggle("collapsed");
    $("event-content").hidden = collapsed;
    $("event-toggle").setAttribute("aria-expanded", String(!collapsed));
  };

  document.querySelectorAll(".tabs .tab").forEach(btn => {
    btn.onclick = () => activateTab(btn.dataset.tab);
  });

  $("btn-play").onclick = togglePlay;
  $("btn-restart").onclick = () => selectStep(0);
  $("btn-prev").onclick = () => {
    const steps = replay?.steps ?? [];
    const index = steps.findIndex(step => step.id === current?.id);
    if (index > 0) selectStep(index - 1);
  };
  $("btn-next").onclick = () => {
    const steps = replay?.steps ?? [];
    const index = steps.findIndex(step => step.id === current?.id);
    if (index < steps.length - 1) selectStep(index + 1);
  };

  document.addEventListener("keydown", e => {
    if (e.target.closest("input, textarea, select, dialog") || e.metaKey || e.ctrlKey || e.altKey) return;
    if (e.key === " " && document.activeElement?.tagName !== "BUTTON") {
      e.preventDefault();
      togglePlay();
    } else if (e.key === "ArrowLeft") {
      $("btn-prev").click();
    } else if (e.key === "ArrowRight") {
      $("btn-next").click();
    }
  });

  try {
    const [tracesRes, snapRes] = await Promise.all([
      fetch("./data/traces.json"),
      fetch("./data/snapshot.json"),
    ]);
    traces = await tracesRes.json();
    snapshot = await snapRes.json();
    if (traces.length) selectTrace(traces[0]);
    else renderAll(false);
  } catch (err) {
    $("status-banner").textContent = `Could not load static trace data (${err.message}).`;
  }
}

boot();
