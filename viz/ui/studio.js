import { openComponentModal } from "./component-modal.js";
import { $ } from "./dom.js";
import { renderRecordingList, renderTimeline } from "./flow-view.js";
import { highlightStep, mountTopology, selectComponent } from "./graph.js";
import { refreshSnapshot as loadSnapshot, renderInspector as renderInspectorView } from "./inspector.js";
import { appendRecordedStep, buildReplay } from "./recordings.js";
import { mountWorkflows } from "./workflows.js";

let traces = [];
let replay = null;
let current = null;
let live = true;
let liveQueue = [];
let liveTimer = null;
let playTimer = null;
let activeTab = "step";
let selectedNode = null;

function traceByID(id) {
  return traces.find(trace => trace.id === id);
}

function currentTrace() {
  return replay || traceByID(current?.traceId);
}

function renderList() {
  renderRecordingList(traces, currentTrace()?.id, startReplay);
}

function renderFlow(animate = true) {
  renderTimeline({ trace: currentTrace(), current, live, scrollToCurrent: animate, onSelectStep: selectStep });
  if (animate) highlightStep(current);
  if (activeTab === "step" && !selectedNode) renderInspector();
}

function renderInspector() {
  renderInspectorView({
    tab: activeTab,
    selectedNode,
    step: current,
    trace: currentTrace(),
    recordings: traces,
    onSelectStep: selectStep,
    onSelectTrace: startReplay,
    onOpenKV: () => activateTab("kv"),
    onOpenModal: openComponentModal,
  });
}

function refreshSnapshot() {
  return loadSnapshot(() => {
    if (activeTab !== "step") renderInspector();
  });
}

function inspectComponent(id) {
  selectedNode = id;
  setPanel("inspector", true);
  activateTab("step", true);
  selectComponent(id);
  if (matchMedia("(max-width: 875px)").matches) $("inspector").scrollIntoView({ block: "nearest" });
}

function setMode(isLive) {
  live = isLive;
  $("mode-label").textContent = live ? "Mode: Live" : "Mode: Replay";
  $("btn-mode").classList.toggle("is-live", live);
  clearTimeout(liveTimer);
  liveTimer = null;
  liveQueue = [];
}

function startReplay(trace, { stepID, recordings = traces } = {}) {
  stopPlay();
  setMode(false);
  replay = buildReplay(trace, recordings);
  current = replay.steps.find(step => step.id === stepID) ?? replay.steps[0];
  showStepInspector();
  renderList();
  renderFlow();
}

function stopPlay() {
  clearTimeout(playTimer);
  playTimer = null;
  $("play-label").textContent = "Play";
  $("btn-play").classList.remove("is-playing");
}

function selectStep(index) {
  stopPlay();
  const trace = currentTrace();
  const step = trace?.steps[index];
  if (!step) return;
  if (live) startReplay(trace, { stepID: step.id });
  else {
    current = step;
    showStepInspector();
    renderFlow();
  }
}

function scheduleNext() {
  playTimer = setTimeout(() => {
    const index = replay.steps.findIndex(step => step.id === current.id);
    if (index >= replay.steps.length - 1) {
      stopPlay();
      return;
    }
    current = replay.steps[index + 1];
    renderFlow();
    scheduleNext();
  }, Number($("speed").value));
}

function togglePlay() {
  if (playTimer) {
    stopPlay();
    return;
  }
  if (live && currentTrace()) startReplay(currentTrace());
  if (!replay?.steps.length) return;
  if (current === replay.steps.at(-1)) current = replay.steps[0];
  renderFlow();
  $("play-label").textContent = "Pause";
  $("btn-play").classList.add("is-playing");
  scheduleNext();
}

function goLive() {
  stopPlay();
  replay = null;
  setMode(true);
  if (selectedNode) showStepInspector();
  showLatest();
}

function showLatest() {
  current = traces[0]?.steps.at(-1) ?? null;
  renderList();
  renderFlow();
}

function showNextLive() {
  liveTimer = null;
  while (liveQueue.length && !traceByID(liveQueue[0].traceId)?.steps.some(step => step.id === liveQueue[0].id)) {
    liveQueue.shift();
  }
  if (!liveQueue.length) return;
  current = liveQueue.shift();
  renderList();
  renderFlow();
  liveTimer = setTimeout(showNextLive, liveQueue.length > 25 ? 85 : 380);
}

function connectStream() {
  const badge = $("conn-badge");
  const stream = new EventSource("/viz/stream");
  stream.onerror = () => {
    badge.textContent = "Reconnecting…";
    badge.className = "badge";
  };
  stream.addEventListener("history", event => {
    traces = JSON.parse(event.data);
    badge.textContent = "Connected";
    badge.className = "badge live";
    if (live) {
      setMode(true);
      showLatest();
    } else {
      renderList();
    }
    refreshSnapshot();
  });
  stream.addEventListener("step", event => {
    const step = JSON.parse(event.data);
    appendRecordedStep(traces, step);
    if (live) {
      liveQueue.push(step);
      if (liveQueue.length > 1024) liveQueue = liveQueue.slice(-1024);
      if (!liveTimer) showNextLive();
    } else {
      renderList();
    }
  });
}

function activateTab(name, keepNode = false) {
  activeTab = name;
  if (!keepNode && selectedNode) {
    selectedNode = null;
    selectComponent(selectedNode);
  }
  for (const tab of document.querySelectorAll(".tab")) {
    const active = tab.dataset.tab === name;
    tab.classList.toggle("active", active);
    tab.setAttribute("aria-selected", active);
    tab.tabIndex = active ? 0 : -1;
  }
  $("inspector-body").setAttribute("aria-labelledby", `tab-${name}`);
  $("inspector-body").scrollTop = 0;
  renderInspector();
  if (name !== "step") refreshSnapshot();
}

function showStepInspector() {
  if (activeTab !== "step" || selectedNode) activateTab("step");
}

function setPanel(panel, visible) {
  $("layout").classList.toggle(`${panel}-collapsed`, !visible);
  $(`toggle-${panel}`).setAttribute("aria-expanded", visible);
  $(panel).inert = !visible;
}

for (const panel of ["explorer", "inspector"]) {
  const toggle = $(`toggle-${panel}`);
  toggle.onclick = () => setPanel(panel, toggle.getAttribute("aria-expanded") !== "true");
  $(`hide-${panel}`).onclick = () => {
    setPanel(panel, false);
    toggle.focus();
  };
}

$("event-toggle").onclick = () => {
  const visible = $("event-content").hidden;
  $("event-content").hidden = !visible;
  $("event-panel").classList.toggle("collapsed", !visible);
  const button = $("event-toggle");
  button.setAttribute("aria-expanded", visible);
  button.title = visible ? "Collapse Event Timeline" : "Expand Event Timeline";
  button.setAttribute("aria-label", button.title);
  if (visible) renderFlow(false);
};

function stepBy(direction) {
  const steps = currentTrace()?.steps ?? [];
  const index = steps.findIndex(step => step.id === current?.id);
  if (index >= 0 && index + direction >= 0 && index + direction < steps.length) selectStep(index + direction);
}

$("btn-play").onclick = togglePlay;
$("btn-prev").onclick = () => stepBy(-1);
$("btn-next").onclick = () => stepBy(1);
$("btn-mode").onclick = () => {
  if (live && currentTrace()) startReplay(currentTrace(), { stepID: current?.id });
  else if (!live) goLive();
};
$("speed").onchange = () => {
  if (!playTimer) return;
  clearTimeout(playTimer);
  scheduleNext();
};
$("btn-refresh").onclick = refreshSnapshot;

const tabs = [...document.querySelectorAll(".tab")];
tabs.forEach((tab, index) => {
  tab.onclick = () => activateTab(tab.dataset.tab);
  tab.onkeydown = event => {
    let next;
    switch (event.key) {
      case "ArrowLeft": next = (index - 1 + tabs.length) % tabs.length; break;
      case "ArrowRight": next = (index + 1) % tabs.length; break;
      case "Home": next = 0; break;
      case "End": next = tabs.length - 1; break;
      default: return;
    }
    event.preventDefault();
    event.stopPropagation();
    tabs[next].click();
    tabs[next].focus();
  };
});
document.addEventListener("keydown", event => {
  if (event.defaultPrevented || event.metaKey || event.ctrlKey || event.altKey ||
      event.target.closest?.("input, textarea, select, dialog, [contenteditable], .graph-node")) return;
  if (event.key === " " && !event.target.closest?.("button, a")) {
    if ($("btn-play").disabled) return;
    event.preventDefault();
    togglePlay();
  } else if (event.key === "ArrowLeft" || event.key === "ArrowRight") {
    event.preventDefault();
    stepBy(event.key === "ArrowLeft" ? -1 : 1);
  }
});
setInterval(() => {
  if (activeTab !== "step" && !$("inspector").inert) refreshSnapshot();
}, 2500);

mountTopology(inspectComponent, openComponentModal);
mountWorkflows({
  goLive,
  refreshSnapshot,
  getRecordings: () => traces,
  playRecording: (trace, recordings) => {
    startReplay(trace, { recordings });
    togglePlay();
  },
});
renderList();
renderFlow();
connectStream();
