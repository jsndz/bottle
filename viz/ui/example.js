import { $, element } from "./dom.js";
import { applyObject, manifestResource, requestJSON } from "./api.js";

export function mountExample({ goLive, refreshSnapshot, getRecordings, playRecording, listExampleResources }) {
  const exampleStorageKey = "bottle.visualizer.example";
  let exampleManifest = [];
  let exampleProgress = [];
  let exampleBusy = false;

  try {
    const saved = JSON.parse(sessionStorage.getItem(exampleStorageKey));
    if (Array.isArray(saved)) exampleProgress = saved;
  } catch {
    // The example can run without browser storage.
  }

  function saveExample() {
    try { sessionStorage.setItem(exampleStorageKey, JSON.stringify(exampleProgress)); } catch {}
  }

  function exampleStatus(message) {
    $("example-status").hidden = !message;
    $("example-status").textContent = message;
  }

  function renderExample() {
    const applied = exampleProgress.length;
    const next = exampleManifest[applied];
    const selected = $("example-service").value;
    const rows = exampleManifest.map((item, index) => {
      const recorded = exampleProgress[index];
      const state = recorded?.removed ? " · cleaned up" : recorded ? recorded.created ? " · applied" : " · already present" : "";
      const row = element("li", `${item.typeMeta.kind} ${item.metadata.name}${state}`);
      if (index === applied) row.dataset.current = "";
      return row;
    });
    $("example-steps").replaceChildren(...rows);
    $("example-next").textContent = !exampleManifest.length ? "Load example" :
      next ? `Apply ${next.typeMeta.kind} ${next.metadata.name}` : "Example applied";
    $("example-next").disabled = exampleBusy || !next;
    $("example-all").disabled = exampleBusy || !next;
    $("example-clean").hidden = !applied;
    $("example-clean").disabled = exampleBusy;
    const services = exampleManifest.slice(0, applied).filter(item => item.typeMeta.kind === "Service");
    $("example-service").replaceChildren(...services.map(item => element("option", item.metadata.name)));
    if (services.some(item => item.metadata.name === selected)) $("example-service").value = selected;
    $("example-inspect").hidden = !applied;
    $("example-replay").disabled = exampleBusy || !services.length;
  }

  async function withExample(action) {
    if (exampleBusy) return;
    exampleBusy = true;
    renderExample();
    try {
      if (!exampleManifest.length) exampleManifest = await requestJSON("/viz/example");
      await action();
    } catch (error) {
      exampleStatus(error.message);
    } finally {
      exampleBusy = false;
      renderExample();
      refreshSnapshot();
    }
  }

  async function applyExampleItem() {
    const item = exampleManifest[exampleProgress.length];
    const { object, created } = await applyObject(item, "", false);
    exampleProgress.push({ uid: object.metadata.uid, created });
    saveExample();
    renderExample();
    exampleStatus(created ? `Applied ${item.typeMeta.kind} ${item.metadata.name}.` : `Using existing ${item.typeMeta.kind} ${item.metadata.name}.`);
  }

  async function replayExample(name) {
    const index = exampleManifest.findIndex(item => item.typeMeta.kind === "Service" && item.metadata.name === name);
    const service = exampleManifest[index];
    const progress = exampleProgress[index];
    if (!service || !progress) throw new Error("Apply this Service before replaying it.");
    const namespace = service.metadata.namespace || "default";
    const id = `services/${namespace}/${name}#${progress.uid}`;
    exampleStatus(`Finding the recorded flow for ${name}…`);
    let recordings = getRecordings();
    let trace = recordings.find(recording => recording.id === id);
    for (let attempt = 0; attempt < 16; attempt++) {
      const hasTargets = trace?.steps.some(step =>
        ["CREATE_ENDPOINTS", "UPDATE_ENDPOINTS"].includes(step.action) && step.payload?.subsets?.length);
      if (hasTargets && trace.steps.some(step => step.action === "UPDATE_DNS")) break;
      await new Promise(resolve => setTimeout(resolve, 250));
      recordings = getRecordings();
      trace = recordings.find(recording => recording.id === id);
    }
    if (!trace) {
      recordings = await requestJSON("/viz/traces");
      trace = recordings.find(recording => recording.id === id);
    }
    if (!trace) throw new Error(`No retained recording for ${name}. Apply it in a fresh Bottle run to capture its creation.`);
    playRecording(trace, recordings);
    const ready = trace.steps.some(step =>
      ["CREATE_ENDPOINTS", "UPDATE_ENDPOINTS"].includes(step.action) && step.payload?.subsets?.length);
    exampleStatus(ready ? `Playing the recording for ${name}.` :
      `Playing the recording for ${name}. No running endpoint was recorded for this Service.`);
    setExampleOpen(false);
  }

  async function cleanExample() {
    for (let index = exampleProgress.length - 1; index >= 0; index--) {
      const entry = exampleProgress[index];
      if (!entry.created || entry.removed) continue;
      const { path } = manifestResource(exampleManifest[index]);
      try {
        const object = await requestJSON(path);
        if (object.metadata.uid === entry.uid) await requestJSON(path, "DELETE");
      } catch (error) {
        if (error.status !== 404) throw error;
      }
      entry.removed = true;
      saveExample();
    }
    exampleProgress = [];
    saveExample();
    exampleStatus("Example resources created here were removed. Their recordings remain available.");
  }

  function setExampleOpen(open) {
    $("example-panel").hidden = !open;
    $("open-example").setAttribute("aria-expanded", open);
  }

  $("open-example").onclick = () => {
    const open = $("example-panel").hidden;
    setExampleOpen(open);
    if (open) withExample(async () => {});
  };
  $("example-next").onclick = () => withExample(async () => {
    goLive();
    await applyExampleItem();
  });
  $("example-all").onclick = () => withExample(async () => {
    goLive();
    while (exampleProgress.length < exampleManifest.length) await applyExampleItem();
    await replayExample($("example-service").value);
  });
  $("example-clean").onclick = () => withExample(cleanExample);
  $("example-replay").onclick = () => withExample(() => replayExample($("example-service").value));
  document.querySelectorAll("[data-example-get]").forEach(button => {
    button.onclick = () => listExampleResources(button.dataset.exampleGet);
  });
}
