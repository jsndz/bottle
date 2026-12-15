import { $, element, icon } from "./dom.js";
import { components, nodeName } from "./graph.js";
import { eventCategory } from "./recordings.js";

let snapshot = null;
let snapshotLoading = false;
let snapshotError = false;

function ioStage(kind, label, text) {
  const stage = element("div", "", `io-stage ${kind}`);
  stage.append(element("span", label, "io-stage-label"), element("span", text, "io-stage-text"));
  return stage;
}

function renderComponent(body, id, trace, onSelectStep, onOpenKV, onOpenModal) {
  const component = components[id];
  const meta = element("div", "", "component-meta");
  meta.append(element("span", "COMPONENT", "trace-kind"));
  if (component.layer) meta.append(element("span", component.layer, "component-layer"));
  body.append(meta, element("h3", component.label, "inspect-title"),
    element("p", component.detail, "muted"));

  const ioCard = element("div", "", "io-card");
  ioCard.append(
    ioStage("is-in", "Input", component.input),
    element("div", "↓", "io-stage-arrow"),
    ioStage("is-comp", "Component", component.sub),
    element("div", "↓", "io-stage-arrow"),
    ioStage("is-out", "Output", component.output),
  );
  body.append(ioCard);

  if (onOpenModal) {
    const animButton = element("button", "Animate data flow", "kv-jump-btn primary");
    animButton.onclick = () => onOpenModal(id);
    body.append(animButton);
  }

  if (component.responsibilities?.length) {
    body.append(element("h3", "What it does"));
    const list = element("ul", "", "resp-list");
    for (const item of component.responsibilities) list.append(element("li", item));
    body.append(list);
  }

  if (id === "kv" && onOpenKV) {
    const kvButton = element("button", "Browse live KV Store", "kv-jump-btn");
    kvButton.onclick = onOpenKV;
    body.append(kvButton);
  }

  const matching = (trace?.steps ?? []).map((step, index) => ({ step, index }))
    .filter(({ step }) => step.from === id || step.to === id);
  body.append(element("h3", `Events in this flow · ${matching.length}`));
  if (!matching.length) body.append(element("p", "Select a recording containing activity from this component.", "muted"));
  for (const { step, index } of matching) {
    const button = element("button", `${String(index + 1).padStart(2, "0")} · ${step.action}`, "component-event");
    button.setAttribute("aria-label", `Go to event ${index + 1}: ${step.summary}`);
    button.onclick = () => onSelectStep(index);
    body.append(button);
  }
}

export function renderInspector({ tab, selectedNode, step, trace, recordings, onSelectStep, onSelectTrace, onOpenKV, onOpenModal }) {
  const body = $("inspector-body");
  body.replaceChildren();
  if (tab === "kv") {
    renderKV(body);
    return;
  }
  if (tab === "state") {
    renderSnapshot(body);
    return;
  }
  if (selectedNode) {
    renderComponent(body, selectedNode, trace, onSelectStep, onOpenKV, onOpenModal);
    return;
  }
  if (!step) {
    const empty = element("div", "", "inspect-empty");
    empty.append(icon("inspect"), element("h3", "No event selected", "inspect-title"),
      element("p", "Select an event to see its resource, route, and payload. Select a graph node to inspect that component.", "muted"));
    body.append(empty);
    return;
  }

  const [category, categoryLabel] = eventCategory(step);
  const title = step.action.replaceAll("_", " ").split(" ")
    .map(word => ["KV", "DNS", "IPTABLES", "VIP", "HTTP", "RPC"].includes(word) ? word : word.toLowerCase()).join(" ");
  body.append(
    element("span", categoryLabel, `event-tag event-${category}`),
    element("h3", title[0].toUpperCase() + title.slice(1), "inspect-title"),
    element("p", step.summary, "muted"),
  );
  const details = element("dl", "", "details");
  for (const [key, value] of [
    ["Action", step.action], ["Source", nodeName(step.from)], ["Destination", nodeName(step.to)],
    ["Resource", step.resource], ["Time", new Date(step.timestamp).toISOString()],
  ]) {
    const row = element("div");
    row.append(element("dt", key), element("dd", value));
    details.append(row);
  }
  body.append(details);

  const payloadHeader = element("div", "", "payload-header");
  payloadHeader.append(element("h3", "Payload"));
  if (step.payload === undefined) {
    body.append(payloadHeader, element("p", "No payload recorded.", "muted"));
  } else {
    const json = JSON.stringify(step.payload, null, 2);
    const pre = element("pre", json);
    const copy = element("button", "", "icon-button ghost");
    copy.title = "Copy payload";
    copy.setAttribute("aria-label", copy.title);
    copy.append(icon("copy"));
    copy.onclick = async () => {
      try {
        await navigator.clipboard.writeText(json);
        copy.title = "Payload copied";
      } catch {
        const range = document.createRange();
        range.selectNodeContents(pre);
        window.getSelection().removeAllRanges();
        window.getSelection().addRange(range);
        copy.title = "Payload selected";
      }
      copy.setAttribute("aria-label", copy.title);
    };
    payloadHeader.append(copy);
    body.append(payloadHeader, pre);
  }

  const related = (step.related ?? []).map(id => recordings.find(recording => recording.id === id)).filter(Boolean);
  if (related.length) {
    body.append(element("h3", "Matching Pod recordings"));
    for (const trace of related) {
      const button = element("button", trace.title, "related-button");
      button.onclick = () => onSelectTrace(trace);
      body.append(button);
    }
  }
}

function table(body, title, headers, rows, empty = "No entries") {
  body.append(element("h3", title));
  if (!rows.length) {
    body.append(element("p", empty, "muted"));
    return;
  }
  const table = element("table", "");
  const head = table.createTHead().insertRow();
  headers.forEach(header => head.append(element("th", header)));
  const entries = table.createTBody();
  for (const row of rows) {
    const item = entries.insertRow();
    row.forEach(value => item.append(element("td", value ?? "—")));
  }
  const container = element("div", "", "table-wrap");
  container.append(table);
  body.append(container);
}

function renderKV(body) {
  if (snapshotError) body.append(element("p", "Could not refresh KV state.", "muted"));
  if (snapshot?.kv) {
    body.append(element("h3", "Versioned registry", "inspect-title"),
      element("p", `Store revision ${snapshot.kv.revision} · ${snapshot.kv.keys.length} live keys`, "state-summary"));
    table(body, "Registry keys", ["Key", "Created rev", "Modified rev", "Version"],
      snapshot.kv.keys.map(key => [key.key, key.created, key.modified, key.version]));
  } else if (!snapshotError) {
    body.append(element("p", "Loading KV state…", "muted"));
  }
}

function renderSnapshot(body) {
  if (snapshotError) body.append(element("p", "Could not refresh cluster state.", "muted"));
  if (!snapshot) {
    if (!snapshotError) body.append(element("p", "Loading cluster state…", "muted"));
    return;
  }
  const items = key => snapshot[key]?.items ?? [];
  const name = item => [item.metadata.namespace, item.metadata.name].filter(Boolean).join("/");
  table(body, "Nodes", ["Node", "Address"], items("nodes").map(node => [name(node), node.spec.address]));
  table(body, "Pods", ["Pod", "Phase", "IP"], items("pods").map(pod => [name(pod), pod.status.phase, pod.status.podIP]));
  table(body, "Services", ["Service", "ClusterIP", "Port"], items("services").map(service => [name(service), service.spec.clusterIP, service.spec.port]));
  table(body, "Endpoints", ["Service", "Targets"], items("endpoints").map(ep => [name(ep), ep.subsets?.join(", ") || "No running targets"]));
  table(body, "DNS records", ["Domain", "ClusterIP"], Object.entries(snapshot.dns ?? {}).sort(), snapshot.dns ? "No records" : "DNS state unavailable");
  body.append(element("h3", "iptables rules"));
  const rules = Object.entries(snapshot.iptables ?? {}).sort();
  if (!rules.length) body.append(element("p", snapshot.iptables ? "No rules installed" : "Local proxy state unavailable", "muted"));
  for (const [service, rule] of rules) {
    body.append(element("div", service, "rule-label"), element("pre", rule.commands.map(command => command.join(" ")).join("\n")));
  }
}

export async function refreshSnapshot(onRefresh) {
  if (snapshotLoading) return;
  snapshotLoading = true;
  $("btn-refresh").setAttribute("aria-busy", "true");
  try {
    const response = await fetch("/viz/snapshot");
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    snapshot = await response.json();
    snapshotError = false;
  } catch {
    snapshotError = true;
  } finally {
    snapshotLoading = false;
    $("btn-refresh").setAttribute("aria-busy", "false");
    onRefresh();
  }
}
