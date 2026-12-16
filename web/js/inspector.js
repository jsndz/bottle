import { $, element, icon } from "./dom.js";
import { components, nodeName } from "./graph.js";
import { eventCategory } from "./recordings.js";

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
  body.append(meta, element("h3", component.label, "inspect-title"), element("p", component.detail, "muted"));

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
    const kvButton = element("button", "Browse KV Store snapshot", "kv-jump-btn");
    kvButton.onclick = onOpenKV;
    body.append(kvButton);
  }

  const matching = (trace?.steps ?? []).map((step, index) => ({ step, index }))
    .filter(({ step }) => step.from === id || step.to === id);
  body.append(element("h3", `Events in this flow · ${matching.length}`));
  if (!matching.length) body.append(element("p", "Select a recording containing activity from this component.", "muted"));
  for (const { step, index } of matching) {
    const button = element("button", `${String(index + 1).padStart(2, "0")} · ${step.action}`, "component-event");
    button.onclick = () => onSelectStep(index);
    body.append(button);
  }
}

function table(body, title, headers, rows, empty = "No entries") {
  body.append(element("h3", title));
  if (!rows.length) {
    body.append(element("p", empty, "muted"));
    return;
  }
  const tbl = element("table", "");
  const head = tbl.createTHead().insertRow();
  headers.forEach(header => head.append(element("th", header)));
  const entries = tbl.createTBody();
  for (const row of rows) {
    const item = entries.insertRow();
    row.forEach(value => item.append(element("td", value ?? "—")));
  }
  const container = element("div", "", "table-wrap");
  container.append(tbl);
  body.append(container);
}

function renderKV(body, snapshot) {
  if (!snapshot?.kv) {
    body.append(element("p", "KV snapshot unavailable.", "muted"));
    return;
  }
  body.append(
    element("h3", "Versioned registry", "inspect-title"),
    element("p", `Store revision ${snapshot.kv.revision} · ${snapshot.kv.keys.length} live keys`, "muted"),
  );
  table(body, "Registry keys", ["Key", "Created", "Modified", "Version"],
    snapshot.kv.keys.map(key => [key.key, key.created, key.modified, key.version]));
}

function renderSnapshot(body, snapshot) {
  if (!snapshot) {
    body.append(element("p", "Cluster snapshot unavailable.", "muted"));
    return;
  }
  const items = key => snapshot[key]?.items ?? [];
  const name = item => [item.metadata.namespace, item.metadata.name].filter(Boolean).join("/");
  table(body, "Nodes", ["Node", "Address"], items("nodes").map(node => [name(node), node.spec.address]));
  table(body, "Pods", ["Pod", "Phase", "IP"], items("pods").map(pod => [name(pod), pod.status.phase, pod.status.podIP]));
  table(body, "Services", ["Service", "ClusterIP", "Port"], items("services").map(svc => [name(svc), svc.spec.clusterIP, svc.spec.port]));
  table(body, "Endpoints", ["Service", "Targets"], items("endpoints").map(ep => [name(ep), ep.subsets?.join(", ") || "No targets"]));
  table(body, "DNS records", ["Domain", "ClusterIP"], Object.entries(snapshot.dns ?? {}).sort());
  body.append(element("h3", "iptables rules"));
  const rules = Object.entries(snapshot.iptables ?? {}).sort();
  if (!rules.length) body.append(element("p", "No rules installed", "muted"));
  for (const [service, rule] of rules) {
    body.append(element("div", service, "trace-kind"), element("pre", rule.commands.map(cmd => cmd.join(" ")).join("\n")));
  }
}

export function renderInspector({ tab, selectedNode, step, trace, snapshot, onSelectStep, onOpenKV, onOpenModal }) {
  const body = $("inspector-body");
  body.replaceChildren();
  if (tab === "kv") return renderKV(body, snapshot);
  if (tab === "state") return renderSnapshot(body, snapshot);
  if (selectedNode) return renderComponent(body, selectedNode, trace, onSelectStep, onOpenKV, onOpenModal);
  if (!step) {
    body.append(element("h3", "No event selected", "inspect-title"),
      element("p", "Select an event from the timeline or click any topology node to inspect it.", "muted"));
    return;
  }

  const [category, categoryLabel] = eventCategory(step);
  body.append(
    element("span", categoryLabel, `event-tag event-${category}`),
    element("h3", step.action.replaceAll("_", " "), "inspect-title"),
    element("p", step.summary, "muted"),
  );
  const details = element("dl", "", "details");
  for (const [key, value] of [
    ["Action", step.action],
    ["Source", nodeName(step.from)],
    ["Destination", nodeName(step.to)],
    ["Resource", step.resource],
  ]) {
    const row = element("div");
    row.append(element("dt", key), element("dd", value));
    details.append(row);
  }
  body.append(details);

  if (step.payload !== undefined) {
    const payloadHeader = element("div", "", "payload-header");
    payloadHeader.append(element("h3", "Payload"));
    const json = JSON.stringify(step.payload, null, 2);
    const copy = element("button", "", "icon-button ghost");
    copy.title = "Copy payload";
    copy.setAttribute("aria-label", copy.title);
    copy.append(icon("copy"));
    copy.onclick = async () => {
      try {
        await navigator.clipboard.writeText(json);
        copy.title = "Copied";
      } catch {
        copy.title = "Copy failed";
      }
    };
    payloadHeader.append(copy);
    body.append(payloadHeader, element("pre", json));
  }
}
