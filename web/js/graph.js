import { $, icon, svgElement } from "./dom.js";
import { routeTopology } from "./topology.js";

export const components = {
  client: { x: 100, y: 240, label: "API Client", sub: "Browser or CLI", icon: "terminal", color: "#a8c1ff",
    layer: "Entry",
    input: "User CLI command (bottlectl) or browser action",
    output: "HTTP/RPC request to API Server or DNS lookup",
    detail: "Sends commands to Bottle and receives the API response. Browser commands and bottlectl use the same API.",
    responsibilities: [
      "Submits create, get, and delete requests for Pods, Services, Endpoints, and Nodes.",
      "Resolves Service DNS names via the DNS Server when replaying or reaching a Service.",
    ] },
  apiserver: { x: 330, y: 240, label: "API Server", sub: "Request validation", icon: "server", color: "#93bafd",
    layer: "Control Plane",
    input: "HTTP/RPC requests from Client, Scheduler, Worker, or Controllers",
    output: "Validated resource writes to KV Store & API responses",
    detail: "Validates HTTP and RPC requests, applies resource defaults, and reads or writes data in the KV Store.",
    responsibilities: [
      "Acts as the single front door for clients, controllers, scheduler, and workers.",
      "Validates manifests, assigns defaults, and persists state changes to the KV Store.",
    ] },
  kv: { x: 560, y: 240, label: "KV Store", sub: "Versioned resources", icon: "database", color: "#72e0ee",
    layer: "Storage & Events",
    input: "Resource reads & writes from API Server",
    output: "Committed MVCC revisions emitted to WatchHub",
    detail: "Stores the current and previous versions of cluster resources. A committed write becomes a WatchHub event.",
    responsibilities: [
      "Maintains an MVCC-versioned key/value registry under /registry/ with monotonic revisions.",
      "Emits committed write events to WatchHub so downstream components react in order.",
    ] },
  watchhub: { x: 790, y: 240, label: "WatchHub", sub: "Change fan-out", icon: "watch", color: "#b4b9ff",
    layer: "Storage & Events",
    input: "Committed write events from KV Store",
    output: "Prefix-filtered change events to subscribed watchers",
    detail: "Publishes committed resource changes to components watching the relevant registry prefix.",
    responsibilities: [
      "Fans out KV Store create, update, and delete events to subscribed watchers.",
      "Decouples storage writes from the scheduler, workers, controllers, DNS, and proxy.",
    ] },
  "vip-allocator": { x: 100, y: 146, label: "VIP Allocator", sub: "Service ClusterIP", icon: "vip", color: "#96e7b7",
    layer: "Networking",
    input: "New Service manifest from API Server",
    output: "Unique ClusterIP assigned from the service CIDR",
    detail: "Reserves a virtual IP for each new Service so clients have a stable destination while Pods change.",
    responsibilities: [
      "Allocates a unique ClusterIP from the service CIDR when a Service is created.",
      "Gives clients and DNS a stable virtual address independent of Pod restarts.",
    ] },
  scheduler: { x: 560, y: 146, label: "Scheduler", sub: "Pod placement", icon: "scheduler", color: "#f5c787",
    layer: "Control Plane",
    input: "Unscheduled Pod watch event from WatchHub",
    output: "Pod-to-Node bind request to API Server",
    detail: "Filters and scores available nodes, then requests a bind between the Pod and the selected worker.",
    responsibilities: [
      "Watches for unscheduled Pods that do not yet have a node assignment.",
      "Filters eligible nodes, scores candidates, and binds the Pod via the API Server.",
    ] },
  worker: { x: 560, y: 52, label: "Worker", sub: "Pod processes", icon: "worker", color: "#f4bcdd",
    layer: "Node Agent",
    input: "Bound Pod watch event from WatchHub",
    output: "Running Pod process & phase/IP status update to API Server",
    detail: "Launches a Pod's configured process and reports its execution phase and Pod IP back to the API Server.",
    responsibilities: [
      "Watches for Pods bound to its node and starts their configured runtime process.",
      "Updates Pod status (phase and Pod IP) in the API Server as lifecycle state changes.",
    ] },
  "endpoints-ctrl": { x: 560, y: 344, label: "Endpoints Controller", sub: "Selector reconciliation", icon: "endpoints", color: "#8ddfdc",
    layer: "Control Plane",
    input: "Pod & Service watch events from WatchHub",
    output: "Reconciled Endpoint Pod IP subsets to API Server",
    detail: "Selects running Pods whose labels match the Service selector and writes the resulting backend addresses.",
    responsibilities: [
      "Watches Pod and Service changes to keep Service Endpoints in sync.",
      "Publishes ready Pod IPs as Endpoint subsets so the Service Proxy can route traffic.",
    ] },
  dns: { x: 560, y: 450, label: "DNS Server", sub: "Service discovery", icon: "dns", color: "#81dfbc",
    layer: "Networking",
    input: "Service watch updates & *.svc.bottle DNS queries",
    output: "Resolved Service ClusterIP answer",
    detail: "Maps Service names, such as backend.default.svc.bottle, to their ClusterIP and answers DNS queries.",
    responsibilities: [
      "Maintains in-cluster DNS records synced from Services via the API Server and WatchHub.",
      "Resolves <service>.<namespace>.svc.bottle queries to the Service's ClusterIP.",
    ] },
  proxy: { x: 1020, y: 240, label: "Service Proxy", sub: "Route configuration", icon: "proxy", color: "#91bfff",
    layer: "Networking",
    input: "Service & Endpoint watch events from WatchHub",
    output: "Computed NAT forwarding rules applied via iptables",
    detail: "Watches Services and Endpoints, then configures iptables NAT rules to send traffic from a ClusterIP to a matching Pod.",
    responsibilities: [
      "Watches Service ClusterIPs and Endpoint target lists from WatchHub.",
      "Computes DNAT forwarding rules and installs them via iptables on the worker node (requires --enable-proxy).",
    ] },
};

// Port offsets keep independent directions and adjacent links in separate lanes.
const EDGES = [
  ["client", "right", -9, "apiserver", "left", -9],
  ["apiserver", "left", 9, "client", "right", 9, true],
  ["apiserver", "right", 0, "kv", "left", 0],
  ["kv", "right", 0, "watchhub", "left", 0],
  ["apiserver", "left", -21, "vip-allocator", "right", 0],
  ["watchhub", "top", -22, "scheduler", "right", 0],
  ["scheduler", "left", 0, "apiserver", "top", 22],
  ["watchhub", "top", 22, "worker", "right", 0],
  ["worker", "left", 0, "apiserver", "top", -22],
  ["watchhub", "bottom", -22, "endpoints-ctrl", "right", 0],
  ["endpoints-ctrl", "left", 0, "apiserver", "bottom", 22],
  ["watchhub", "bottom", 22, "dns", "right", 0],
  // Startup service sync and incoming client lookups are separate from the DNS watch.
  ["apiserver", "bottom", -22, "dns", "left", -12, true],
  ["client", "bottom", 0, "dns", "left", 12, true],
  ["watchhub", "right", 0, "proxy", "left", 0],
];

const NODE_WIDTH = 196;
const NODE_HEIGHT = 66;

export function nodeName(id) {
  return components[id]?.label ?? id;
}

let highlightedStep = null;
let animation = 0;
const view = { x: 0, y: 0, scale: 1 };
let drag = null;

function fitNodeText(text, value, lines, y) {
  text.replaceChildren();
    const width = NODE_WIDTH - 68;
    const lineHeight = 14;
    const line = () => {
      const span = svgElement("tspan", { x: -42, y: y + lineHeight * text.childElementCount });
    text.append(span);
    return span;
  };
  let span = line();
  let currentLine = "";
  for (const word of value.split(/\s+/u)) {
    span.textContent = currentLine ? currentLine + " " + word : word;
    if (span.getComputedTextLength() <= width) {
      currentLine = span.textContent;
      continue;
    }
    if (currentLine && text.childElementCount < lines) {
      span.textContent = currentLine;
      span = line();
      span.textContent = word;
      if (span.getComputedTextLength() <= width) {
        currentLine = word;
        continue;
      }
    }
    const characters = [...span.textContent];
    const preview = length => characters.slice(0, length).join("").trimEnd() + "…";
    let min = 0;
    let max = characters.length;
    while (min < max) {
      const middle = Math.ceil((min + max) / 2);
      span.textContent = preview(middle);
      if (span.getComputedTextLength() <= width) min = middle;
      else max = middle - 1;
    }
    span.textContent = preview(min);
    break;
  }
  return text.childElementCount;
}

function layoutTopology() {
  const boxes = Object.fromEntries(Object.entries(components).map(([id, { x, y }]) => {
    $("nodes").querySelector(`[data-component="${id}"]`).setAttribute("transform", `translate(${x} ${y})`);
    return [id, { left: x - NODE_WIDTH / 2, right: x + NODE_WIDTH / 2,
      top: y - NODE_HEIGHT / 2, bottom: y + NODE_HEIGHT / 2 }];
  }));

  const paths = routeTopology(boxes, EDGES);
  const points = paths.flatMap(({ points }) => points);
  const bounds = Object.values(boxes);
  const left = Math.min(...bounds.map(box => box.left), ...points.map(point => point.x)) - 16;
  const top = Math.min(...bounds.map(box => box.top), ...points.map(point => point.y)) - 16;
  const right = Math.max(...bounds.map(box => box.right), ...points.map(point => point.x)) + 16;
  const bottom = Math.max(...bounds.map(box => box.bottom), ...points.map(point => point.y)) + 16;
  $("topo").setAttribute("viewBox", `${left} ${top} ${right - left} ${bottom - top}`);
  $("edges").replaceChildren(...paths.map(({ from, to, points, secondary }) => {
    const d = points.map(({ x, y }, i) => `${i ? "L" : "M"}${x} ${y}`).join(" ");
    return svgElement("path", { id: `edge-${from}-${to}`, class: secondary ? "edge secondary" : "edge", d,
      "data-from": from, "data-to": to });
  }));
  if (highlightedStep) highlightStep(highlightedStep);
}

export function mountTopology(onInspect, onOpenModal) {
  for (const [id, node] of Object.entries(components)) {
    const group = svgElement("g", {
      class: "graph-node",
      role: "button", tabindex: "0", "aria-label": `Inspect ${node.label}`, "aria-pressed": "false",
      "data-component": id, style: `--node-color: ${node.color}`,
    });
    const title = svgElement("title");
    title.textContent = `${node.label} — ${node.sub}. ${node.detail}`;
    const box = svgElement("rect", { id: `node-${id}`, class: "node-box",
      x: -NODE_WIDTH / 2, y: -NODE_HEIGHT / 2, width: NODE_WIDTH, height: NODE_HEIGHT });
    const background = svgElement("rect", { class: "node-glyph-bg", x: -84, y: -15, width: 30, height: 30, rx: 6 });
    const glyph = icon(node.icon, "node-glyph");
    glyph.setAttribute("x", -78);
    glyph.setAttribute("y", -9);
    glyph.setAttribute("width", 18);
    glyph.setAttribute("height", 18);
    const label = svgElement("text", { class: "node-label" });
    const sub = svgElement("text", { class: "node-sub" });
    const eyeButton = svgElement("g", {
      class: "node-eye-btn", role: "button", tabindex: "0",
      "aria-label": `Animate ${node.label} data flow`,
    });
    const eyeTitle = svgElement("title");
    eyeTitle.textContent = `Animate ${node.label} data flow`;
    const eyeHit = svgElement("rect", {
      class: "node-eye-hit", x: NODE_WIDTH / 2 - 26, y: -NODE_HEIGHT / 2 + 2, width: 24, height: 24, rx: 6,
    });
    const badge = icon("watch", "node-info-badge");
    badge.setAttribute("x", NODE_WIDTH / 2 - 20);
    badge.setAttribute("y", -NODE_HEIGHT / 2 + 7);
    badge.setAttribute("width", 13);
    badge.setAttribute("height", 13);
    badge.setAttribute("aria-hidden", "true");
    eyeButton.append(eyeTitle, eyeHit, badge);
    eyeButton.onclick = event => {
      event.stopPropagation();
      onOpenModal?.(id);
    };
    eyeButton.onkeydown = event => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        event.stopPropagation();
        onOpenModal?.(id);
      }
    };
    group.append(title, box, background, glyph, label, sub, eyeButton);
    group.onclick = () => onInspect(id);
    group.onpointerenter = () => previewComponent(id);
    group.onpointerleave = () => previewComponent(null);
    group.onfocus = () => previewComponent(id);
    group.onblur = () => previewComponent(null);
    group.onkeydown = event => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        event.stopPropagation();
        onInspect(id);
      }
    };
    $("nodes").append(group);
    const fit = () => {
      const labelLines = fitNodeText(label, node.label, 2, -8);
      fitNodeText(sub, node.sub, 3 - labelLines, labelLines === 2 ? 20 : 9);
    };
    fit();
    document.fonts.ready.then(fit);
  }
  layoutTopology();

  const topo = $("topo");
  topo.addEventListener("wheel", event => {
    event.preventDefault();
    zoomBy(Math.exp(-event.deltaY * .0016), graphPoint(event));
  }, { passive: false });
  topo.addEventListener("pointerdown", event => {
    if (!event.isPrimary || event.button !== 0 || event.target.closest(".graph-node")) return;
    const point = graphPoint(event);
    event.preventDefault();
    drag = { id: event.pointerId, x: point.x - view.x, y: point.y - view.y };
    topo.setPointerCapture(event.pointerId);
    $("graph-canvas").classList.add("is-panning");
  });
  topo.addEventListener("pointermove", event => {
    if (drag?.id !== event.pointerId) return;
    const point = graphPoint(event);
    view.x = point.x - drag.x;
    view.y = point.y - drag.y;
    applyViewport();
  });
  function finishPan(event) {
    if (drag?.id !== event.pointerId) return;
    drag = null;
    $("graph-canvas").classList.remove("is-panning");
  }
  topo.addEventListener("pointerup", finishPan);
  topo.addEventListener("pointercancel", finishPan);
  topo.addEventListener("lostpointercapture", finishPan);
  $("zoom-in").onclick = () => zoomBy(1.25);
  $("zoom-out").onclick = () => zoomBy(0.8);
  $("zoom-fit").onclick = () => {
    Object.assign(view, { x: 0, y: 0, scale: 1 });
    applyViewport();
  };
  applyViewport();
}

function graphPoint(event) {
  return new DOMPoint(event.clientX, event.clientY).matrixTransform($("topo").getScreenCTM().inverse());
}

function applyViewport() {
  const bounds = $("topo").viewBox.baseVal;
  const constrain = (offset, start, size) => {
    const visible = size * .15;
    return Math.max(start + visible - (start + size) * view.scale,
      Math.min(start + size - visible - start * view.scale, offset));
  };
  view.x = constrain(view.x, bounds.x, bounds.width);
  view.y = constrain(view.y, bounds.y, bounds.height);
  $("graph-world").setAttribute("transform", `translate(${view.x} ${view.y}) scale(${view.scale})`);
  $("zoom-value").textContent = `${Math.round(view.scale * 100)}%`;
  $("zoom-in").disabled = view.scale >= 4;
  $("zoom-out").disabled = view.scale <= .65;
}

function zoomBy(factor, point) {
  const bounds = $("topo").viewBox.baseVal;
  point ??= { x: bounds.x + bounds.width / 2, y: bounds.y + bounds.height / 2 };
  const scale = Math.max(.65, Math.min(4, view.scale * factor));
  const ratio = scale / view.scale;
  view.x = point.x - (point.x - view.x) * ratio;
  view.y = point.y - (point.y - view.y) * ratio;
  view.scale = scale;
  applyViewport();
}

export function selectComponent(selectedID) {
  $("nodes").querySelectorAll(".graph-node").forEach(node => {
    const selected = node.dataset.component === selectedID;
    node.classList.toggle("selected", selected);
    node.setAttribute("aria-pressed", selected);
  });
}

function previewComponent(id) {
  const topo = $("topo");
  const hud = $("io-preview");
  topo.classList.toggle("is-previewing", Boolean(id));
  $("nodes").querySelectorAll(".is-preview-target, .is-preview-neighbor").forEach(node => {
    node.classList.remove("is-preview-target", "is-preview-neighbor");
  });
  $("edges").querySelectorAll(".preview-in, .preview-out").forEach(edge => {
    edge.classList.remove("preview-in", "preview-out");
  });
  if (!id || !components[id]) {
    if (hud) hud.hidden = true;
    return;
  }

  const neighbors = new Set([id]);
  $("nodes").querySelector(`[data-component="${id}"]`)?.classList.add("is-preview-target");
  $("edges").querySelectorAll(`[data-to="${id}"]`).forEach(edge => {
    edge.classList.add("preview-in");
    if (edge.dataset.from) neighbors.add(edge.dataset.from);
  });
  $("edges").querySelectorAll(`[data-from="${id}"]`).forEach(edge => {
    edge.classList.add("preview-out");
    if (edge.dataset.to) neighbors.add(edge.dataset.to);
  });
  for (const neighborID of neighbors) {
    if (neighborID !== id) {
      $("nodes").querySelector(`[data-component="${neighborID}"]`)?.classList.add("is-preview-neighbor");
    }
  }
  if (hud) {
    const comp = components[id];
    $("io-preview-in").textContent = comp.input;
    $("io-preview-name").textContent = comp.label;
    $("io-preview-out").textContent = comp.output;
    hud.hidden = false;
  }
}

export function highlightStep(step) {
  highlightedStep = step;
  cancelAnimationFrame(animation);
  $("nodes").querySelectorAll(".active-component, .active-from, .active-to").forEach(node => {
    node.classList.remove("active-component", "active-from", "active-to");
  });
  $("edges").querySelector(".active")?.classList.remove("active");
  const pulse = $("pulse");
  pulse.style.display = "none";
  if (!step) return;

  for (const [id, state] of [[step.from, "active-from"], [step.to, "active-to"]]) {
    const node = $(`node-${id}`);
    node?.classList.add(state);
    node?.parentNode.classList.add("active-component");
  }
  const edge = $(`edge-${step.from}-${step.to}`);
  if (!edge) return;
  edge.classList.add("active");
  if (matchMedia("(prefers-reduced-motion: reduce)").matches) return;

  const start = performance.now();
  const length = edge.getTotalLength();
  function frame(now) {
    const progress = Math.min(1, (now - start) / 355);
    const point = edge.getPointAtLength(length * progress);
    pulse.setAttribute("cx", point.x);
    pulse.setAttribute("cy", point.y);
    pulse.style.display = progress < 1 ? "block" : "none";
    if (progress < 1) animation = requestAnimationFrame(frame);
  }
  animation = requestAnimationFrame(frame);
}
