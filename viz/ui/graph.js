import { $, icon, svgElement } from "./dom.js";
import { routeTopology } from "./topology.js";

export const components = {
  client: { x: 100, y: 240, label: "API Client", sub: "Browser or CLI", icon: "terminal", color: "#a8c1ff",
    detail: "Sends commands to Bottle and receives the API response. Browser commands and bottlectl use the same API." },
  apiserver: { x: 330, y: 240, label: "API Server", sub: "Request validation", icon: "server", color: "#93bafd",
    detail: "Validates HTTP and RPC requests, applies resource defaults, and reads or writes data in the KV Store." },
  kv: { x: 560, y: 240, label: "KV Store", sub: "Versioned resources", icon: "database", color: "#72e0ee",
    detail: "Stores the current and previous versions of cluster resources. A committed write becomes a WatchHub event." },
  watchhub: { x: 790, y: 240, label: "WatchHub", sub: "Change fan-out", icon: "watch", color: "#b4b9ff",
    detail: "Publishes committed resource changes to components watching the relevant registry prefix." },
  "vip-allocator": { x: 100, y: 146, label: "VIP Allocator", sub: "Service ClusterIP", icon: "vip", color: "#96e7b7",
    detail: "Reserves a virtual IP for each new Service so clients have a stable destination while Pods change." },
  scheduler: { x: 560, y: 146, label: "Scheduler", sub: "Pod placement", icon: "scheduler", color: "#f5c787",
    detail: "Filters and scores available nodes, then requests a bind between the Pod and the selected worker." },
  worker: { x: 560, y: 52, label: "Worker", sub: "Pod processes", icon: "worker", color: "#f4bcdd",
    detail: "Launches a Pod's configured process and reports its execution phase and Pod IP back to the API Server." },
  "endpoints-ctrl": { x: 560, y: 344, label: "Endpoints Controller", sub: "Selector reconciliation", icon: "endpoints", color: "#8ddfdc",
    detail: "Selects running Pods whose labels match the Service selector and writes the resulting backend addresses." },
  dns: { x: 560, y: 450, label: "DNS Server", sub: "Service discovery", icon: "dns", color: "#81dfbc",
    detail: "Maps Service names, such as backend.default.svc.bottle, to their ClusterIP and answers DNS queries." },
  proxy: { x: 1020, y: 240, label: "Service Proxy", sub: "Route configuration", icon: "proxy", color: "#91bfff",
    detail: "Watches Services and Endpoints, then configures rules to send traffic from a ClusterIP to a matching Pod." },
  iptables: { x: 1020, y: 344, label: "iptables", sub: "Traffic forwarding", icon: "firewall", color: "#9ed4a2",
    detail: "Applies the NAT rules from the Service Proxy. The proxy must be enabled to record live rule programming." },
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
  ["proxy", "bottom", 0, "iptables", "top", 0],
];

const NODE_WIDTH = 174;
const NODE_HEIGHT = 60;

export function nodeName(id) {
  return components[id]?.label ?? id;
}

let highlightedStep = null;
let animation = 0;
const view = { x: 0, y: 0, scale: 1 };
let drag = null;

function fitNodeText(text, value, lines, y) {
  text.replaceChildren();
  const width = NODE_WIDTH - 62;
  const lineHeight = 14;
  const line = () => {
    const span = svgElement("tspan", { x: -36, y: y + lineHeight * text.childElementCount });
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

export function mountTopology(onInspect) {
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
    const background = svgElement("rect", { class: "node-glyph-bg", x: -75, y: -14, width: 28, height: 28, rx: 6 });
    const glyph = icon(node.icon, "node-glyph");
    glyph.setAttribute("x", -70);
    glyph.setAttribute("y", -9);
    glyph.setAttribute("width", 18);
    glyph.setAttribute("height", 18);
    const label = svgElement("text", { class: "node-label" });
    const sub = svgElement("text", { class: "node-sub" });
    group.append(title, box, background, glyph, label, sub);
    group.onclick = () => onInspect(id);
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
