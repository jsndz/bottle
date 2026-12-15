import { $, element, icon, svgElement } from "./dom.js";
import { components } from "./graph.js";

const COMPONENT_FLOWS = {
  client: {
    inputs: [{ id: "client", label: "CLI / Browser", tag: "Command" }],
    outputs: [
      { id: "apiserver", label: "API Server", tag: "HTTP / RPC" },
      { id: "dns", label: "DNS Server", tag: "DNS query" },
    ],
  },
  apiserver: {
    inputs: [
      { id: "client", label: "API Client", tag: "Manifest / Query" },
      { id: "scheduler", label: "Controllers / Workers", tag: "Bind / Status" },
    ],
    outputs: [
      { id: "kv", label: "KV Store", tag: "Validated write" },
      { id: "vip-allocator", label: "VIP Allocator", tag: "Allocate IP" },
      { id: "client", label: "API Client", tag: "JSON response" },
    ],
  },
  kv: {
    inputs: [{ id: "apiserver", label: "API Server", tag: "Put / Get / Delete" }],
    outputs: [
      { id: "watchhub", label: "WatchHub", tag: "Committed revision" },
      { id: "apiserver", label: "API Server", tag: "Stored object" },
    ],
  },
  watchhub: {
    inputs: [{ id: "kv", label: "KV Store", tag: "Committed MVCC event" }],
    outputs: [
      { id: "scheduler", label: "Scheduler", tag: "Pod event" },
      { id: "worker", label: "Worker", tag: "Bound Pod" },
      { id: "endpoints-ctrl", label: "Endpoints Ctrl", tag: "Pod / Service" },
      { id: "dns", label: "DNS Server", tag: "Service event" },
      { id: "proxy", label: "Service Proxy", tag: "Svc / Endpoints" },
    ],
  },
  "vip-allocator": {
    inputs: [{ id: "apiserver", label: "API Server", tag: "New Service" }],
    outputs: [{ id: "apiserver", label: "API Server", tag: "ClusterIP" }],
  },
  scheduler: {
    inputs: [{ id: "watchhub", label: "WatchHub", tag: "Unscheduled Pod" }],
    outputs: [{ id: "apiserver", label: "API Server", tag: "Bind Pod → Node" }],
  },
  worker: {
    inputs: [{ id: "watchhub", label: "WatchHub", tag: "Bound Pod" }],
    outputs: [{ id: "apiserver", label: "API Server", tag: "Pod IP & Running" }],
  },
  "endpoints-ctrl": {
    inputs: [{ id: "watchhub", label: "WatchHub", tag: "Pod & Service" }],
    outputs: [{ id: "apiserver", label: "API Server", tag: "Endpoint IPs" }],
  },
  dns: {
    inputs: [
      { id: "watchhub", label: "WatchHub", tag: "Service sync" },
      { id: "client", label: "API Client", tag: "Lookup query" },
    ],
    outputs: [{ id: "client", label: "API Client", tag: "ClusterIP answer" }],
  },
  proxy: {
    inputs: [{ id: "watchhub", label: "WatchHub", tag: "Service & Endpoints" }],
    outputs: [{ id: "iptables", label: "iptables", tag: "NAT rules", icon: "firewall", color: "#9ed4a2" }],
    note: "Service Proxy is disabled by default. Start Bottle as root with --enable-proxy (e.g. sudo ./bottle --enable-proxy) to program live iptables NAT rules.",
  },
};

let animFrame = 0;
let loopTimer = 0;

function stopAnimation() {
  cancelAnimationFrame(animFrame);
  clearTimeout(loopTimer);
  animFrame = 0;
  loopTimer = 0;
}

function rowPositions(count, y, width, boxWidth) {
  const gap = Math.min(24, Math.max(10, (width - count * boxWidth) / Math.max(1, count + 1)));
  const total = count * boxWidth + (count - 1) * gap;
  const startX = (width - total) / 2 + boxWidth / 2;
  return Array.from({ length: count }, (_, i) => ({ x: startX + i * (boxWidth + gap), y }));
}

function drawMiniNode(svg, { x, y, w, h, label, sub, iconName, color, kind }) {
  const g = svgElement("g", { class: `modal-node modal-node-${kind}`, transform: `translate(${x} ${y})`, style: `--node-color: ${color}` });
  g.append(
    svgElement("rect", { class: "modal-node-box", x: -w / 2, y: -h / 2, width: w, height: h, rx: 8 }),
  );
  const glyph = icon(iconName, "modal-node-glyph");
  glyph.setAttribute("x", -w / 2 + 10);
  glyph.setAttribute("y", -9);
  glyph.setAttribute("width", 18);
  glyph.setAttribute("height", 18);
  const title = svgElement("text", { class: "modal-node-label", x: -w / 2 + 34, y: sub ? -2 : 4 });
  title.textContent = label;
  g.append(glyph, title);
  if (sub) {
    const subText = svgElement("text", { class: "modal-node-sub", x: -w / 2 + 34, y: 13 });
    subText.textContent = sub;
    g.append(subText);
  }
  svg.append(g);
  return g;
}

function curvedPath(from, to) {
  const midY = (from.y + to.y) / 2;
  return `M ${from.x} ${from.y} C ${from.x} ${midY}, ${to.x} ${midY}, ${to.x} ${to.y}`;
}

function buildDiagram(id) {
  const comp = components[id];
  const flow = COMPONENT_FLOWS[id] ?? { inputs: [], outputs: [] };
  const svg = $("component-anim-svg");
  svg.replaceChildren();

  const maxCount = Math.max(flow.inputs.length, flow.outputs.length, 1);
  const width = Math.max(620, maxCount * 136 + 40);
  const height = 310;
  svg.setAttribute("viewBox", `0 0 ${width} ${height}`);

  const inBoxW = Math.min(180, Math.floor((width - 48) / Math.max(1, flow.inputs.length)) - 12);
  const outBoxW = Math.min(164, Math.floor((width - 36) / Math.max(1, flow.outputs.length)) - 10);
  const inH = 44;
  const centerW = 220;
  const centerH = 56;
  const outH = 46;

  const inPos = rowPositions(flow.inputs.length, 40, width, inBoxW);
  const centerPos = { x: width / 2, y: 155 };
  const outPos = rowPositions(flow.outputs.length, 268, width, outBoxW);

  const edgeLayer = svgElement("g", { class: "modal-edges" });
  const pulseLayer = svgElement("g", { class: "modal-pulses" });
  const nodeLayer = svgElement("g", { class: "modal-nodes" });
  svg.append(edgeLayer, pulseLayer, nodeLayer);

  const inEdges = flow.inputs.map((item, i) => {
    const from = { x: inPos[i].x, y: inPos[i].y + inH / 2 };
    const to = { x: centerPos.x, y: centerPos.y - centerH / 2 };
    const path = svgElement("path", { class: "modal-edge modal-edge-in", d: curvedPath(from, to) });
    const dot = svgElement("circle", { class: "modal-pulse modal-pulse-in", r: 5, style: "display:none" });
    edgeLayer.append(path);
    pulseLayer.append(dot);
    return { path, dot };
  });

  const outEdges = flow.outputs.map((item, i) => {
    const from = { x: centerPos.x, y: centerPos.y + centerH / 2 };
    const to = { x: outPos[i].x, y: outPos[i].y - outH / 2 };
    const path = svgElement("path", { class: "modal-edge modal-edge-out", d: curvedPath(from, to) });
    const dot = svgElement("circle", { class: "modal-pulse modal-pulse-out", r: 5, style: "display:none" });
    edgeLayer.append(path);
    pulseLayer.append(dot);
    return { path, dot };
  });

  flow.inputs.forEach((item, i) => {
    const ref = components[item.id] ?? comp;
    drawMiniNode(nodeLayer, {
      x: inPos[i].x, y: inPos[i].y, w: inBoxW, h: inH,
      label: item.label, sub: item.tag, iconName: item.icon ?? ref.icon, color: item.color ?? ref.color, kind: "in",
    });
  });

  const centerNode = drawMiniNode(nodeLayer, {
    x: centerPos.x, y: centerPos.y, w: centerW, h: centerH,
    label: comp.label, sub: comp.sub, iconName: comp.icon, color: comp.color, kind: "center",
  });

  const outNodes = flow.outputs.map((item, i) => {
    const ref = components[item.id] ?? comp;
    return drawMiniNode(nodeLayer, {
      x: outPos[i].x, y: outPos[i].y, w: outBoxW, h: outH,
      label: item.label, sub: item.tag, iconName: item.icon ?? ref.icon, color: item.color ?? ref.color, kind: "out",
    });
  });

  return { inEdges, outEdges, centerNode, outNodes };
}

function playCycle(diagram) {
  stopAnimation();
  const stage = $("component-anim-stage");
  const reduced = matchMedia("(prefers-reduced-motion: reduce)").matches;
  const reset = () => {
    diagram.inEdges.forEach(({ path, dot }) => { path.classList.remove("is-active"); dot.style.display = "none"; });
    diagram.outEdges.forEach(({ path, dot }) => { path.classList.remove("is-active"); dot.style.display = "none"; });
    diagram.centerNode.classList.remove("is-processing");
    diagram.outNodes.forEach(node => node.classList.remove("is-receiving"));
  };

  if (reduced) {
    reset();
    diagram.inEdges.forEach(({ path }) => path.classList.add("is-active"));
    diagram.centerNode.classList.add("is-processing");
    diagram.outEdges.forEach(({ path }) => path.classList.add("is-active"));
    diagram.outNodes.forEach(node => node.classList.add("is-receiving"));
    stage.textContent = "Input received → Processed → Sent to output targets";
    return;
  }

  const IN_MS = 850;
  const PROC_MS = 650;
  const OUT_MS = 1000;
  const PAUSE_MS = 1100;
  const start = performance.now();

  function moveDots(edges, progress) {
    for (const { path, dot } of edges) {
      const len = path.getTotalLength();
      const pt = path.getPointAtLength(len * progress);
      dot.setAttribute("cx", pt.x);
      dot.setAttribute("cy", pt.y);
      dot.style.display = "block";
    }
  }

  function tick(now) {
    const elapsed = now - start;
    if (elapsed < IN_MS) {
      reset();
      stage.textContent = "1. Receiving input data…";
      diagram.inEdges.forEach(({ path }) => path.classList.add("is-active"));
      moveDots(diagram.inEdges, elapsed / IN_MS);
    } else if (elapsed < IN_MS + PROC_MS) {
      reset();
      stage.textContent = "2. Processing inside component…";
      diagram.inEdges.forEach(({ path }) => path.classList.add("is-active"));
      diagram.centerNode.classList.add("is-processing");
    } else if (elapsed < IN_MS + PROC_MS + OUT_MS) {
      reset();
      const count = diagram.outEdges.length;
      stage.textContent = count > 1
        ? `3. Fanning out data to ${count} components…`
        : "3. Sending output data…";
      diagram.centerNode.classList.add("is-processing");
      diagram.outEdges.forEach(({ path }) => path.classList.add("is-active"));
      moveDots(diagram.outEdges, (elapsed - IN_MS - PROC_MS) / OUT_MS);
    } else {
      diagram.outEdges.forEach(({ dot }) => { dot.style.display = "none"; });
      diagram.outNodes.forEach(node => node.classList.add("is-receiving"));
      stage.textContent = "Delivered — replaying…";
      loopTimer = setTimeout(() => {
        if ($("component-dialog").open) playCycle(diagram);
      }, PAUSE_MS);
      return;
    }
    animFrame = requestAnimationFrame(tick);
  }

  animFrame = requestAnimationFrame(tick);
}

export function openComponentModal(id) {
  const comp = components[id];
  const dialog = $("component-dialog");
  if (!comp || !dialog) return;

  $("component-modal-layer").textContent = comp.layer ?? "Component";
  $("component-modal-title").textContent = comp.label;
  $("component-modal-detail").textContent = comp.detail;
  const note = COMPONENT_FLOWS[id]?.note;
  $("component-modal-note").hidden = !note;
  $("component-modal-note").textContent = note ?? "";

  const list = $("component-modal-resp");
  list.replaceChildren();
  for (const item of comp.responsibilities ?? []) {
    list.append(element("li", item));
  }

  const diagram = buildDiagram(id);
  $("replay-component-anim").onclick = () => playCycle(diagram);
  $("close-component-modal").onclick = () => dialog.close();
  dialog.onclose = stopAnimation;

  if (!dialog.open) dialog.showModal();
  playCycle(diagram);
}
