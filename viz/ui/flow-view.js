import { $, element, icon, replaceRows } from "./dom.js";
import { nodeName } from "./graph.js";
import { eventCategory } from "./recordings.js";

const logTime = new Intl.DateTimeFormat(undefined, {
  hour: "2-digit", minute: "2-digit", second: "2-digit", fractionalSecondDigits: 3, hourCycle: "h23",
});
const recordingTime = new Intl.DateTimeFormat(undefined, {
  month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});

export function renderRecordingList(recordings, selectedID, onSelectRecording) {
  $("trace-count").textContent = recordings.length;
  const items = recordings.map(trace => {
    const [kind, ...resource] = trace.title.split("/");
    const selected = trace.id === selectedID;
    const button = element("button", "", `trace-item${selected ? " active" : ""}`);
    button.dataset.item = trace.id;
    button.title = trace.title;
    button.setAttribute("aria-pressed", selected);
    const glyph = element("span", "", "trace-glyph");
    glyph.append(icon(({ pods: "pod", services: "proxy", endpoints: "endpoints", nodes: "server", reads: "inspect" })[kind] ?? "graph"));
    const detail = element("span");
    detail.append(
      element("span", ({ pods: "POD", services: "SERVICE", endpoints: "ENDPOINTS", nodes: "NODE", reads: "API READ", dns: "DNS QUERY" })[kind] ?? kind.toUpperCase(), "trace-kind"),
      element("strong", resource.join("/") || trace.title, "trace-title"),
      element("span", `${trace.steps.length} steps · ${recordingTime.format(trace.steps[0].timestamp)}`, "trace-meta"),
    );
    button.append(glyph, detail);
    button.onclick = () => onSelectRecording(trace);
    return button;
  });
  if (!items.length) items.push(element("p", "Run a command or start the example to capture a flow.", "empty-note"));
  replaceRows($("trace-list"), items);
}

export function renderTimeline({ trace, current, live, scrollToCurrent, onSelectStep }) {
  const steps = trace?.steps ?? [];
  const index = steps.findIndex(step => step.id === current?.id);
  const heading = $("flow-heading");
  heading.textContent = trace?.title ?? "No flow selected";
  heading.title = heading.textContent;
  $("step-counter").textContent = `${index + 1} / ${steps.length}`;
  $("btn-play").disabled = steps.length === 0;
  $("btn-prev").disabled = index <= 0;
  $("btn-next").disabled = index < 0 || index >= steps.length - 1;
  $("btn-mode").disabled = !trace && live;
  const progress = steps.length ? Math.round((index + 1) / steps.length * 100) : 0;
  $("execution-progress").setAttribute("aria-valuenow", progress);
  $("execution-progress").setAttribute("aria-valuetext", `Step ${index + 1} of ${steps.length}`);
  $("progress-fill").style.width = `${progress}%`;

  const status = $("status-banner");
  const route = current?.from === current?.to ? nodeName(current?.from) : `${nodeName(current?.from)} → ${nodeName(current?.to)}`;
  status.textContent = current ? `${route} · ${current.summary}` : "Run a command or apply the example to see events.";
  status.title = status.textContent;

  const timeline = $("timeline");
  const rows = steps.map((step, i) => {
    const row = element("button", "", `step-row log-columns${i === index ? " active" : ""}`);
    row.dataset.item = String(step.id);
    row.setAttribute("aria-pressed", i === index);
    const timestamp = element("time", logTime.format(step.timestamp), "step-time");
    timestamp.dateTime = new Date(step.timestamp).toISOString();
    timestamp.title = timestamp.dateTime;
    const [category, categoryLabel] = eventCategory(step);
    const action = element("span", step.action, `event-tag event-${category}`);
    action.title = categoryLabel;
    const source = element("span", nodeName(step.from), "step-route");
    const destination = element("span", nodeName(step.to), "step-route");
    const summary = element("span", step.summary, "step-summary");
    summary.title = step.summary;
    row.append(element("span", String(i + 1).padStart(2, "0"), "step-index"), timestamp, action, source, destination, summary);
    row.onclick = () => onSelectStep(i);
    return row;
  });
  const notices = [];
  if (!rows.length) notices.push(element("p", "Recorded events will appear here.", "log-empty"));
  if (trace?.omitted) notices.push(element("p", `${trace.omitted} older events expired from this recording.`, "log-empty"));
  replaceRows($("event-rows"), [...notices, ...rows]);
  if (scrollToCurrent && index >= 0 && !$("event-content").hidden) {
    const bounds = rows[index].getBoundingClientRect();
    const panel = timeline.getBoundingClientRect();
    const top = panel.top + timeline.querySelector(".log-heading").offsetHeight;
    if (bounds.top < top || bounds.height > panel.bottom - top) timeline.scrollTop += bounds.top - top;
    else if (bounds.bottom > panel.bottom) timeline.scrollTop += bounds.bottom - panel.bottom;
  }
}
