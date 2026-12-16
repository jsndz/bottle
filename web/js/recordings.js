const maxTraces = 50;
const maxSteps = 256;
const initialSteps = 32;

export function eventCategory(step) {
  const action = step.action;
  if (action.startsWith("KV_")) return ["kv", "KV operation"];
  if (/^(WATCH|PUBLISH)_/.test(action)) return ["watch", "Watch event"];
  if (/DNS|IPTABLES|VIP|ENDPOINT/.test(action)) return ["network", "Network operation"];
  if (/BIND|FILTER|SCORE/.test(action)) return ["schedule", "Scheduling"];
  if (/POD|PROCESS|START_FAILED/.test(action)) return ["pod", "Pod lifecycle"];
  return ["infra", "API operation"];
}

export function appendRecordedStep(traces, step) {
  let trace = traces.find(recording => recording.id === step.traceId);
  if (trace) traces.splice(traces.indexOf(trace), 1);
  else trace = { id: step.traceId, title: step.traceResource, steps: [], omitted: 0 };
  if (trace.steps.length === maxSteps) {
    trace.steps.splice(initialSteps, 1);
    trace.omitted++;
  }
  trace.steps.push(step);
  traces.unshift(trace);
  if (traces.length > maxTraces) traces.pop();
}

export function buildReplay(trace, recordings) {
  const related = new Set(trace.steps.flatMap(step => step.related ?? []));
  const linked = recordings.filter(recording => related.has(recording.id));
  // Include the pod history up to the point it was matched by this Service.
  const cutoff = new Map();
  for (const step of trace.steps) {
    for (const id of step.related ?? []) cutoff.set(id, step.id);
  }
  const relatedSteps = linked.flatMap(pod => pod.steps.filter(step => step.id <= cutoff.get(pod.id)));
  const steps = [...trace.steps, ...relatedSteps].sort((a, b) => a.id - b.id);
  return { ...trace, steps, omitted: trace.omitted + linked.reduce((count, pod) => count + pod.omitted, 0) };
}
