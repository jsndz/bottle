export const resourceKinds = { pods: "Pod", services: "Service", endpoints: "Endpoints", nodes: "Node" };

export function validateName(value, label) {
  if (!/^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$/.test(value) || value.length > 253) {
    throw new Error(`${label} must start and end with a lowercase letter or digit. Use only lowercase letters, digits, and hyphens.`);
  }
}

export function resourceURL(kind, namespace, name = "") {
  if (kind !== "nodes") validateName(namespace, "Namespace");
  if (name) validateName(name, "Name");
  const prefix = kind === "nodes" ? "/api/v1" : `/api/v1/namespaces/${namespace}`;
  return `${prefix}/${kind}${name ? `/${name}` : ""}`;
}

export async function requestJSON(path, method = "GET", body) {
  const options = { method, signal: AbortSignal.timeout(8000) };
  if (body !== undefined) {
    options.headers = { "Content-Type": "application/json" };
    options.body = JSON.stringify(body);
  }
  const response = await fetch(path, options);
  const text = await response.text();
  let data;
  try { data = JSON.parse(text); } catch { data = text; }
  if (!response.ok) {
    const error = new Error(data?.error ?? `HTTP ${response.status}`);
    error.status = response.status;
    throw error;
  }
  return data;
}

export function manifestResource(manifest, namespace = "") {
  const kind = Object.keys(resourceKinds).find(key => resourceKinds[key] === manifest?.typeMeta?.kind);
  if (!kind) throw new Error("Set typeMeta.kind to Pod, Service, Endpoints, or Node.");
  const name = manifest.metadata?.name ?? "";
  validateName(name, `${resourceKinds[kind]} name`);
  const ns = namespace || manifest.metadata.namespace || "default";
  return { collection: resourceURL(kind, ns), path: resourceURL(kind, ns, name) };
}

export async function applyObject(manifest, namespace, updateExisting) {
  const resource = manifestResource(manifest, namespace);
  try {
    const object = await requestJSON(resource.collection, "POST", manifest);
    return { object, created: true };
  } catch (error) {
    if (error.status !== 409) throw error;
    const existing = await requestJSON(resource.path);
    if (!updateExisting) return { object: existing, created: false };
    const body = {
      ...manifest,
      metadata: { ...manifest.metadata, resourceVersion: existing.metadata.resourceVersion },
    };
    const object = await requestJSON(resource.path, "PUT", body);
    return { object, created: false };
  }
}
