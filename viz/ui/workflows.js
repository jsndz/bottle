import { $ } from "/viz/assets/dom.js";
import { applyObject, manifestResource, requestJSON, resourceKinds, resourceURL, validateName } from "/viz/assets/api.js";
import { mountExample } from "/viz/assets/example.js";

export function mountWorkflows({ goLive, refreshSnapshot, getRecordings, playRecording }) {
  const commandDialog = $("command-dialog");
  let commandBusy = false;

  function objectTemplate(kind, name, fields) {
    return { typeMeta: { kind: resourceKinds[kind], apiVersion: "v1" }, metadata: { name }, ...fields };
  }

  function starterManifest() {
    const pod = objectTemplate("pods", "my-app-1", {
      metadata: { name: "my-app-1", labels: { app: "my-app" } },
      spec: { containers: [{ name: "app", image: "local", command: ["sleep", "180"] }] },
    });
    const service = objectTemplate("services", "my-app", { spec: { selector: "app=my-app", port: 80, targetPort: 8080 } });
    switch ($("manifest-kind").value) {
      case "pods": return pod;
      case "services": return service;
      case "endpoints": return objectTemplate("endpoints", "my-app", { subsets: ["127.0.0.1:8080"] });
      case "nodes": return objectTemplate("nodes", "my-worker", { spec: { address: "127.0.0.1:9091" } });
      default: return [pod, service];
    }
  }

  function loadStarter() {
    $("manifest-editor").value = JSON.stringify(starterManifest(), null, 2);
  }

  function shellArgument(value) {
    return `'${String(value).replaceAll("'", "'\"'\"'")}'`;
  }

  function readCommand() {
    const command = $("command-name").value;
    const kind = command === "nodes" ? "nodes" : command === "logs" ? "pods" : $("command-resource").value;
    const ns = kind === "nodes" && command !== "apply" ? "" : $("command-namespace").value.trim();
    const name = command === "apply" || command === "nodes" ? "" : $("command-target").value.trim();
    let cli = `go run ./cmd/bottlectl ${command} --server ${shellArgument(location.origin)}`;
    if (ns) cli += ` -n ${shellArgument(ns)}`;
    if (command === "apply") cli += " -f manifest.json";
    if (command === "get") cli += ` -o json ${kind}`;
    if (command === "delete") cli += ` ${kind}`;
    if (name) cli += ` ${shellArgument(name)}`;
    return { command, kind, ns, name, cli };
  }

  function renderCommand() {
    const { command, kind, cli } = readCommand();
    const isApply = command === "apply";
    $("command-resource-label").hidden = !["get", "delete"].includes(command);
    $("command-namespace-label").hidden = !isApply && kind === "nodes";
    $("command-target-label").hidden = isApply || command === "nodes";
    $("manifest-fields").hidden = !isApply;
    $("command-target").placeholder = command === "get" ? "Optional · list if blank" : "Required";
    $("command-namespace").placeholder = isApply ? "Use manifest's namespace" : "default";
    $("cli-preview").value = cli;
    $("run-command").textContent = command === "delete" ? "Delete resource" : "Run in Bottle";
    const specGuide = {
      stack: "Give each resource a metadata.name. Match the Service selector to the Pod labels.",
      pods: "Set the container command as an array, with the executable first. Bottle runs it on the worker.",
      services: "Use key=value to match Pod labels. port is the Service port and targetPort is the Pod’s listening port.",
      endpoints: "Use IPv4:port entries for backend targets. The controller also manages Endpoints for Services.",
      nodes: "Set spec.address to the worker’s address. Running workers usually register themselves.",
    }[$("manifest-kind").value];
    $("command-guide").textContent = {
      apply: specGuide,
      get: "Choose a resource. Enter a name for one object or leave it empty to list all objects of that type.",
      delete: "Choose the resource type and enter the exact name you want to remove.",
      nodes: "List the workers registered with Bottle.",
      logs: "Enter a Pod name. The current API can return Pod phase and placement.",
    }[command];
  }

  function displayResult(data) {
    const output = $("command-result");
    output.hidden = false;
    output.textContent = typeof data === "string" ? data : JSON.stringify(data, null, 2);
  }

  async function runCommand() {
    if (commandBusy) return;
    commandBusy = true;
    $("run-command").disabled = true;
    $("command-result").hidden = true;
    $("command-status").textContent = "Running…";
    try {
      const { command, kind, ns, name } = readCommand();
      goLive();
      if (command === "apply") {
        const input = JSON.parse($("manifest-editor").value);
        const items = Array.isArray(input) ? input : [input];
        if (!items.length) throw new Error("Add at least one manifest object.");
        const resources = items.map(item => manifestResource(item, ns));
        const result = [];
        for (const [index, item] of items.entries()) {
          const { object } = await applyObject(item, ns, true);
          result.push({ resource: resources[index].path, object });
          displayResult(result);
        }
      } else {
        if (command === "delete" || command === "logs") validateName(name, "Name");
        const path = resourceURL(kind, ns || "default", name);
        if (command === "logs") {
          try {
            displayResult(await requestJSON(path + "/logs"));
          } catch (error) {
            if (error.status !== 404) throw error;
            const pod = await requestJSON(path);
            displayResult(`Pod ${pod.metadata.namespace}/${pod.metadata.name} · ${pod.status.phase} · ${pod.spec.nodeName || "unassigned"}\nThe API has no log stream for this pod.`);
          }
        } else {
          displayResult(await requestJSON(path, command === "delete" ? "DELETE" : "GET"));
        }
      }
      $("command-status").textContent = "Command completed. Return to the flow to inspect the recorded steps.";
    } catch (error) {
      $("command-status").textContent = error.message;
    } finally {
      commandBusy = false;
      $("run-command").disabled = false;
      refreshSnapshot();
    }
  }

  $("open-commands").onclick = () => commandDialog.showModal();
  $("close-commands").onclick = () => commandDialog.close();
  for (const id of ["command-name", "command-resource", "command-namespace", "command-target", "manifest-kind"]) {
    $(id).addEventListener("input", renderCommand);
  }
  $("command-form").onsubmit = event => {
    event.preventDefault();
    runCommand();
  };
  $("insert-spec").onclick = loadStarter;
  $("download-spec").onclick = () => {
    try {
      JSON.parse($("manifest-editor").value);
      const url = URL.createObjectURL(new Blob([$("manifest-editor").value], { type: "application/json" }));
      const link = document.createElement("a");
      link.href = url;
      link.download = "manifest.json";
      link.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch (error) {
      $("command-status").textContent = error.message;
    }
  };
  $("copy-cli").onclick = async () => {
    try {
      await navigator.clipboard.writeText($("cli-preview").value);
      $("command-status").textContent = "CLI command copied.";
    } catch {
      $("cli-preview").focus();
      $("cli-preview").select();
      $("command-status").textContent = "CLI command selected. Use your browser’s copy shortcut.";
    }
  };
  loadStarter();
  renderCommand();

  const quickResources = new Map([
    ["pod", "pods"], ["pods", "pods"], ["service", "services"], ["services", "services"], ["svc", "services"],
    ["endpoint", "endpoints"], ["endpoints", "endpoints"], ["ep", "endpoints"], ["node", "nodes"], ["nodes", "nodes"],
  ]);

  function parseQuickCommand(input) {
    const tokens = input.trim().split(/\s+/);
    if (tokens[0] === "bottlectl") tokens.shift();
    if (tokens.slice(0, 3).join(" ") === "go run ./cmd/bottlectl") tokens.splice(0, 3);
    const command = tokens.shift();
    if (!["apply", "get", "delete", "nodes", "logs"].includes(command)) {
      throw new Error("Choose apply, get, delete, nodes, or logs.");
    }
    const args = [];
    let namespace = "";
    for (const token of tokens) {
      if (args.at(-1) === "-n" || args.at(-1) === "--namespace") {
        validateName(token, "Namespace");
        namespace = token;
        args.pop();
      } else {
        args.push(token);
      }
    }
    if (args.some(token => token.startsWith("-"))) throw new Error("Use -n for a namespace. Other options are available in the builder.");
    const resourceName = ["get", "delete"].includes(command) ? args.shift() : undefined;
    const resource = quickResources.get(resourceName);
    if (resourceName && !resource) throw new Error("Choose pods, services, endpoints, or nodes.");
    const name = ["get", "delete", "logs"].includes(command) ? args.shift() : undefined;
    if (name) validateName(name, "Name");
    if (args.length) throw new Error("Enter one resource name or use Command builder for a manifest.");
    return { command, namespace, resource, name };
  }

  $("quick-launcher").onsubmit = event => {
    event.preventDefault();
    try {
      const input = $("quick-command").value.trim();
      if (!input) {
        commandDialog.showModal();
        return;
      }
      const { command, namespace, resource, name } = parseQuickCommand(input);
      $("command-name").value = command;
      $("command-resource").value = resource ?? "pods";
      $("command-namespace").value = namespace;
      $("command-target").value = name ?? "";
      $("launcher-status").textContent = "";
      $("command-status").textContent = "";
      $("command-result").hidden = true;
      renderCommand();
      commandDialog.showModal();
      if ((command === "get" && resource) || command === "nodes" || (command === "logs" && name)) runCommand();
    } catch (error) {
      $("launcher-status").textContent = error.message;
    }
  };

  function listExampleResources(kind) {
    $("command-name").value = "get";
    $("command-resource").value = kind;
    $("command-namespace").value = "default";
    $("command-target").value = "";
    renderCommand();
    commandDialog.showModal();
    runCommand();
  }

  mountExample({ goLive, refreshSnapshot, getRecordings, playRecording, listExampleResources });
}
