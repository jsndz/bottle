# Bottle

A minimal, modular container orchestrator built from scratch in Go for 3–20 machines—covering RPC, cluster membership, Raft consensus, MVCC KV storage, watch streaming, scheduling, node workers, DNS, `iptables` VIP load balancing, and `bottlectl`.

## Quickstart

### 1. Start Bottle (Control Plane + Worker)

```bash
go run .
```

To also enable live `iptables` `ClusterIP` routing (requires root):

```bash
sudo sysctl -w net.ipv4.conf.all.route_localnet=1
sudo $(which go) run . --enable-proxy
```

*(In `fish`, replace `$(which go)` with `(which go)`.)*

### 2. Deploy & Test with `bottlectl`

```bash
go run ./cmd/bottlectl nodes
go run ./cmd/bottlectl apply -f example/app.json
go run ./cmd/bottlectl get pods
go run ./cmd/bottlectl get services
go run ./cmd/bottlectl get endpoints
```

See [example/README.md](example/README.md) for the full frontend/backend DNS + `curl` walkthrough.

### 3. Record and replay the deployment

Open [the visualizer](http://localhost:8080/viz) and choose how to create a recording.

- **Run your own commands** supports `apply`, `get`, `delete`, `nodes`, and `logs`. Load a starter JSON spec, paste your own manifest, or download it and copy the matching `bottlectl` command for your terminal.
- **Run the example** uses the bundled `example/app.json`. Apply the frontend and backend resources individually, or choose **Apply all** to apply them and start replay. Run Bottle from the repository root so workers can find the example Python scripts. **Clean up** removes resources created by the visualizer. Their recordings remain available.

Select a Service recording to replay the API request, VIP assignment, KV write, WatchHub notification, endpoint selection, DNS registration, and any proxy rules. The replay includes recorded scheduling and startup for matching Pods. The **KV Store** tab shows live registry keys and revision numbers. A recorded KV write shows the affected key, committed revision, and values at that step.

Use **Cluster State** to see the current Services, Pods, Nodes, Endpoints, DNS records, and rules installed by the local proxy. Issue `dig @127.0.0.1 -p 1053 backend.default.svc.bottle` to add a DNS lookup to the recording.

History is held in memory for the 50 most recently active flows and resets when Bottle restarts. The default `--mode all` collects worker launches and, with `--enable-proxy`, iptables actions in the same process. With a separate worker, the control-plane visualization shows API-side pod updates. Use `--viz=false` to disable recording and the visualizer routes.

## Project Structure

| Path | Purpose |
| :--- | :--- |
| `main.go` | Unified control-plane and worker entrypoint (`--mode all \| control-plane \| worker`) |
| `app/` | Control-plane and worker node bootstrap wiring |
| `cmd/bottlectl/` | `bottlectl` CLI binary entrypoint |
| `cli/` | `bottlectl` commands (`apply`, `get`, `delete`, `nodes`, `logs`) |
| `apiserver/` | HTTP REST + RPC API server, validation, defaulting, and `VIPAllocator` |
| `scheduler/` | Pod placement engine (Filter, Score, Bind) |
| `worker/` | Node agent executing pod processes and reporting heartbeats/status |
| `controller-runtime/` | `WorkQueue`, `Manager`, `NodeReconciler`, and `EndpointsReconciler` |
| `network/` | Internal DNS server (`*.svc.bottle`) and `iptables` NAT `Proxy` |
| `viz/` | Recorded flows, live event stream, topology, and replay |
| `watch/` | Prefix-based `WatchHub` pub/sub streaming |
| `kv/` | Thread-safe MVCC in-memory key-value store |
| `raft/` | Raft consensus engine (leader election, log replication, FSM) |
| `cluster/` | Cluster membership, gossip, and failure detection |
| `rpc/` | Custom framed TCP/Protobuf RPC client, server, pooling, and streaming |
| `example/` | Minimal frontend + backend demo app and manifest |

## Testing

```bash
go test ./...
```

## Documentation

Start with the [Bottle architecture](docs/architecture.md) for the path from an API request to a running process.

- [API server](docs/apiserver/notes.md), [scheduler](docs/scheduler.md), and [worker](docs/worker.md)
- [Controller runtime](docs/cr.md) and [service discovery](docs/network/flow.md)
- [KV store](docs/mvcc_design.md), [watch](docs/watch/Watch.md), and [RPC](docs/rpc.md)
- [Cluster membership](docs/cluster.md), [Raft and the state machine](docs/FSM.md), and [Kubernetes cluster layout](<docs/understanding k8s kluster on high level.md>)
