# Session Bug Log

Bugs discovered and fixed while completing Networking (Phase 9), CLI (Phase 10), and the unified `bottle` entrypoint (Phase 11).

---

## 1. RPC Connection Pool Exhaustion & Stale Heartbeat Frames
- **File:** [rpc/connection.go](../rpc/connection.go)
- **Symptom:** After running for ~30s or under concurrent load, `EndpointsController` stopped updating `Endpoints` (and `get endpoints` stayed empty).
- **Root Cause:**
  1. `GlobalPool.Get` capped `ConnPool.MaxConn` at `10`, while 8 long-lived `watch.resource` streams held connections open permanently, starving unary RPC calls on `c.cond.Wait()`.
  2. `NewConnectionPool` started `PingTicker()`, which wrote `HEARTBEAT` frames onto idle pooled connections without reading the server's `HEARTBEAT` replies—leaving unread frames in the socket buffer that corrupted subsequent RPC responses.
- **Fix:** Bumped `MaxConn` to `100` and removed `p.PingTicker()` from `NewConnectionPool`.

---

## 2. Missing Leading `/` on `watch.resource` Prefixes
- **Files:** [network/dns.go](../network/dns.go), [controller-runtime/endpoint_controller.go](../controller-runtime/endpoint_controller.go)
- **Symptom:** `DNSServer` and `EndpointsController` never received `watch.Event` updates from `WatchHub`.
- **Root Cause:** `apiserver.Registry` stores keys under `/registry/<resource>/...` (with a leading `/`), whereas `DNSServer` and `EndpointsController` subscribed to `"registry/services/"` and `"registry/pods/"`.
- **Fix:** Updated all watch prefixes to `"/registry/services/"` and `"/registry/pods/"`.

---

## 3. Worker Never Populated `PodIP` on `Running` Pods
- **File:** [worker/worker.go](../worker/worker.go)
- **Symptom:** Pods reached `Running`, `Service` got a `ClusterIP`, but `Endpoints` remained empty.
- **Root Cause:** `Worker.UpdatePodPhase` sent `PodStatusUpdate` without setting `PodIP`, and `EndpointsReconciler` filters out pods with an empty `PodIP`.
- **Fix:** Set `pod.Status.PodIP` from `w.Address` (defaulting to `"127.0.0.1"`) when `phase == "Running"` and `PodIP` is empty.

---

## 4. `EndpointsReconciler` RPC Method, Payload & Metadata Bugs
- **File:** [controller-runtime/endpoint_controller.go](../controller-runtime/endpoint_controller.go)
- **Symptom:** `Endpoints` were never created, updated, or cleaned up.
- **Root Cause:** Initial draft called non-existent `"endpoints.add"`, passed only `req.Name` (dropping namespace), ignored RPC errors, copied `Service.Metadata`/`TypeMeta` onto `Endpoints`, and never listed/filtered `Pods` or watched `/registry/pods/`.
- **Fix:** Implemented `Reconcile` using `service.get`, `pod.list` (filtering `Running` + `PodIP` + `Selector`), `endpoints.get`/`create`/`update`/`delete`, and added `WatchPods`.

---

## 5. `DNSServer` Missing Name Decoding, NXDOMAIN & Upstream Forwarding
- **File:** [network/dns.go](../network/dns.go)
- **Symptom:** DNS queries could not decode the requested domain, returned `0.0.0.0` for missing records, lacked mutex protection, and did not forward external domains.
- **Root Cause:** `getDomain` was an empty stub returning `""`, `records` was unprotected, and `handleDNS` assumed every query matched an internal `A` record.
- **Fix:** Added single-pass `parseQuestion`, `sync.RWMutex`, `NXDOMAIN` (`RCODE=3`) / `NODATA` responses, `forwardUpstream`, `syncServices`, and `watch.DELETE` handling.

---

## 6. `Service` & `Endpoints` Missing JSON Tags, `Resource` Methods & List Types
- **File:** [apiserver/types.go](../apiserver/types.go)
- **Symptom:** `ServiceSpec` and `Endpoints.Subsets` lacked JSON field names, and `Service`/`Endpoints` could not satisfy `Registry[T Resource]` or return `*List` responses.
- **Root Cause:** Structs were sketched without JSON tags, `GetMetaData()`/`GetTypeMeta()` methods, or `ServiceList`/`EndpointsList`.
- **Fix:** Added JSON struct tags, `Resource` methods, `ServiceList`, and `EndpointsList`.

---

## 7. `bottlectl nodes --server ...` Flag Parsing Bug
- **Files:** [cli/cli.go](../cli/cli.go), [cli/commands.go](../cli/commands.go)
- **Symptom:** Running `bottlectl nodes --server http://...` sent `GET /api/v1/nodes/--server` to `127.0.0.1:8080`.
- **Root Cause:** Prepending `"nodes"` before `args` caused Go's `flag.FlagSet.Parse` to stop at the first non-flag argument (`"nodes"`) and treat `--server` as the node name.
- **Fix:** Passed `forcedKind = "nodes"` separately so flags are parsed before prepending `"nodes"`.

---

## 8. Default DNS Port `:5353` Collided with Linux mDNS
- **Files:** [main.go](../main.go), [network/dns.go](../network/dns.go)
- **Symptom:** `go run .` failed on startup with `listen udp :5353: bind: address already in use`.
- **Root Cause:** UDP port `5353` is commonly bound by `avahi-daemon` / `systemd-resolved` for mDNS on Linux.
- **Fix:** Changed default `--dns-addr` / `defaultDNSAddr` to `:1053`.
