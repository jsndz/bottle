# Bottle Frontend + Backend Example

This example runs two Python HTTP services on Bottle:
- `backend.py` (`:9001`): returns JSON with host/PID info.
- `frontend.py` (`:8081`): resolves `backend.default.svc.bottle` via Bottle DNS (`127.0.0.1:1053`), calls the backend `ClusterIP` (`10.96.0.x:80`), and returns the combined JSON.

## 1. Start Bottle (Terminal 1)

Enable local `iptables` DNAT routing and start Bottle with `--enable-proxy`:

```bash
sudo sysctl -w net.ipv4.conf.all.route_localnet=1
sudo $(which go) run . --enable-proxy
```

*(In `fish`, replace `$(which go)` with `(which go)`.)*

## 2. Deploy Pods & Services (Terminal 2)

```bash
go run ./cmd/bottlectl apply -f example/app.json
```

Verify Pods, Services, and Endpoints are ready:

```bash
go run ./cmd/bottlectl get pods
go run ./cmd/bottlectl get services
go run ./cmd/bottlectl get endpoints
```

## 3. Test DNS + VIP Routing

```bash
# bash/zsh:
FRONTEND_VIP=$(dig @127.0.0.1 -p 1053 frontend.default.svc.bottle +short)
curl http://$FRONTEND_VIP

# fish:
set frontend_vip (dig @127.0.0.1 -p 1053 frontend.default.svc.bottle +short)
curl http://$frontend_vip
```

Expected response:

```json
{
  "service": "bottle-frontend",
  "resolved_domain": "backend.default.svc.bottle",
  "backend_vip": "10.96.0.1",
  "backend_response": {
    "service": "bottle-backend",
    "host": "...",
    "pid": 12345,
    "message": "hello from backend!"
  }
}
```

## 4. Clean Up

```bash
go run ./cmd/bottlectl delete service frontend
go run ./cmd/bottlectl delete service backend
go run ./cmd/bottlectl delete pod frontend-1
go run ./cmd/bottlectl delete pod backend-1
```
