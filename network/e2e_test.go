package network

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"net"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/jsndz/bottle/apiserver"
	controllerruntime "github.com/jsndz/bottle/controller-runtime"
	"github.com/jsndz/bottle/kv"
	"github.com/jsndz/bottle/rpc"
	"github.com/jsndz/bottle/viz"
	"github.com/jsndz/bottle/watch"
)

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", desc)
}

func TestNetworkEndToEnd(t *testing.T) {
	// 1. Start API Server + RPC + WatchHub.
	store := kv.NewKVStore()
	hub := watch.NewWatchHub()
	store.SetEventCallback(func(e watch.Event) {
		hub.Publish(e)
	})

	apiServer := apiserver.NewServer(":0", store, hub)
	recorder := viz.NewRecorder()
	apiServer.SetRecorder(recorder)
	rpcServer := rpc.NewServer("0")
	apiServer.RegisterRPC(rpcServer)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	defer lis.Close()
	go rpcServer.ServeListener(lis)

	addr := lis.Addr().String()
	pool := rpc.NewGlobalPool()
	client := rpc.NewClient(addr, pool)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 2. Start EndpointsController (+ WatchPods), DNSServer, and Proxy.
	ctrl, rec := controllerruntime.NewEndpointsController(addr, pool)
	rec.Recorder = recorder
	if err := ctrl.Start(ctx); err != nil {
		t.Fatalf("endpoints controller start failed: %v", err)
	}
	defer ctrl.Stop()
	if err := rec.WatchPods(ctx, ctrl.Queue()); err != nil {
		t.Fatalf("WatchPods failed: %v", err)
	}

	dns := NewDNSServer("127.0.0.1:0", "", client)
	dns.SetRecorder(recorder)
	if err := dns.Start(ctx); err != nil {
		t.Fatalf("DNSServer start failed: %v", err)
	}
	defer dns.Close()

	runner := &mockIPTables{}
	proxy := NewProxy(client, runner)
	proxy.SetRecorder(recorder)
	if err := proxy.Start(ctx); err != nil {
		t.Fatalf("Proxy start failed: %v", err)
	}
	defer proxy.Close()

	time.Sleep(50 * time.Millisecond)

	// 3. Create Running Pod + Service -> VIP assigned -> Endpoints populated -> DNS & Proxy updated.
	_, err = apiServer.Pods().Create(&apiserver.Pod{
		Metadata: apiserver.Metadata{
			Name:      "web-1",
			Namespace: "default",
			Labels:    map[string]string{"app": "web"},
		},
		Spec:   apiserver.PodSpec{Containers: []apiserver.Container{{Name: "c", Image: "nginx"}}},
		Status: apiserver.PodStatus{Phase: "Running", PodIP: "10.244.0.10"},
	})
	if err != nil {
		t.Fatalf("create web-1 failed: %v", err)
	}

	svc, err := apiServer.Services().Create(&apiserver.Service{
		Metadata: apiserver.Metadata{Name: "web", Namespace: "default"},
		Spec:     apiserver.ServiceSpec{Selector: "app=web", Port: 80, TargetPort: 8080},
	})
	if err != nil {
		t.Fatalf("create service failed: %v", err)
	}
	if svc.Spec.ClusterIP != "10.96.0.1" {
		t.Fatalf("expected ClusterIP 10.96.0.1, got %q", svc.Spec.ClusterIP)
	}

	waitUntil(t, 2*time.Second, "Endpoints populated with web-1", func() bool {
		ep, err := apiServer.Endpoints().Get("default", "web")
		return err == nil && slices.Equal(ep.Subsets, []string{"10.244.0.10:8080"})
	})

	waitUntil(t, 2*time.Second, "DNS resolves web.default.svc.bottle to ClusterIP", func() bool {
		resp := sendUDPQuery(t, dns.Addr(), buildTestDNSQuery(0x10, svc.Spec.DomainName, 1))
		return binary.BigEndian.Uint16(resp[6:8]) == 1 &&
			net.IP(resp[len(resp)-4:]).String() == svc.Spec.ClusterIP
	})

	chain := serviceChainName("default/web")
	waitUntil(t, 2*time.Second, "Proxy programs iptables for web-1", func() bool {
		cmds := runner.Commands()
		return hasCommandContaining(cmds, "-A BOTTLE-SERVICES -d 10.96.0.1/32 -p tcp --dport 80 -j "+chain) &&
			hasCommandContaining(cmds, "-A "+chain+" -p tcp -j DNAT --to-destination 10.244.0.10:8080")
	})

	traceID := viz.TraceID("services/default/web", svc.Metadata.UID)
	required := []string{"CREATE_SERVICE", "ALLOCATE_VIP", "KV_PUT", "PUBLISH_PUT", "WATCH_SERVICE",
		"SELECT_ENDPOINTS", "CREATE_ENDPOINTS", "UPDATE_DNS", "DNS_QUERY", "PROGRAM_IPTABLES"}
	waitUntil(t, 2*time.Second, "recorded end-to-end Service flow", func() bool {
		for _, trace := range recorder.Traces() {
			if trace.ID != traceID {
				continue
			}
			actions := make(map[string]viz.FlowStep)
			for _, step := range trace.Steps {
				actions[step.Action] = step
			}
			for _, action := range required {
				if _, ok := actions[action]; !ok {
					return false
				}
			}
			if trace.Steps[0].Action != "CREATE_SERVICE" || trace.Steps[1].Action != "ALLOCATE_VIP" ||
				trace.Steps[2].Action != "KV_PUT" || trace.Steps[3].Action != "PUBLISH_PUT" || len(actions["SELECT_ENDPOINTS"].Related) != 1 {
				t.Fatalf("unexpected creation order or missing pod link: %+v", trace.Steps)
			}
			return true
		}
		return false
	})

	response := httptest.NewRecorder()
	apiServer.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/viz/snapshot", nil))
	var state struct {
		DNS      map[string]string     `json:"dns"`
		IPTables map[string]proxyRules `json:"iptables"`
		KV       kv.Inspection         `json:"kv"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &state); err != nil {
		t.Fatalf("decode snapshot: %v", err)
	}
	rules := state.IPTables["default/web"].Commands
	if state.DNS[svc.Spec.DomainName] != svc.Spec.ClusterIP || len(rules) != 2 ||
		!slices.Contains(rules[1], "10.244.0.10:8080") {
		t.Fatalf("snapshot missing DNS or installed DNAT rule: %+v", state)
	}

	if state.KV.Revision == 0 || !slices.ContainsFunc(state.KV.Keys, func(key kv.KeyRevision) bool {
		return key.Key == "/registry/services/default/web" && key.Created == key.Modified
	}) {
		t.Fatalf("snapshot missing current Service key: %+v", state.KV)
	}

	response = httptest.NewRecorder()
	apiServer.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/api/v1/namespaces/default/services/web", nil))
	if response.Code != 200 {
		t.Fatalf("GET Service returned %d", response.Code)
	}
	traces := recorder.Traces()
	i := slices.IndexFunc(traces, func(trace viz.Trace) bool { return trace.ID == "reads/services/default/web" })
	if i < 0 || len(traces[i].Steps) != 3 || traces[i].Steps[1].Action != "KV_GET" {
		t.Fatalf("missing KV read recording in traces: %+v", traces)
	}

	// 4. Scale up: create web-2 -> Endpoints & iptables update with 50/50 load balancing.
	runner.Reset()
	_, err = apiServer.Pods().Create(&apiserver.Pod{
		Metadata: apiserver.Metadata{
			Name:      "web-2",
			Namespace: "default",
			Labels:    map[string]string{"app": "web"},
		},
		Spec:   apiserver.PodSpec{Containers: []apiserver.Container{{Name: "c", Image: "nginx"}}},
		Status: apiserver.PodStatus{Phase: "Running", PodIP: "10.244.0.11"},
	})
	if err != nil {
		t.Fatalf("create web-2 failed: %v", err)
	}

	waitUntil(t, 2*time.Second, "Endpoints scaled up to 2 pods", func() bool {
		ep, err := apiServer.Endpoints().Get("default", "web")
		return err == nil && slices.Equal(ep.Subsets, []string{"10.244.0.10:8080", "10.244.0.11:8080"})
	})

	waitUntil(t, 2*time.Second, "Proxy programs equal-probability DNAT for 2 pods", func() bool {
		cmds := runner.Commands()
		return hasCommandContaining(cmds, "--probability 0.50000 -j DNAT --to-destination 10.244.0.10:8080") &&
			hasCommandContaining(cmds, "-A "+chain+" -p tcp -j DNAT --to-destination 10.244.0.11:8080")
	})

	// 5. Scale down: delete web-1 -> Endpoints & iptables shrink to web-2 only.
	runner.Reset()
	if err := apiServer.Pods().Delete("default", "web-1"); err != nil {
		t.Fatalf("delete web-1 failed: %v", err)
	}

	waitUntil(t, 2*time.Second, "Endpoints scaled down to web-2", func() bool {
		ep, err := apiServer.Endpoints().Get("default", "web")
		return err == nil && slices.Equal(ep.Subsets, []string{"10.244.0.11:8080"})
	})

	waitUntil(t, 2*time.Second, "Proxy updates iptables to web-2 only", func() bool {
		cmds := runner.Commands()
		return hasCommandContaining(cmds, "-A "+chain+" -p tcp -j DNAT --to-destination 10.244.0.11:8080") &&
			!hasCommandContaining(cmds, "10.244.0.10:8080")
	})

	// 6. Delete Service -> Endpoints deleted -> DNS returns NXDOMAIN -> Proxy removes service chain.
	runner.Reset()
	if err := apiServer.Services().Delete("default", "web"); err != nil {
		t.Fatalf("delete service failed: %v", err)
	}

	waitUntil(t, 2*time.Second, "Endpoints deleted after Service deletion", func() bool {
		_, err := apiServer.Endpoints().Get("default", "web")
		return err != nil
	})

	waitUntil(t, 2*time.Second, "DNS returns NXDOMAIN after Service deletion", func() bool {
		resp := sendUDPQuery(t, dns.Addr(), buildTestDNSQuery(0x11, svc.Spec.DomainName, 1))
		return binary.BigEndian.Uint16(resp[2:4])&0x000F == 3
	})

	waitUntil(t, 2*time.Second, "Proxy deletes service chain", func() bool {
		return hasCommandContaining(runner.Commands(), "-X "+chain)
	})
}
