package network

import (
	"context"
	"encoding/binary"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/jsndz/bottle/apiserver"
	controllerruntime "github.com/jsndz/bottle/controller-runtime"
	"github.com/jsndz/bottle/kv"
	"github.com/jsndz/bottle/rpc"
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
	if err := ctrl.Start(ctx); err != nil {
		t.Fatalf("endpoints controller start failed: %v", err)
	}
	defer ctrl.Stop()
	if err := rec.WatchPods(ctx, ctrl.Queue()); err != nil {
		t.Fatalf("WatchPods failed: %v", err)
	}

	dns := NewDNSServer("127.0.0.1:0", "", client)
	if err := dns.Start(ctx); err != nil {
		t.Fatalf("DNSServer start failed: %v", err)
	}
	defer dns.Close()

	runner := &mockIPTables{}
	proxy := NewProxy(client, runner)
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
