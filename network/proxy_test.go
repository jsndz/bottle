package network

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jsndz/bottle/apiserver"
	"github.com/jsndz/bottle/kv"
	"github.com/jsndz/bottle/rpc"
	"github.com/jsndz/bottle/watch"
)

type mockIPTables struct {
	mu   sync.Mutex
	cmds []string
}

func (m *mockIPTables) Run(args ...string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cmd := strings.Join(args, " ")
	m.cmds = append(m.cmds, cmd)
	// Simulate -C (check) failing the first time so -A hook is exercised.
	if len(args) > 0 && args[0] == "-C" {
		return errors.New("rule does not exist")
	}
	return nil
}

func (m *mockIPTables) Commands() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.cmds)
}

func (m *mockIPTables) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cmds = nil
}

func hasCommandContaining(cmds []string, substr string) bool {
	for _, c := range cmds {
		if strings.Contains(c, substr) {
			return true
		}
	}
	return false
}

func TestProxy_UpdateRulesAndEqualProbability(t *testing.T) {
	runner := &mockIPTables{}
	p := NewProxy(nil, runner)

	p.mu.Lock()
	p.services["default/web"] = apiserver.Service{
		Metadata: apiserver.Metadata{Name: "web", Namespace: "default"},
		Spec: apiserver.ServiceSpec{
			ClusterIP: "10.96.0.10",
			Port:      80,
		},
	}
	p.endpoints["default/web"] = apiserver.Endpoints{
		Metadata: apiserver.Metadata{Name: "web", Namespace: "default"},
		Subsets:  []string{"10.244.0.2:8080"},
	}
	p.mu.Unlock()

	if err := p.Update(); err != nil {
		t.Fatalf("Update 1 failed: %v", err)
	}
	cmds := runner.Commands()
	chain := serviceChainName("default/web")
	if !hasCommandContaining(cmds, "-A BOTTLE-SERVICES -d 10.96.0.10/32 -p tcp --dport 80 -j "+chain) {
		t.Fatalf("missing service jump rule in %v", cmds)
	}
	if !hasCommandContaining(cmds, "-A "+chain+" -p tcp -j DNAT --to-destination 10.244.0.2:8080") {
		t.Fatalf("missing DNAT rule in %v", cmds)
	}

	// Scale to 3 pods -> equal probability 1/3, 1/2, 1.
	runner.Reset()
	p.mu.Lock()
	p.endpoints["default/web"] = apiserver.Endpoints{
		Metadata: apiserver.Metadata{Name: "web", Namespace: "default"},
		Subsets:  []string{"10.244.0.2:8080", "10.244.0.3:8080", "10.244.0.4:8080"},
	}
	p.mu.Unlock()
	if err := p.Update(); err != nil {
		t.Fatalf("Update 2 failed: %v", err)
	}
	cmds = runner.Commands()
	if !hasCommandContaining(cmds, "--probability 0.33333 -j DNAT --to-destination 10.244.0.2:8080") {
		t.Fatalf("expected 0.33333 probability rule in %v", cmds)
	}
	if !hasCommandContaining(cmds, "--probability 0.50000 -j DNAT --to-destination 10.244.0.3:8080") {
		t.Fatalf("expected 0.50000 probability rule in %v", cmds)
	}
	if !hasCommandContaining(cmds, "-A "+chain+" -p tcp -j DNAT --to-destination 10.244.0.4:8080") {
		t.Fatalf("expected final DNAT rule in %v", cmds)
	}

	// Delete service -> chain is deleted and no DNAT rules remain.
	runner.Reset()
	p.mu.Lock()
	delete(p.services, "default/web")
	p.mu.Unlock()
	if err := p.Update(); err != nil {
		t.Fatalf("Update 3 failed: %v", err)
	}
	cmds = runner.Commands()
	if !hasCommandContaining(cmds, "-X "+chain) {
		t.Fatalf("expected old chain deletion in %v", cmds)
	}
	if hasCommandContaining(cmds, "DNAT") {
		t.Fatalf("expected no DNAT rules after deletion, got %v", cmds)
	}
}

func TestProxy_WatchServicesAndEndpoints(t *testing.T) {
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

	pool := rpc.NewGlobalPool()
	client := rpc.NewClient(lis.Addr().String(), pool)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	runner := &mockIPTables{}
	p := NewProxy(client, runner)
	if err := p.Start(ctx); err != nil {
		t.Fatalf("Proxy.Start failed: %v", err)
	}
	defer p.Close()
	time.Sleep(50 * time.Millisecond)

	svc, err := apiServer.Services().Create(&apiserver.Service{
		Metadata: apiserver.Metadata{Name: "api", Namespace: "default"},
		Spec:     apiserver.ServiceSpec{Selector: "app=api", Port: 80, TargetPort: 8080},
	})
	if err != nil {
		t.Fatalf("create service failed: %v", err)
	}

	_, err = apiServer.Endpoints().Create(&apiserver.Endpoints{
		Metadata: apiserver.Metadata{Name: "api", Namespace: "default"},
		Subsets:  []string{"10.244.0.5:8080", "10.244.0.6:8080"},
	})
	if err != nil {
		t.Fatalf("create endpoints failed: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cmds := runner.Commands()
		if hasCommandContaining(cmds, svc.Spec.ClusterIP+"/32") &&
			hasCommandContaining(cmds, "--probability 0.50000 -j DNAT --to-destination 10.244.0.5:8080") &&
			hasCommandContaining(cmds, "DNAT --to-destination 10.244.0.6:8080") {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for Proxy watch to program iptables; got: %v", runner.Commands())
}
