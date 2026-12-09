package controllerruntime

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jsndz/bottle/apiserver"
	"github.com/jsndz/bottle/rpc"
)

func TestEndpointsReconciler_SyncAndDelete(t *testing.T) {
	apiServer, addr, cleanup := setupTestAPIRPC(t)
	defer cleanup()

	pool := rpc.NewGlobalPool()
	client := rpc.NewClient(addr, pool)
	rec := NewEndpointsReconciler(client)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Create Service
	_, err := apiServer.Services().Create(&apiserver.Service{
		Metadata: apiserver.Metadata{Name: "web", Namespace: "default"},
		Spec: apiserver.ServiceSpec{
			Selector:   "app=web",
			Port:       80,
			TargetPort: 8080,
		},
	})
	if err != nil {
		t.Fatalf("create service failed: %v", err)
	}

	// Matching Running pod with IP -> included
	_, err = apiServer.Pods().Create(&apiserver.Pod{
		Metadata: apiserver.Metadata{
			Name:      "web-1",
			Namespace: "default",
			Labels:    map[string]string{"app": "web"},
		},
		Spec: apiserver.PodSpec{Containers: []apiserver.Container{{Name: "c", Image: "nginx"}}},
		Status: apiserver.PodStatus{
			Phase: "Running",
			PodIP: "10.244.0.2",
		},
	})
	if err != nil {
		t.Fatalf("create web-1 failed: %v", err)
	}

	// Matching Pending pod -> excluded
	_, err = apiServer.Pods().Create(&apiserver.Pod{
		Metadata: apiserver.Metadata{
			Name:      "web-pending",
			Namespace: "default",
			Labels:    map[string]string{"app": "web"},
		},
		Spec:   apiserver.PodSpec{Containers: []apiserver.Container{{Name: "c", Image: "nginx"}}},
		Status: apiserver.PodStatus{Phase: "Pending", PodIP: "10.244.0.3"},
	})
	if err != nil {
		t.Fatalf("create web-pending failed: %v", err)
	}

	// Non-matching Running pod -> excluded
	_, err = apiServer.Pods().Create(&apiserver.Pod{
		Metadata: apiserver.Metadata{
			Name:      "db-1",
			Namespace: "default",
			Labels:    map[string]string{"app": "db"},
		},
		Spec:   apiserver.PodSpec{Containers: []apiserver.Container{{Name: "c", Image: "postgres"}}},
		Status: apiserver.PodStatus{Phase: "Running", PodIP: "10.244.0.4"},
	})
	if err != nil {
		t.Fatalf("create db-1 failed: %v", err)
	}

	if _, err := rec.Reconcile(ctx, Request{Namespace: "default", Name: "web"}); err != nil {
		t.Fatalf("first Reconcile failed: %v", err)
	}

	ep, err := apiServer.Endpoints().Get("default", "web")
	if err != nil {
		t.Fatalf("expected endpoints to be created, got: %v", err)
	}
	if !slices.Equal(ep.Subsets, []string{"10.244.0.2:8080"}) {
		t.Fatalf("expected [10.244.0.2:8080], got %v", ep.Subsets)
	}
	rv := ep.Metadata.ResourceVersion

	// Idempotent second reconcile should not mutate ResourceVersion.
	if _, err := rec.Reconcile(ctx, Request{Namespace: "default", Name: "web"}); err != nil {
		t.Fatalf("idempotent Reconcile failed: %v", err)
	}
	epAgain, _ := apiServer.Endpoints().Get("default", "web")
	if epAgain.Metadata.ResourceVersion != rv {
		t.Fatalf("expected ResourceVersion %d unchanged, got %d", rv, epAgain.Metadata.ResourceVersion)
	}

	// Scale up: add another matching Running pod.
	_, err = apiServer.Pods().Create(&apiserver.Pod{
		Metadata: apiserver.Metadata{
			Name:      "web-2",
			Namespace: "default",
			Labels:    map[string]string{"app": "web"},
		},
		Spec:   apiserver.PodSpec{Containers: []apiserver.Container{{Name: "c", Image: "nginx"}}},
		Status: apiserver.PodStatus{Phase: "Running", PodIP: "10.244.0.5"},
	})
	if err != nil {
		t.Fatalf("create web-2 failed: %v", err)
	}

	if _, err := rec.Reconcile(ctx, Request{Namespace: "default", Name: "web"}); err != nil {
		t.Fatalf("scale-up Reconcile failed: %v", err)
	}
	epScaled, _ := apiServer.Endpoints().Get("default", "web")
	if !slices.Equal(epScaled.Subsets, []string{"10.244.0.2:8080", "10.244.0.5:8080"}) {
		t.Fatalf("expected [10.244.0.2:8080 10.244.0.5:8080], got %v", epScaled.Subsets)
	}

	// Delete Service -> Reconcile deletes Endpoints.
	if err := apiServer.Services().Delete("default", "web"); err != nil {
		t.Fatalf("delete service failed: %v", err)
	}
	if _, err := rec.Reconcile(ctx, Request{Namespace: "default", Name: "web"}); err != nil {
		t.Fatalf("delete Reconcile failed: %v", err)
	}
	if _, err := apiServer.Endpoints().Get("default", "web"); err == nil {
		t.Fatal("expected endpoints to be deleted after service deletion")
	}
}
