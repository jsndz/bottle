package cli

import (
	"bytes"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jsndz/bottle/apiserver"
	"github.com/jsndz/bottle/kv"
	"github.com/jsndz/bottle/watch"
)

func setupCLIAPIServer(t *testing.T) (*apiserver.Server, *httptest.Server) {
	t.Helper()
	store := kv.NewKVStore()
	hub := watch.NewWatchHub()
	store.SetEventCallback(func(e watch.Event) {
		hub.Publish(e)
	})
	srv := apiserver.NewServer(":0", store, hub)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return srv, ts
}

func runCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := Run(args, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestCLI_ApplyGetDeleteLogsNodes(t *testing.T) {
	srv, ts := setupCLIAPIServer(t)
	tmp := t.TempDir()

	// 1. apply Pod
	podFile := filepath.Join(tmp, "pod.json")
	podJSON := `{
  "typeMeta": {"kind": "Pod", "apiVersion": "v1"},
  "metadata": {"name": "nginx", "namespace": "default"},
  "spec": {"containers": [{"name": "nginx", "image": "nginx:alpine"}]}
}`
	if err := os.WriteFile(podFile, []byte(podJSON), 0644); err != nil {
		t.Fatalf("write podFile failed: %v", err)
	}
	code, out, errOut := runCLI(t, "apply", "--server", ts.URL, "-f", podFile)
	if code != 0 {
		t.Fatalf("apply pod failed (%d): %s", code, errOut)
	}
	if !strings.Contains(out, "pods/nginx configured") {
		t.Fatalf("unexpected apply output: %q", out)
	}

	// Re-apply Pod (update path on 409)
	code, _, errOut = runCLI(t, "apply", "--server", ts.URL, "-f", podFile)
	if code != 0 {
		t.Fatalf("re-apply pod failed (%d): %s", code, errOut)
	}

	// 2. apply Service -> VIP assigned
	svcFile := filepath.Join(tmp, "svc.json")
	svcJSON := `{
  "typeMeta": {"kind": "Service", "apiVersion": "v1"},
  "metadata": {"name": "web", "namespace": "default"},
  "spec": {"selector": "app=web", "port": 80}
}`
	if err := os.WriteFile(svcFile, []byte(svcJSON), 0644); err != nil {
		t.Fatalf("write svcFile failed: %v", err)
	}
	code, out, errOut = runCLI(t, "apply", "--server", ts.URL, "-f", svcFile)
	if code != 0 || !strings.Contains(out, "services/web configured") {
		t.Fatalf("apply service failed (%d): out=%q err=%q", code, out, errOut)
	}

	// 3. get pods & get services
	code, out, errOut = runCLI(t, "get", "--server", ts.URL, "pods")
	if code != 0 || !strings.Contains(out, "nginx") {
		t.Fatalf("get pods failed (%d): out=%q err=%q", code, out, errOut)
	}
	code, out, errOut = runCLI(t, "get", "--server", ts.URL, "svc", "web")
	if code != 0 || !strings.Contains(out, "10.96.0.1") {
		t.Fatalf("get svc failed (%d): out=%q err=%q", code, out, errOut)
	}

	// 4. nodes command
	_, err := srv.Nodes().Create(&apiserver.Node{
		Metadata: apiserver.Metadata{Name: "worker-1"},
		Spec:     apiserver.NodeSpec{Address: "127.0.0.1:9001"},
		Status:   apiserver.NodeStatus{Conditions: []string{"Ready"}, Capacity: apiserver.NodeResources{CPU: 4, Memory: 8192}},
	})
	if err != nil {
		t.Fatalf("create node failed: %v", err)
	}
	code, out, errOut = runCLI(t, "nodes", "--server", ts.URL)
	if code != 0 || !strings.Contains(out, "worker-1") || !strings.Contains(out, "127.0.0.1:9001") {
		t.Fatalf("nodes failed (%d): out=%q err=%q", code, out, errOut)
	}

	// 5. logs command (fallback message when /logs is not enabled)
	code, out, errOut = runCLI(t, "logs", "--server", ts.URL, "nginx")
	if code != 0 || !strings.Contains(out, "default/nginx") {
		t.Fatalf("logs failed (%d): out=%q err=%q", code, out, errOut)
	}

	// 6. delete pod & service
	code, out, errOut = runCLI(t, "delete", "--server", ts.URL, "pod", "nginx")
	if code != 0 || !strings.Contains(out, "pods/nginx deleted") {
		t.Fatalf("delete pod failed (%d): out=%q err=%q", code, out, errOut)
	}
	code, out, errOut = runCLI(t, "delete", "--server", ts.URL, "service", "web")
	if code != 0 || !strings.Contains(out, "services/web deleted") {
		t.Fatalf("delete service failed (%d): out=%q err=%q", code, out, errOut)
	}

	// 7. apply JSON array manifest
	bundleFile := filepath.Join(tmp, "app.json")
	bundleJSON := `[
  {"typeMeta":{"kind":"Pod","apiVersion":"v1"},"metadata":{"name":"b1","namespace":"default"},"spec":{"containers":[{"name":"b","image":"img"}]}},
  {"typeMeta":{"kind":"Service","apiVersion":"v1"},"metadata":{"name":"b","namespace":"default"},"spec":{"selector":"app=b","port":80}}
]`
	if err := os.WriteFile(bundleFile, []byte(bundleJSON), 0644); err != nil {
		t.Fatalf("write bundleFile failed: %v", err)
	}
	code, out, errOut = runCLI(t, "apply", "--server", ts.URL, "-f", bundleFile)
	if code != 0 || !strings.Contains(out, "pods/b1 configured") || !strings.Contains(out, "services/b configured") {
		t.Fatalf("apply bundle failed (%d): out=%q err=%q", code, out, errOut)
	}
}
