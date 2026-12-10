package cli

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

const defaultAPIServer = "http://127.0.0.1:8080"

// Run executes the bottlectl CLI command and returns a process exit code.
func Run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "Usage: bottlectl <apply|get|delete|nodes|logs> [flags]")
		return 1
	}

	server := os.Getenv("BOTTLE_APISERVER")
	if server == "" {
		server = defaultAPIServer
	}

	var err error
	switch args[0] {
	case "apply":
		err = applyManifest(server, args[1:], stdout, stderr)
	case "get":
		err = getResources(server, args[1:], "", stdout, stderr)
	case "nodes":
		err = getResources(server, args[1:], "nodes", stdout, stderr)
	case "delete":
		err = deleteResource(server, args[1:], stdout, stderr)
	case "logs":
		err = fetchPodLogs(server, args[1:], stdout, stderr)
	case "-h", "--help", "help":
		fmt.Fprintln(stdout, "Usage: bottlectl <apply|get|delete|nodes|logs> [flags]")
		return 0
	default:
		err = fmt.Errorf("unknown command %q", args[0])
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func parseCommandFlags(name string, server, ns *string, stderr io.Writer, addFlags func(*flag.FlagSet), args []string) ([]string, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(server, "server", *server, "API server base URL")
	if ns != nil {
		fs.StringVar(ns, "n", *ns, "Namespace")
		fs.StringVar(ns, "namespace", *ns, "Namespace")
	}
	if addFlags != nil {
		addFlags(fs)
	}
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	return fs.Args(), nil
}

func resolveResourceEndpoint(resource, namespace string) (kind string, path string, err error) {
	if namespace == "" {
		namespace = "default"
	}
	switch strings.ToLower(resource) {
	case "pod", "pods":
		return "pods", "/api/v1/namespaces/" + namespace + "/pods", nil
	case "service", "services", "svc":
		return "services", "/api/v1/namespaces/" + namespace + "/services", nil
	case "endpoints", "endpoint", "ep":
		return "endpoints", "/api/v1/namespaces/" + namespace + "/endpoints", nil
	case "node", "nodes":
		return "nodes", "/api/v1/nodes", nil
	default:
		return "", "", fmt.Errorf("unknown resource %q", resource)
	}
}
