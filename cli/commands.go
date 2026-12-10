package cli

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"

	"github.com/jsndz/bottle/apiserver"
)

func applyManifest(server string, args []string, stdout, stderr io.Writer) error {
	var file, ns string
	if _, err := parseCommandFlags("apply", &server, &ns, stderr, func(fs *flag.FlagSet) {
		fs.StringVar(&file, "f", "", "Path to JSON manifest file")
	}, args); err != nil {
		return err
	}
	if file == "" {
		return fmt.Errorf("apply requires -f <file>")
	}

	raw, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		var items []json.RawMessage
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return err
		}
		for _, item := range items {
			if err := applySingleManifest(server, ns, item, stdout); err != nil {
				return err
			}
		}
		return nil
	}
	return applySingleManifest(server, ns, raw, stdout)
}

func applySingleManifest(server, ns string, raw []byte, stdout io.Writer) error {
	var meta struct {
		TypeMeta apiserver.TypeMeta `json:"typeMeta"`
		Metadata apiserver.Metadata `json:"metadata"`
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return err
	}
	if ns == "" {
		ns = meta.Metadata.Namespace
	}
	kind, path, err := resolveResourceEndpoint(meta.TypeMeta.Kind, ns)
	if err != nil {
		return err
	}

	collectionURL := strings.TrimRight(server, "/") + path
	status, data, err := sendJSONRequest(http.MethodPost, collectionURL, raw)
	if err != nil {
		return err
	}
	if status == http.StatusConflict && meta.Metadata.Name != "" {
		if err := updateExistingResource(collectionURL+"/"+meta.Metadata.Name, raw); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "%s/%s configured\n", kind, meta.Metadata.Name)
		return nil
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("server returned %d: %s", status, strings.TrimSpace(string(data)))
	}

	fmt.Fprintf(stdout, "%s/%s configured\n", kind, meta.Metadata.Name)
	return nil
}

func updateExistingResource(itemURL string, raw []byte) error {
	existingBody, err := sendAndRequireOK(http.MethodGet, itemURL, nil)
	if err != nil {
		return err
	}
	var existing struct {
		Metadata struct {
			ResourceVersion int64 `json:"resourceVersion"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(existingBody, &existing); err != nil {
		return err
	}

	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return err
	}
	if m, ok := doc["metadata"].(map[string]any); ok {
		m["resourceVersion"] = existing.Metadata.ResourceVersion
	}
	updatedRaw, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	_, err = sendAndRequireOK(http.MethodPut, itemURL, updatedRaw)
	return err
}

func getResources(server string, args []string, forcedKind string, stdout, stderr io.Writer) error {
	ns := "default"
	var output string
	pos, err := parseCommandFlags("get", &server, &ns, stderr, func(fs *flag.FlagSet) {
		fs.StringVar(&output, "o", "", "Output format (json)")
	}, args)
	if err != nil {
		return err
	}
	if forcedKind != "" {
		pos = append([]string{forcedKind}, pos...)
	}
	if len(pos) == 0 {
		return fmt.Errorf("get requires a resource type")
	}

	kind, path, err := resolveResourceEndpoint(pos[0], ns)
	if err != nil {
		return err
	}
	url := strings.TrimRight(server, "/") + path
	single := len(pos) > 1
	if single {
		url += "/" + pos[1]
	}

	body, err := sendAndRequireOK(http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	if output == "json" {
		var pretty bytes.Buffer
		if json.Indent(&pretty, body, "", "  ") == nil {
			fmt.Fprintln(stdout, pretty.String())
		} else {
			fmt.Fprintln(stdout, string(body))
		}
		return nil
	}
	printResourceTable(stdout, kind, single, body)
	return nil
}

func deleteResource(server string, args []string, stdout, stderr io.Writer) error {
	ns := "default"
	pos, err := parseCommandFlags("delete", &server, &ns, stderr, nil, args)
	if err != nil {
		return err
	}
	if len(pos) < 2 {
		return fmt.Errorf("delete requires <resource> <name>")
	}
	kind, path, err := resolveResourceEndpoint(pos[0], ns)
	if err != nil {
		return err
	}
	if _, err := sendAndRequireOK(http.MethodDelete, strings.TrimRight(server, "/")+path+"/"+pos[1], nil); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "%s/%s deleted\n", kind, pos[1])
	return nil
}

func fetchPodLogs(server string, args []string, stdout, stderr io.Writer) error {
	ns := "default"
	pos, err := parseCommandFlags("logs", &server, &ns, stderr, nil, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 {
		return fmt.Errorf("logs requires <pod-name>")
	}

	podURL := fmt.Sprintf("%s/api/v1/namespaces/%s/pods/%s", strings.TrimRight(server, "/"), ns, pos[0])
	if body, err := sendAndRequireOK(http.MethodGet, podURL+"/logs", nil); err == nil {
		fmt.Fprint(stdout, string(body))
		return nil
	}
	body, err := sendAndRequireOK(http.MethodGet, podURL, nil)
	if err != nil {
		return err
	}
	var pod apiserver.Pod
	_ = json.Unmarshal(body, &pod)
	fmt.Fprintf(stdout, "pod %s/%s (phase=%s, node=%s): log streaming not enabled on apiserver\n",
		pod.Metadata.Namespace, pod.Metadata.Name, pod.Status.Phase, pod.Spec.NodeName)
	return nil
}

func printResourceTable(w io.Writer, kind string, single bool, body []byte) {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	defer tw.Flush()

	switch kind {
	case "pods":
		fmt.Fprintln(tw, "NAME\tPHASE\tNODE\tIP")
		for _, p := range decodeResourceItems[apiserver.Pod](single, body) {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", p.Metadata.Name, p.Status.Phase, p.Spec.NodeName, p.Status.PodIP)
		}
	case "services":
		fmt.Fprintln(tw, "NAME\tCLUSTER-IP\tPORT\tDOMAIN")
		for _, s := range decodeResourceItems[apiserver.Service](single, body) {
			fmt.Fprintf(tw, "%s\t%s\t%d\t%s\n", s.Metadata.Name, s.Spec.ClusterIP, s.Spec.Port, s.Spec.DomainName)
		}
	case "endpoints":
		fmt.Fprintln(tw, "NAME\tENDPOINTS")
		for _, ep := range decodeResourceItems[apiserver.Endpoints](single, body) {
			fmt.Fprintf(tw, "%s\t%s\n", ep.Metadata.Name, strings.Join(ep.Subsets, ","))
		}
	case "nodes":
		fmt.Fprintln(tw, "NAME\tREADY\tADDRESS\tCPU\tMEMORY")
		for _, n := range decodeResourceItems[apiserver.Node](single, body) {
			fmt.Fprintf(tw, "%s\t%v\t%s\t%d\t%d\n", n.Metadata.Name, n.IsReady(), n.Spec.Address, n.Status.Capacity.CPU, n.Status.Capacity.Memory)
		}
	}
}
