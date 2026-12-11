package apiserver

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"github.com/jsndz/bottle/viz"
	"github.com/jsndz/bottle/watch"
)

// SetRecorder attaches visualization to the API server during startup.
func (s *Server) SetRecorder(r *viz.Recorder) {
	s.recorder = r
	if r != nil && s.hub != nil {
		s.hub.SetObserver(s.recordMutation)
	}
	viz.RegisterRoutes(s.httpMux, r, s.vizSnapshot)
}

func (s *Server) vizSnapshot() any {
	nodes, _ := s.nodes.ListNodes()
	pods, _ := s.pods.ListPods("")
	svcs, _ := s.services.ListServices("")
	eps, _ := s.endpoints.ListEndpoints("")
	state := map[string]any{
		"nodes":     nodes,
		"pods":      pods,
		"services":  svcs,
		"endpoints": eps,
		"kv":        s.store.Inspect("/registry/"),
	}
	s.recorder.AddSnapshotsTo(state)
	return state
}

// recordMutation runs after a registry write commits and before WatchHub offers
// the event to its watchers.
func (s *Server) recordMutation(event watch.Event) {
	mutation, ok := describeMutation(event)
	if !ok {
		return
	}
	s.recorder.Record(mutation)

	if mutation.Action == "CREATE_SERVICE" {
		var service Service
		if err := json.Unmarshal(mutation.Payload, &service); err == nil {
			s.recorder.Record(inMutationTrace(mutation, viz.FlowStep{
				From: "apiserver", To: "vip-allocator", Action: "ALLOCATE_VIP",
				Summary: "Reserved " + service.Spec.ClusterIP + " for " + service.Spec.DomainName,
				Payload: viz.MarshalPayload(service.Spec),
			}))
		}
	}

	s.recorder.Record(inMutationTrace(mutation, viz.FlowStep{
		From: "apiserver", To: "kv", Action: "KV_" + string(event.Type),
		Summary: fmt.Sprintf("Committed %s at revision %d", event.Key, event.Rev),
		Payload: viz.MarshalPayload(map[string]any{
			"key": event.Key, "revision": event.Rev,
			"value": json.RawMessage(event.Value), "previousValue": json.RawMessage(event.PrevValue),
		}),
	}))
	s.recorder.Record(inMutationTrace(mutation, viz.FlowStep{
		From: "kv", To: "watchhub", Action: "PUBLISH_" + string(event.Type),
		Summary: fmt.Sprintf("WatchHub published revision %d for %s", event.Rev, mutation.Resource),
		Payload: viz.MarshalPayload(map[string]any{"key": event.Key, "revision": event.Rev}),
	}))
}

func inMutationTrace(mutation, step viz.FlowStep) viz.FlowStep {
	step.TraceID = mutation.TraceID
	step.TraceResource = mutation.TraceResource
	step.Resource = mutation.Resource
	return step
}

func describeMutation(event watch.Event) (viz.FlowStep, bool) {
	resource, ok := strings.CutPrefix(event.Key, "/registry/")
	if !ok {
		return viz.FlowStep{}, false
	}
	kind, name, _ := strings.Cut(resource, "/")
	var kindLabel string
	switch kind {
	case "services":
		kindLabel = "SERVICE"
	case "pods":
		kindLabel = "POD"
	case "endpoints":
		kindLabel = "ENDPOINTS"
	case "nodes":
		kindLabel = "NODE"
	default:
		return viz.FlowStep{}, false
	}

	raw := event.Value
	action, verb := "UPDATE", "Updated"
	switch {
	case event.Type == watch.DELETE:
		action, verb = "DELETE", "Deleted"
		raw = event.PrevValue
	case len(event.PrevValue) == 0:
		action, verb = "CREATE", "Created"
	}

	var object, previous struct {
		Metadata Metadata `json:"metadata"`
	}
	if err := json.Unmarshal(raw, &object); err != nil {
		return viz.FlowStep{}, false
	}
	if len(event.PrevValue) != 0 {
		_ = json.Unmarshal(event.PrevValue, &previous)
	}
	uid := previous.Metadata.UID
	if uid == "" {
		uid = object.Metadata.UID
	}

	traceResource, from := resource, "client"
	if kind == "endpoints" {
		// Endpoints changes contribute to the Service recording.
		traceResource, uid, from = "services/"+name, "", "apiserver"
	}
	step := viz.FlowStep{
		TraceID: viz.TraceID(traceResource, uid), TraceResource: traceResource, Resource: resource,
		From: from, To: "apiserver", Action: action + "_" + kindLabel,
		Summary: verb + " " + resource, Payload: json.RawMessage(raw),
	}
	if action == "UPDATE" {
		switch kind {
		case "pods":
			describePodUpdate(&step, name, event.PrevValue, raw)
		case "nodes":
			if isHeartbeatUpdate(event.PrevValue, raw) {
				return viz.FlowStep{}, false
			}
		}
	}
	return step, true
}

func describePodUpdate(step *viz.FlowStep, name string, oldValue, newValue []byte) {
	var before, after Pod
	if json.Unmarshal(oldValue, &before) != nil || json.Unmarshal(newValue, &after) != nil {
		return
	}
	switch {
	case before.Spec.NodeName == "" && after.Spec.NodeName != "":
		step.From, step.Action = "apiserver", "BIND_POD"
		step.Summary = "Bound " + name + " to " + after.Spec.NodeName
	case before.Status != after.Status:
		step.From, step.Action = "apiserver", "STATUS_POD"
		step.Summary = fmt.Sprintf("%s is %s (IP %s)", name, after.Status.Phase, after.Status.PodIP)
	}
}

func isHeartbeatUpdate(oldValue, newValue []byte) bool {
	var before, after Node
	if json.Unmarshal(oldValue, &before) != nil || json.Unmarshal(newValue, &after) != nil {
		return false
	}
	before.Status.LastHeartbeat = after.Status.LastHeartbeat
	before.Metadata.ResourceVersion = after.Metadata.ResourceVersion
	return reflect.DeepEqual(before, after)
}

func (s *Server) recordPodStatusRequest(pod *Pod, update PodStatusUpdate) {
	if s.recorder == nil {
		return
	}
	resource := viz.Resource("pods", update.Namespace, update.Name)
	s.recorder.Record(viz.FlowStep{
		TraceID: viz.TraceID(resource, pod.Metadata.UID), Resource: resource,
		From: "worker", To: "apiserver", Action: "REPORT_POD_STATUS",
		Summary: "Received pod status from worker", Payload: viz.MarshalPayload(update),
	})
}

type readOperation string

const (
	readGet  readOperation = "GET"
	readList readOperation = "LIST"
)

// recordRead is called by successful API reads. The visualizer snapshot reads
// the registries directly.
func (s *Server) recordRead(operation readOperation, key string, count int, revision int64) {
	if s.recorder == nil {
		return
	}
	action := string(operation)
	summary := "Read " + key
	if operation == readList {
		summary = "Listed " + key
	}
	resource := strings.Trim(strings.TrimPrefix(key, "/registry/"), "/")
	steps := []viz.FlowStep{
		{From: "client", To: "apiserver", Action: action, Summary: summary},
		{
			From: "apiserver", To: "kv", Action: "KV_" + action,
			Summary: fmt.Sprintf("Returned %d records", count),
			Payload: viz.MarshalPayload(map[string]any{"key": key, "count": count, "revision": revision}),
		},
		{From: "apiserver", To: "client", Action: "HTTP_RESPONSE", Summary: "Returned HTTP 200"},
	}
	for _, step := range steps {
		step.TraceResource = "reads/" + resource
		step.Resource = resource
		s.recorder.Record(step)
	}
}
