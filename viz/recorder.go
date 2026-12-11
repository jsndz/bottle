package viz

import (
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	maxTraces        = 50
	maxSteps         = 256
	initialSteps     = 32
	subscriberBuffer = 128
)

// FlowStep is an observed action by or between Bottle components.
type FlowStep struct {
	ID            int64           `json:"id"`
	TraceID       string          `json:"traceId"`
	TraceResource string          `json:"traceResource"`
	Timestamp     int64           `json:"timestamp"`
	From          string          `json:"from"`
	To            string          `json:"to"`
	Action        string          `json:"action"`
	Resource      string          `json:"resource"`
	Summary       string          `json:"summary"`
	Payload       json.RawMessage `json:"payload,omitempty"`
	Related       []string        `json:"related,omitempty"`
}

type Trace struct {
	ID      string     `json:"id"`
	Title   string     `json:"title"`
	Steps   []FlowStep `json:"steps"`
	Omitted int        `json:"omitted"`
}

type Recorder struct {
	mu        sync.Mutex
	nextID    int64
	nextSubID int64
	traces    []Trace // newest activity first
	subs      map[int64]chan FlowStep
	snapshots map[string]func() any
}

func NewRecorder() *Recorder {
	return &Recorder{
		subs:      make(map[int64]chan FlowStep),
		snapshots: make(map[string]func() any),
	}
}

// Resource identifies a namespaced cluster object.
func Resource(kind, namespace, name string) string {
	if namespace == "" {
		namespace = "default"
	}
	return kind + "/" + namespace + "/" + name
}

func TraceID(resource, uid string) string {
	if uid == "" {
		return ""
	}
	return resource + "#" + uid
}

// Record assigns an ordered event ID and stores the step before broadcasting it.
func (r *Recorder) Record(step FlowStep) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	r.nextID++
	step.ID = r.nextID
	step.Timestamp = time.Now().UnixMilli()
	if step.TraceResource == "" {
		step.TraceResource = step.Resource
	}
	if step.TraceID == "" {
		step.TraceID = r.resolveTraceIDLocked(step.TraceResource)
	}

	r.appendStepLocked(step)
	r.broadcastStepLocked(step)
}

// Without a UID, associate the step with the most recently created retained
// generation of the resource. The first step survives retention trimming.
func (r *Recorder) resolveTraceIDLocked(resource string) string {
	traceID := resource
	var newestFirstStep int64
	for _, trace := range r.traces {
		traceResource, _, _ := strings.Cut(trace.ID, "#")
		if traceResource == resource && trace.Steps[0].ID > newestFirstStep {
			newestFirstStep = trace.Steps[0].ID
			traceID = trace.ID
		}
	}
	return traceID
}

func (r *Recorder) appendStepLocked(step FlowStep) {
	trace := Trace{ID: step.TraceID, Title: step.TraceResource}
	for i, candidate := range r.traces {
		if candidate.ID == step.TraceID {
			trace = candidate
			r.traces = slices.Delete(r.traces, i, i+1)
			break
		}
	}
	if len(trace.Steps) == maxSteps {
		trace.Steps = slices.Delete(trace.Steps, initialSteps, initialSteps+1)
		trace.Omitted++
	}
	trace.Steps = append(trace.Steps, step)
	r.traces = slices.Insert(r.traces, 0, trace)
	if len(r.traces) > maxTraces {
		r.traces = slices.Delete(r.traces, maxTraces, len(r.traces))
	}
}

func (r *Recorder) broadcastStepLocked(step FlowStep) {
	for id, ch := range r.subs {
		select {
		case ch <- step:
		default:
			// Reconnect with a fresh history instead of silently skipping events.
			r.unsubscribeLocked(id)
		}
	}
}

func (r *Recorder) tracesLocked() []Trace {
	out := make([]Trace, len(r.traces))
	for i, trace := range r.traces {
		out[i] = trace
		out[i].Steps = slices.Clone(trace.Steps)
	}
	return out
}

func (r *Recorder) Traces() []Trace {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tracesLocked()
}

// Subscribe captures history at the same boundary as the live subscription.
func (r *Recorder) Subscribe() (int64, []Trace, <-chan FlowStep) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextSubID++
	id := r.nextSubID
	ch := make(chan FlowStep, subscriberBuffer)
	r.subs[id] = ch
	return id, r.tracesLocked(), ch
}

func (r *Recorder) Unsubscribe(id int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unsubscribeLocked(id)
}

func (r *Recorder) unsubscribeLocked(id int64) {
	if ch, ok := r.subs[id]; ok {
		delete(r.subs, id)
		close(ch)
	}
}

func (r *Recorder) AddSnapshot(name string, read func() any) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.snapshots[name] = read
}

func (r *Recorder) AddSnapshotsTo(state map[string]any) {
	r.mu.Lock()
	sources := make(map[string]func() any, len(r.snapshots))
	for name, read := range r.snapshots {
		sources[name] = read
	}
	r.mu.Unlock()
	for name, read := range sources {
		state[name] = read()
	}
}

func MarshalPayload(v any) json.RawMessage {
	data, _ := json.Marshal(v)
	return data
}
