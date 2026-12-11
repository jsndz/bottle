package viz

import (
	"testing"
)

func TestRecorderGroupsGenerationsAndSubscribesAtHistoryBoundary(t *testing.T) {
	rec := NewRecorder()
	service := Resource("services", "", "backend")
	first, second := TraceID(service, "first"), TraceID(service, "second")
	rec.Record(FlowStep{TraceID: first, Resource: service, Action: "CREATE"})
	rec.Record(FlowStep{TraceID: second, Resource: service, Action: "CREATE"})
	rec.Record(FlowStep{TraceID: first, Resource: service, Action: "LATE_DELETE"})

	id, history, live := rec.Subscribe()
	defer rec.Unsubscribe(id)
	if len(history) != 2 {
		t.Fatalf("got %d traces, want two resource generations", len(history))
	}

	rec.Record(FlowStep{TraceResource: service, Resource: "endpoints/default/backend", Action: "CREATE"})
	step := <-live
	if step.ID != 4 || step.TraceID != second {
		t.Fatalf("live step = %+v, want the fourth step in %s", step, second)
	}
	if len(history[1].Steps) != 1 {
		t.Fatal("recording a live event changed the history already sent to the subscriber")
	}
}

func TestRecorderRetainsOpeningAndRecentSteps(t *testing.T) {
	rec := NewRecorder()
	for i := 0; i < maxSteps+2; i++ {
		rec.Record(FlowStep{Resource: "service"})
	}
	trace := rec.Traces()[0]
	if len(trace.Steps) != maxSteps || trace.Omitted != 2 {
		t.Fatalf("retained %d and omitted %d steps", len(trace.Steps), trace.Omitted)
	}
	if trace.Steps[0].ID != 1 || trace.Steps[initialSteps].ID != initialSteps+3 || trace.Steps[maxSteps-1].ID != maxSteps+2 {
		t.Fatal("retained steps should contain the opening and newest steps in order")
	}
}
