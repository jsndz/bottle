package controllerruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/jsndz/bottle/apiserver"
	"github.com/jsndz/bottle/rpc"
	"github.com/jsndz/bottle/viz"
	"github.com/jsndz/bottle/watch"
)

// EndpointsReconciler watches Services and Pods and keeps Endpoints synced.
type EndpointsReconciler struct {
	ApiServer *rpc.Client
	Recorder  *viz.Recorder
}

func NewEndpointsReconciler(client *rpc.Client) *EndpointsReconciler {
	return &EndpointsReconciler{ApiServer: client}
}

func (r *EndpointsReconciler) call(ctx context.Context, method string, payload []byte) ([]byte, error) {
	msg, err := r.ApiServer.Call(ctx, method, payload, nil)
	if err != nil {
		return nil, err
	}
	if msg.Error != "" {
		return nil, fmt.Errorf("%s: %s", method, msg.Error)
	}
	return msg.Payload, nil
}

func isNotFound(err error) bool {
	return err != nil && strings.Contains(err.Error(), apiserver.ErrNotFound.Error())
}

func (r *EndpointsReconciler) Reconcile(ctx context.Context, req Request) (Result, error) {
	if r.ApiServer == nil || req.Name == "" {
		return Result{}, nil
	}
	ns := req.Namespace
	if ns == "" {
		ns = "default"
	}

	keyPayload, _ := json.Marshal(map[string]string{
		"namespace": ns,
		"name":      req.Name,
	})

	svcPayload, err := r.call(ctx, "service.get", keyPayload)
	if err != nil {
		if isNotFound(err) {
			if _, delErr := r.call(ctx, "endpoints.delete", keyPayload); delErr != nil && !isNotFound(delErr) {
				return Result{}, delErr
			}
			return Result{}, nil
		}
		return Result{}, err
	}

	var svc apiserver.Service
	if err := json.Unmarshal(svcPayload, &svc); err != nil {
		return Result{}, err
	}

	podPayload, err := r.call(ctx, "pod.list", []byte(ns))
	if err != nil {
		return Result{}, err
	}

	var podList apiserver.PodList
	if err := json.Unmarshal(podPayload, &podList); err != nil {
		return Result{}, err
	}

	targetPort := svc.Spec.TargetPort
	if targetPort == 0 {
		targetPort = svc.Spec.Port
	}

	var desiredSubsets []string
	var related []string
	for _, pod := range podList.Items {
		if pod.IsRunning() && pod.Status.PodIP != "" && matchesSelector(pod.Metadata.Labels, svc.Spec.Selector) {
			desiredSubsets = append(desiredSubsets, fmt.Sprintf("%s:%d", pod.Status.PodIP, targetPort))
			if r.Recorder != nil {
				resource := viz.Resource("pods", pod.Metadata.Namespace, pod.Metadata.Name)
				if id := viz.TraceID(resource, pod.Metadata.UID); id != "" {
					related = append(related, id)
				}
			}
		}
	}
	slices.Sort(desiredSubsets)

	epPayload, err := r.call(ctx, "endpoints.get", keyPayload)
	if err != nil {
		if !isNotFound(err) {
			return Result{}, err
		}
		payload, _ := json.Marshal(apiserver.Endpoints{
			TypeMeta: apiserver.TypeMeta{Kind: "Endpoints", APIVersion: "v1"},
			Metadata: apiserver.Metadata{Name: svc.Metadata.Name, Namespace: ns},
			Subsets:  desiredSubsets,
		})
		r.recordSelection(svc, desiredSubsets, related)
		_, err := r.call(ctx, "endpoints.create", payload)
		return Result{}, err
	}

	var ep apiserver.Endpoints
	if err := json.Unmarshal(epPayload, &ep); err != nil {
		return Result{}, err
	}
	if slices.Equal(ep.Subsets, desiredSubsets) {
		return Result{}, nil
	}

	ep.Subsets = desiredSubsets
	payload, _ := json.Marshal(ep)
	r.recordSelection(svc, desiredSubsets, related)
	_, err = r.call(ctx, "endpoints.update", payload)
	return Result{}, err
}

func (r *EndpointsReconciler) recordSelection(svc apiserver.Service, targets, related []string) {
	if r.Recorder == nil {
		return
	}
	resource := viz.Resource("services", svc.Metadata.Namespace, svc.Metadata.Name)
	r.Recorder.Record(viz.FlowStep{
		TraceID: viz.TraceID(resource, svc.Metadata.UID), TraceResource: resource,
		Resource: viz.Resource("endpoints", svc.Metadata.Namespace, svc.Metadata.Name),
		From:     "endpoints-ctrl", To: "apiserver", Action: "SELECT_ENDPOINTS",
		Summary: fmt.Sprintf("Matched %d running pods for %s", len(targets), svc.Spec.Selector),
		Payload: viz.MarshalPayload(map[string]any{"selector": svc.Spec.Selector, "targets": targets}),
		Related: related,
	})
}

func (r *EndpointsReconciler) recordServiceWatch(event watch.Event) {
	if r.Recorder == nil {
		return
	}
	raw := event.Value
	if event.Type == watch.DELETE {
		raw = event.PrevValue
	}
	var svc apiserver.Service
	if json.Unmarshal(raw, &svc) != nil {
		return
	}
	resource := viz.Resource("services", svc.Metadata.Namespace, svc.Metadata.Name)
	r.Recorder.Record(viz.FlowStep{
		TraceID: viz.TraceID(resource, svc.Metadata.UID), Resource: resource,
		From: "watchhub", To: "endpoints-ctrl", Action: "WATCH_SERVICE",
		Summary: "Queued reconciliation after Service " + string(event.Type),
	})
}

// WatchPods streams Pod watch events and enqueues Services in the affected namespace.
func (r *EndpointsReconciler) WatchPods(ctx context.Context, queue *WorkQueue) error {
	if r.ApiServer == nil || queue == nil {
		return nil
	}
	ch, err := r.ApiServer.StartStream(ctx, "watch.resource", []byte("/registry/pods/"), nil)
	if err != nil {
		return err
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				var ev watch.Event
				ns := ""
				if err := json.Unmarshal(msg.Payload, &ev); err == nil && ev.Key != "" {
					ns = parseKey(ev.Key).Namespace
				}
				svcPayload, err := r.call(ctx, "service.list", []byte(ns))
				if err != nil {
					continue
				}
				var svcList apiserver.ServiceList
				if err := json.Unmarshal(svcPayload, &svcList); err != nil {
					continue
				}
				for _, svc := range svcList.Items {
					queue.Add("/registry/services/" + svc.Metadata.Namespace + "/" + svc.Metadata.Name)
				}
			}
		}
	}()
	return nil
}

func NewEndpointsController(addr string, pool *rpc.GlobalPool) (*Controller, *EndpointsReconciler) {
	var client *rpc.Client
	if pool != nil && addr != "" {
		client = rpc.NewClient(addr, pool)
	}
	rec := NewEndpointsReconciler(client)
	ctrl := NewController("endpoints-controller", "/registry/services/", addr, pool, rec)
	ctrl.onWatchEvent = rec.recordServiceWatch
	return ctrl, rec
}

func matchesSelector(labels map[string]string, selector string) bool {
	if selector == "" {
		return false
	}
	for _, part := range strings.Split(selector, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			return false
		}
		if labels[strings.TrimSpace(k)] != strings.TrimSpace(v) {
			return false
		}
	}
	return true
}
