package network

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/jsndz/bottle/apiserver"
	"github.com/jsndz/bottle/rpc"
	pb "github.com/jsndz/bottle/rpc/proto"
	"github.com/jsndz/bottle/viz"
	"github.com/jsndz/bottle/watch"
)

const bottleServicesChain = "BOTTLE-SERVICES"

// IPTablesRunner executes iptables commands (abstracted for unit testing without root).
type IPTablesRunner interface {
	Run(args ...string) error
}

type execIPTablesRunner struct{}

func (execIPTablesRunner) Run(args ...string) error {
	fullArgs := append([]string{"-t", "nat"}, args...)
	if out, err := exec.Command("iptables", fullArgs...).CombinedOutput(); err != nil {
		return fmt.Errorf("iptables %v: %w (%s)", fullArgs, err, string(out))
	}
	return nil
}

type proxyRules struct {
	Chain     string     `json:"chain"`
	ClusterIP string     `json:"clusterIP"`
	Port      int        `json:"port"`
	Commands  [][]string `json:"commands"`
	uid       string
}

// Proxy watches Services and Endpoints and reconciles iptables NAT rules.
type Proxy struct {
	client        *rpc.Client
	runner        IPTablesRunner
	mu            sync.Mutex
	services      map[string]apiserver.Service
	endpoints     map[string]apiserver.Endpoints
	managedChains map[string]bool
	cancel        context.CancelFunc
	recorder      *viz.Recorder
	installed     map[string]proxyRules
}

func (p *Proxy) SetRecorder(r *viz.Recorder) {
	p.mu.Lock()
	p.recorder = r
	p.mu.Unlock()
	r.AddSnapshot("iptables", p.snapshot)
}

func NewProxy(client *rpc.Client, runner IPTablesRunner) *Proxy {
	if runner == nil {
		runner = execIPTablesRunner{}
	}
	return &Proxy{
		client:        client,
		runner:        runner,
		services:      make(map[string]apiserver.Service),
		endpoints:     make(map[string]apiserver.Endpoints),
		managedChains: make(map[string]bool),
		installed:     make(map[string]proxyRules),
	}
}

func resourceKey(ns, name string) string {
	if ns == "" {
		ns = "default"
	}
	return ns + "/" + name
}

func serviceChainName(key string) string {
	sum := sha256.Sum256([]byte(key))
	return "BOTTLE-SVC-" + hex.EncodeToString(sum[:6])
}

// Start syncs initial Services/Endpoints, begins watching for changes, and reconciles iptables.
func (p *Proxy) Start(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	p.mu.Lock()
	p.cancel = cancel
	p.mu.Unlock()

	if p.client != nil {
		if err := p.syncAll(runCtx); err != nil {
			_ = p.Close()
			return err
		}
		if err := p.Watch(runCtx); err != nil {
			_ = p.Close()
			return err
		}
	}
	return p.Update()
}

// Watch subscribes to Service and Endpoints watch streams and updates iptables on changes.
func (p *Proxy) Watch(ctx context.Context) error {
	svcCh, err := p.client.StartStream(ctx, "watch.resource", []byte("/registry/services/"), nil)
	if err != nil {
		return err
	}
	epCh, err := p.client.StartStream(ctx, "watch.resource", []byte("/registry/endpoints/"), nil)
	if err != nil {
		return err
	}
	go p.watchLoop(ctx, svcCh, true)
	go p.watchLoop(ctx, epCh, false)
	return nil
}

func (p *Proxy) Close() error {
	p.mu.Lock()
	if p.cancel != nil {
		p.cancel()
		p.cancel = nil
	}
	p.mu.Unlock()
	return nil
}

// Update reconciles iptables NAT rules for ClusterIP:Port -> []PodIP:TargetPort.
func (p *Proxy) Update() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	_ = p.runner.Run("-N", bottleServicesChain)
	for _, hook := range []string{"PREROUTING", "OUTPUT"} {
		if err := p.runner.Run("-C", hook, "-j", bottleServicesChain); err != nil {
			if err := p.runner.Run("-A", hook, "-j", bottleServicesChain); err != nil {
				return err
			}
		}
	}
	if err := p.runner.Run("-F", bottleServicesChain); err != nil {
		return err
	}

	previous := p.installed
	if p.recorder != nil {
		p.installed = make(map[string]proxyRules)
	}
	for chain := range p.managedChains {
		_ = p.runner.Run("-F", chain)
		_ = p.runner.Run("-X", chain)
		delete(p.managedChains, chain)
	}

	keys := make([]string, 0, len(p.services))
	for k := range p.services {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	for _, k := range keys {
		svc := p.services[k]
		ep := p.endpoints[k]
		if svc.Spec.ClusterIP == "" || svc.Spec.Port <= 0 || len(ep.Subsets) == 0 {
			continue
		}

		chain := serviceChainName(k)
		_ = p.runner.Run("-N", chain)
		if err := p.runner.Run("-F", chain); err != nil {
			return err
		}
		p.managedChains[chain] = true

		jump := []string{
			"-A", bottleServicesChain,
			"-d", svc.Spec.ClusterIP + "/32",
			"-p", "tcp", "--dport", strconv.Itoa(svc.Spec.Port),
			"-j", chain,
		}
		if err := p.runner.Run(jump...); err != nil {
			return err
		}

		rules := proxyRules{Chain: chain, ClusterIP: svc.Spec.ClusterIP, Port: svc.Spec.Port, uid: svc.Metadata.UID}
		if p.recorder != nil {
			rules.Commands = append(rules.Commands, append([]string{"iptables", "-t", "nat"}, jump...))
			p.installed[k] = rules
		}

		n := len(ep.Subsets)
		for i, target := range ep.Subsets {
			args := []string{"-A", chain, "-p", "tcp"}
			if i < n-1 {
				args = append(args, "-m", "statistic", "--mode", "random", "--probability", fmt.Sprintf("%.5f", 1.0/float64(n-i)))
			}
			args = append(args, "-j", "DNAT", "--to-destination", target)
			if err := p.runner.Run(args...); err != nil {
				return err
			}
			if p.recorder != nil {
				rules.Commands = append(rules.Commands, append([]string{"iptables", "-t", "nat"}, args...))
				p.installed[k] = rules
			}
		}
		if p.recorder != nil {
			p.recordRules(k, rules, "PROGRAM_IPTABLES",
				fmt.Sprintf("%s:%d → [%s]", svc.Spec.ClusterIP, svc.Spec.Port, strings.Join(ep.Subsets, ", ")))
		}
	}
	for key, rules := range previous {
		if _, exists := p.installed[key]; !exists {
			p.recordRules(key, rules, "REMOVE_IPTABLES", "Removed routing through "+rules.Chain)
		}
	}
	return nil
}

func (p *Proxy) recordRules(key string, rules proxyRules, action, summary string) {
	resource := "services/" + key
	p.recorder.Record(viz.FlowStep{
		TraceID: viz.TraceID(resource, rules.uid), Resource: resource,
		From: "proxy", To: "iptables", Action: action, Summary: summary,
		Payload: viz.MarshalPayload(rules),
	})
}

func (p *Proxy) snapshot() any {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make(map[string]proxyRules, len(p.installed))
	for key, rules := range p.installed {
		out[key] = rules
	}
	return out
}

func (p *Proxy) syncAll(ctx context.Context) error {
	svcMsg, err := p.client.Call(ctx, "service.list", []byte(""), nil)
	if err != nil || svcMsg.Error != "" {
		return fmt.Errorf("service.list: %v %s", err, svcMsg.GetError())
	}
	epMsg, err := p.client.Call(ctx, "endpoints.list", []byte(""), nil)
	if err != nil || epMsg.Error != "" {
		return fmt.Errorf("endpoints.list: %v %s", err, epMsg.GetError())
	}

	var svcList apiserver.ServiceList
	if err := json.Unmarshal(svcMsg.Payload, &svcList); err != nil {
		return err
	}
	var epList apiserver.EndpointsList
	if err := json.Unmarshal(epMsg.Payload, &epList); err != nil {
		return err
	}

	p.mu.Lock()
	for _, svc := range svcList.Items {
		p.services[resourceKey(svc.Metadata.Namespace, svc.Metadata.Name)] = svc
	}
	for _, ep := range epList.Items {
		p.endpoints[resourceKey(ep.Metadata.Namespace, ep.Metadata.Name)] = ep
	}
	p.mu.Unlock()
	return nil
}

func (p *Proxy) watchLoop(ctx context.Context, ch <-chan *pb.Message, isService bool) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			var ev watch.Event
			if err := json.Unmarshal(msg.Payload, &ev); err != nil {
				continue
			}
			raw := ev.Value
			if ev.Type == watch.DELETE {
				raw = ev.PrevValue
			}
			p.mu.Lock()
			if isService {
				var svc apiserver.Service
				if json.Unmarshal(raw, &svc) == nil {
					k := resourceKey(svc.Metadata.Namespace, svc.Metadata.Name)
					p.recordWatch(ev, k, svc.Metadata.UID)
					if ev.Type == watch.DELETE {
						delete(p.services, k)
					} else {
						p.services[k] = svc
					}
				}
			} else {
				var ep apiserver.Endpoints
				if json.Unmarshal(raw, &ep) == nil {
					k := resourceKey(ep.Metadata.Namespace, ep.Metadata.Name)
					p.recordWatch(ev, k, p.services[k].Metadata.UID)
					if ev.Type == watch.DELETE {
						delete(p.endpoints, k)
					} else {
						p.endpoints[k] = ep
					}
				}
			}
			p.mu.Unlock()
			if err := p.Update(); err != nil {
				p.mu.Lock()
				if p.recorder != nil {
					resource := strings.TrimPrefix(ev.Key, "/registry/")
					service := strings.Replace(resource, "endpoints/", "services/", 1)
					p.recorder.Record(viz.FlowStep{
						TraceResource: service, Resource: resource, From: "proxy", To: "iptables",
						Action: "IPTABLES_ERROR", Summary: err.Error(),
					})
				}
				p.mu.Unlock()
			}
		}
	}
}

func (p *Proxy) recordWatch(ev watch.Event, key, uid string) {
	if p.recorder == nil {
		return
	}
	service := "services/" + key
	resource := strings.TrimPrefix(ev.Key, "/registry/")
	p.recorder.Record(viz.FlowStep{
		TraceID: viz.TraceID(service, uid), TraceResource: service, Resource: resource,
		From: "watchhub", To: "proxy", Action: "WATCH_" + string(ev.Type),
		Summary: "Received change to " + resource,
	})
}
