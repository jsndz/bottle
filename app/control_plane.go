package app

import (
	"context"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/jsndz/bottle/apiserver"
	controllerruntime "github.com/jsndz/bottle/controller-runtime"
	"github.com/jsndz/bottle/kv"
	"github.com/jsndz/bottle/network"
	"github.com/jsndz/bottle/rpc"
	"github.com/jsndz/bottle/scheduler"
	"github.com/jsndz/bottle/viz"
	"github.com/jsndz/bottle/watch"
)

// ControlPlaneConfig configures the control-plane services.
type ControlPlaneConfig struct {
	HTTPAddr    string
	RPCAddr     string
	DNSAddr     string
	UpstreamDNS string
	Recorder    *viz.Recorder
}

// StartControlPlane boots the API server, scheduler, controllers, and DNS server.
func StartControlPlane(ctx context.Context, cfg ControlPlaneConfig, pool *rpc.GlobalPool) error {
	if err := startAPIServer(ctx, cfg.HTTPAddr, cfg.RPCAddr, cfg.Recorder); err != nil {
		return err
	}
	if err := startScheduler(ctx, cfg.RPCAddr, pool, cfg.Recorder); err != nil {
		return err
	}
	if err := startControllers(ctx, cfg.RPCAddr, pool, cfg.Recorder); err != nil {
		return err
	}
	if err := startDNSServer(ctx, cfg.DNSAddr, cfg.UpstreamDNS, cfg.RPCAddr, pool, cfg.Recorder); err != nil {
		return err
	}

	log.Printf("control-plane started (http=%s, rpc=%s, dns=%s)", cfg.HTTPAddr, cfg.RPCAddr, cfg.DNSAddr)
	return nil
}

func startAPIServer(ctx context.Context, httpAddr, rpcAddr string, rec *viz.Recorder) error {
	store := kv.NewKVStore()
	hub := watch.NewWatchHub()
	store.SetEventCallback(hub.Publish)

	apiServer := apiserver.NewServer(httpAddr, store, hub)
	if rec != nil {
		apiServer.SetRecorder(rec)
	}
	rpcServer := rpc.NewServer("0")
	apiServer.RegisterRPC(rpcServer)

	lis, err := net.Listen("tcp", rpcAddr)
	if err != nil {
		return fmt.Errorf("listen rpc %s: %w", rpcAddr, err)
	}

	go func() {
		<-ctx.Done()
		lis.Close()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		apiServer.Shutdown(shutdownCtx)
		hub.Close()
	}()
	go func() { rpcServer.ServeListener(lis) }()
	go func() { apiServer.Start() }()
	return nil
}

func startScheduler(ctx context.Context, rpcAddr string, pool *rpc.GlobalPool, rec *viz.Recorder) error {
	sched := scheduler.NewScheduler(rpcAddr, pool)
	sched.Recorder = rec
	if err := sched.Start(ctx); err != nil {
		return fmt.Errorf("start scheduler: %w", err)
	}
	go func() {
		<-ctx.Done()
		sched.Stop()
	}()
	return nil
}

func startControllers(ctx context.Context, rpcAddr string, pool *rpc.GlobalPool, rec *viz.Recorder) error {
	mgr := controllerruntime.NewManager(rpcAddr, pool)
	nodeCtrl := controllerruntime.NewNodeController(rpcAddr, pool, 15*time.Second)
	epCtrl, epRec := controllerruntime.NewEndpointsController(rpcAddr, pool)
	epRec.Recorder = rec
	mgr.Add(nodeCtrl)
	mgr.Add(epCtrl)

	if err := mgr.Start(ctx); err != nil {
		return fmt.Errorf("start controller manager: %w", err)
	}
	if err := epRec.WatchPods(ctx, epCtrl.Queue()); err != nil {
		return fmt.Errorf("start pod watcher: %w", err)
	}
	go func() {
		<-ctx.Done()
		mgr.Stop()
	}()
	return nil
}

func startDNSServer(ctx context.Context, dnsAddr, upstreamDNS, rpcAddr string, pool *rpc.GlobalPool, rec *viz.Recorder) error {
	dns := network.NewDNSServer(dnsAddr, upstreamDNS, rpc.NewClient(rpcAddr, pool))
	if rec != nil {
		dns.SetRecorder(rec)
	}
	if err := dns.Start(ctx); err != nil {
		return fmt.Errorf("start dns: %w", err)
	}
	go func() {
		<-ctx.Done()
		dns.Close()
	}()
	return nil
}
