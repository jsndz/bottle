package app

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/jsndz/bottle/network"
	"github.com/jsndz/bottle/rpc"
	"github.com/jsndz/bottle/viz"
	"github.com/jsndz/bottle/worker"
)

// WorkerNodeConfig configures the worker node agent and optional iptables proxy.
type WorkerNodeConfig struct {
	NodeName    string
	RPCAddr     string
	WorkerAddr  string
	EnableProxy bool
	Recorder    *viz.Recorder
}

// StartWorker boots the worker agent and (optionally) the iptables service proxy.
func StartWorker(ctx context.Context, cfg WorkerNodeConfig, pool *rpc.GlobalPool) error {
	if err := startWorkerAgent(ctx, cfg, pool); err != nil {
		return err
	}
	if cfg.EnableProxy {
		if err := startServiceProxy(ctx, cfg.RPCAddr, pool, cfg.Recorder); err != nil {
			return err
		}
	}

	log.Printf("worker started (node=%s, addr=%s, proxy=%v)", cfg.NodeName, cfg.WorkerAddr, cfg.EnableProxy)
	return nil
}

func startWorkerAgent(ctx context.Context, cfg WorkerNodeConfig, pool *rpc.GlobalPool) error {
	w := worker.NewWorker(worker.WorkerConfig{
		NodeName:      cfg.NodeName,
		APIServerAddr: cfg.RPCAddr,
		ListenAddr:    cfg.WorkerAddr,
	}, pool)
	w.Recorder = cfg.Recorder
	if err := w.Start(ctx); err != nil {
		return fmt.Errorf("start worker: %w", err)
	}
	go func() {
		<-ctx.Done()
		w.Stop()
	}()
	return nil
}

func startServiceProxy(ctx context.Context, rpcAddr string, pool *rpc.GlobalPool, rec *viz.Recorder) error {
	p := network.NewProxy(rpc.NewClient(rpcAddr, pool), nil)
	if rec != nil {
		p.SetRecorder(rec)
	}
	if err := p.Start(ctx); err != nil {
		return fmt.Errorf("start proxy: %w", err)
	}
	go func() {
		<-ctx.Done()
		p.Close()
	}()
	return nil
}

// DefaultNodeName returns the machine hostname or "worker-1" as a fallback.
func DefaultNodeName() string {
	if h, err := os.Hostname(); err == nil && h != "" {
		return h
	}
	return "worker-1"
}
