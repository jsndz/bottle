package main

import (
	"context"
	"flag"
	"log"
	"os/signal"
	"syscall"

	"github.com/jsndz/bottle/app"
	"github.com/jsndz/bottle/rpc"
	"github.com/jsndz/bottle/viz"
)

type cliOptions struct {
	mode         string
	visualize    bool
	controlPlane app.ControlPlaneConfig
	worker       app.WorkerNodeConfig
}

func parseCLIOptions() cliOptions {
	var opts cliOptions
	flag.StringVar(&opts.mode, "mode", "all", "Run mode: all, control-plane, or worker")
	flag.StringVar(&opts.controlPlane.HTTPAddr, "http-addr", ":8080", "API server HTTP listen address")
	flag.StringVar(&opts.controlPlane.RPCAddr, "rpc-addr", "127.0.0.1:9090", "API server RPC listen/connect address")
	flag.StringVar(&opts.controlPlane.DNSAddr, "dns-addr", ":1053", "DNS server UDP listen address")
	flag.StringVar(&opts.controlPlane.UpstreamDNS, "upstream-dns", "8.8.8.8:53", "Upstream DNS server address")
	flag.StringVar(&opts.worker.NodeName, "node-name", app.DefaultNodeName(), "Worker node name")
	flag.StringVar(&opts.worker.WorkerAddr, "worker-addr", "127.0.0.1:9091", "Worker RPC listen address")
	flag.BoolVar(&opts.worker.EnableProxy, "enable-proxy", false, "Enable iptables Proxy on worker (requires root)")
	flag.BoolVar(&opts.visualize, "viz", true, "Record and serve cluster flow visualization")
	flag.Parse()

	opts.worker.RPCAddr = opts.controlPlane.RPCAddr
	return opts
}

func main() {
	opts := parseCLIOptions()
	if opts.mode != "all" && opts.mode != "control-plane" && opts.mode != "worker" {
		log.Fatalf("unknown --mode %q (expected all, control-plane, or worker)", opts.mode)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool := rpc.NewGlobalPool()
	if opts.visualize && opts.mode != "worker" {
		rec := viz.NewRecorder()
		opts.controlPlane.Recorder = rec
		opts.worker.Recorder = rec
	}

	if opts.mode == "all" || opts.mode == "control-plane" {
		if err := app.StartControlPlane(ctx, opts.controlPlane, pool); err != nil {
			log.Fatalf("control-plane failed: %v", err)
		}
	}
	if opts.mode == "all" || opts.mode == "worker" {
		if err := app.StartWorker(ctx, opts.worker, pool); err != nil {
			log.Fatalf("worker failed: %v", err)
		}
	}

	log.Printf("bottle running (mode=%s). Press Ctrl+C to stop.", opts.mode)
	<-ctx.Done()
	log.Println("shutting down...")
}
