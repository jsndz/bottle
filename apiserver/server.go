package apiserver

import (
	"context"
	"net/http"

	"github.com/jsndz/bottle/kv"
	"github.com/jsndz/bottle/watch"
)

type Server struct {
	httpServer *http.Server
	pods       *PodRegistry
	nodes      *NodeRegistry
	services   *ServiceRegistry
	endpoints  *EndpointsRegistry
	hub        *watch.WatchHub
}

func NewServer(addr string, store *kv.KVStore, hub *watch.WatchHub) *Server {
	vip, _ := NewVIPAllocator("10.96.0.0/16")
	s := &Server{
		pods:      NewPodRegistry(store),
		nodes:     NewNodeRegistry(store),
		services:  NewServiceRegistry(store, vip),
		endpoints: NewEndpointsRegistry(store),
		hub:       hub,
	}

	mux := http.NewServeMux()
	s.registerRoutes(mux)

	s.httpServer = &http.Server{
		Addr:    addr,
		Handler: mux,
	}
	return s
}

func (s *Server) registerRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/v1/namespaces/{ns}/pods", s.handleCreatePod)
	mux.HandleFunc("GET /api/v1/namespaces/{ns}/pods/{name}", s.handleGetPod)
	mux.HandleFunc("GET /api/v1/namespaces/{ns}/pods", s.handleListOrWatchPods)
	mux.HandleFunc("PUT /api/v1/namespaces/{ns}/pods/{name}", s.handleUpdatePod)
	mux.HandleFunc("DELETE /api/v1/namespaces/{ns}/pods/{name}", s.handleDeletePod)
	mux.HandleFunc("POST /api/v1/namespaces/{ns}/pods/{name}/binding", s.handleBindPod)

	mux.HandleFunc("POST /api/v1/nodes", s.handleCreateNode)
	mux.HandleFunc("GET /api/v1/nodes/{name}", s.handleGetNode)
	mux.HandleFunc("GET /api/v1/nodes", s.handleListOrWatchNodes)
	mux.HandleFunc("PUT /api/v1/nodes/{name}", s.handleUpdateNode)
	mux.HandleFunc("DELETE /api/v1/nodes/{name}", s.handleDeleteNode)

	mux.HandleFunc("POST /api/v1/namespaces/{ns}/services", s.handleCreateService)
	mux.HandleFunc("GET /api/v1/namespaces/{ns}/services/{name}", s.handleGetService)
	mux.HandleFunc("GET /api/v1/namespaces/{ns}/services", s.handleListOrWatchServices)
	mux.HandleFunc("PUT /api/v1/namespaces/{ns}/services/{name}", s.handleUpdateService)
	mux.HandleFunc("DELETE /api/v1/namespaces/{ns}/services/{name}", s.handleDeleteService)

	mux.HandleFunc("POST /api/v1/namespaces/{ns}/endpoints", s.handleCreateEndpoints)
	mux.HandleFunc("GET /api/v1/namespaces/{ns}/endpoints/{name}", s.handleGetEndpoints)
	mux.HandleFunc("GET /api/v1/namespaces/{ns}/endpoints", s.handleListOrWatchEndpoints)
	mux.HandleFunc("PUT /api/v1/namespaces/{ns}/endpoints/{name}", s.handleUpdateEndpoints)
	mux.HandleFunc("DELETE /api/v1/namespaces/{ns}/endpoints/{name}", s.handleDeleteEndpoints)
}

func (s *Server) Start() error {
	return s.httpServer.ListenAndServe()
}

func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpServer.Shutdown(ctx)
}

func (s *Server) Pods() *PodRegistry {
	return s.pods
}

func (s *Server) Nodes() *NodeRegistry {
	return s.nodes
}

func (s *Server) Services() *ServiceRegistry {
	return s.services
}

func (s *Server) Endpoints() *EndpointsRegistry {
	return s.endpoints
}

func (s *Server) Handler() http.Handler {
	return s.httpServer.Handler
}
