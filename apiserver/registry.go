package apiserver

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jsndz/bottle/kv"
)

var (
	ErrNotFound       = errors.New("resource not found")
	ErrAlreadyExists  = errors.New("resource already exists")
	ErrConflict       = errors.New("resource conflict: version mismatch")
	ErrImmutableField = errors.New("immutable service field cannot be changed")
)

type Resource interface {
	GetMetaData() *Metadata
	GetTypeMeta() *TypeMeta
}

type Registry[T Resource] struct {
	store      *kv.KVStore
	resource   string
	namespaced bool
	validate   func(T) error
	defaulter  func(T)
}

func NewRegistry[T Resource](store *kv.KVStore, resource string, namespaced bool, validate func(T) error, defaulter func(T)) *Registry[T] {
	return &Registry[T]{
		store:      store,
		resource:   resource,
		namespaced: namespaced,
		validate:   validate,
		defaulter:  defaulter,
	}
}

func (r *Registry[T]) Key(meta *Metadata) string {
	if r.namespaced {
		ns := meta.Namespace
		if ns == "" {
			ns = "default"
		}
		return fmt.Sprintf("/registry/%s/%s/%s", r.resource, ns, meta.Name)
	}
	return fmt.Sprintf("/registry/%s/%s", r.resource, meta.Name)
}

func (r *Registry[T]) KeyPath(ns, name string) string {
	if r.namespaced {
		if ns == "" {
			ns = "default"
		}
		return fmt.Sprintf("/registry/%s/%s/%s", r.resource, ns, name)
	}
	return fmt.Sprintf("/registry/%s/%s", r.resource, name)
}

func (r *Registry[T]) KeyPrefix(ns string) string {
	if r.namespaced {
		if ns != "" {
			return fmt.Sprintf("/registry/%s/%s/", r.resource, ns)
		}
	}
	return fmt.Sprintf("/registry/%s/", r.resource)
}

func (r *Registry[T]) Create(obj T) (T, error) {
	if r.defaulter != nil {
		r.defaulter(obj)
	}
	if r.validate != nil {
		if err := r.validate(obj); err != nil {
			return obj, err
		}
	}

	metadata := obj.GetMetaData()
	if metadata.UID == "" {
		metadata.UID = uuid.New().String()
	}

	key := r.Key(metadata)
	if _, exists := r.store.Get(key); exists {
		return obj, ErrAlreadyExists
	}

	data, err := json.Marshal(obj)
	if err != nil {
		return obj, err
	}

	cmd, err := json.Marshal(kv.Command{
		Op:    "PUT",
		Key:   key,
		Value: string(data),
	})
	if err != nil {
		return obj, err
	}

	r.store.Apply(cmd)
	metadata.ResourceVersion = r.store.Revision()
	return obj, nil
}

func (r *Registry[T]) Get(ns, name string) (T, error) {
	var zero T
	key := r.KeyPath(ns, name)
	rec, ok := r.store.Get(key)
	if !ok {
		return zero, ErrNotFound
	}

	var obj T
	if err := json.Unmarshal(rec.Value, &obj); err != nil {
		return zero, err
	}
	obj.GetMetaData().ResourceVersion = rec.ModifiedRev
	return obj, nil
}

func (r *Registry[T]) List(ns string) ([]T, error) {
	prefix := r.KeyPrefix(ns)
	recs := r.store.GetPrefix(prefix)

	items := make([]T, 0, len(recs))
	for _, rec := range recs {
		var item T
		if err := json.Unmarshal(rec.Value, &item); err == nil {
			item.GetMetaData().ResourceVersion = rec.ModifiedRev
			items = append(items, item)
		}
	}
	return items, nil
}

func (r *Registry[T]) Update(obj T) (T, error) {
	if r.defaulter != nil {
		r.defaulter(obj)
	}
	if r.validate != nil {
		if err := r.validate(obj); err != nil {
			return obj, err
		}
	}

	metadata := obj.GetMetaData()
	key := r.Key(metadata)

	rec, ok := r.store.Get(key)
	if !ok {
		return obj, ErrNotFound
	}

	if metadata.ResourceVersion != 0 && rec.ModifiedRev != metadata.ResourceVersion {
		return obj, ErrConflict
	}

	// Manifest updates often omit server-assigned metadata. Keep the object's
	// identity stable so watch consumers can correlate changes to its creation.
	var stored struct {
		Metadata struct {
			UID string `json:"uid"`
		} `json:"metadata"`
	}
	if json.Unmarshal(rec.Value, &stored) == nil && stored.Metadata.UID != "" {
		metadata.UID = stored.Metadata.UID
	}

	data, err := json.Marshal(obj)
	if err != nil {
		return obj, err
	}

	cmd, err := json.Marshal(kv.Command{
		Op:    "PUT",
		Key:   key,
		Value: string(data),
	})
	if err != nil {
		return obj, err
	}

	r.store.Apply(cmd)
	metadata.ResourceVersion = r.store.Revision()
	return obj, nil
}

func (r *Registry[T]) Delete(ns, name string) error {
	key := r.KeyPath(ns, name)
	if _, ok := r.store.Get(key); !ok {
		return ErrNotFound
	}

	cmd, err := json.Marshal(kv.Command{
		Op:  "DELETE",
		Key: key,
	})
	if err != nil {
		return err
	}

	r.store.Apply(cmd)
	return nil
}

type PodRegistry struct {
	*Registry[*Pod]
}

func NewPodRegistry(store *kv.KVStore) *PodRegistry {
	return &PodRegistry{
		Registry: NewRegistry[*Pod](store, "pods", true, ValidatePod, DefaultPod),
	}
}

func (r *PodRegistry) ListPods(ns string) (*PodList, error) {
	pods, err := r.List(ns)
	if err != nil {
		return nil, err
	}
	items := make([]Pod, 0, len(pods))
	for _, p := range pods {
		if p != nil {
			items = append(items, *p)
		}
	}
	return &PodList{
		TypeMeta: TypeMeta{Kind: "PodList", APIVersion: "v1"},
		Metadata: ListMeta{ResourceVersion: r.store.Revision()},
		Items:    items,
	}, nil
}

type NodeRegistry struct {
	*Registry[*Node]
}

func NewNodeRegistry(store *kv.KVStore) *NodeRegistry {
	return &NodeRegistry{
		Registry: NewRegistry[*Node](store, "nodes", false, ValidateNode, DefaultNode),
	}
}

func (r *NodeRegistry) ListNodes() (*NodeList, error) {
	nodes, err := r.List("")
	if err != nil {
		return nil, err
	}
	items := make([]Node, 0, len(nodes))
	for _, n := range nodes {
		if n != nil {
			items = append(items, *n)
		}
	}
	return &NodeList{
		TypeMeta: TypeMeta{Kind: "NodeList", APIVersion: "v1"},
		Metadata: ListMeta{ResourceVersion: r.store.Revision()},
		Items:    items,
	}, nil
}

type ServiceRegistry struct {
	*Registry[*Service]
	vip *VIPAllocator
}

func NewServiceRegistry(store *kv.KVStore, vip *VIPAllocator) *ServiceRegistry {
	if vip == nil {
		vip, _ = NewVIPAllocator("10.96.0.0/16")
	}
	sr := &ServiceRegistry{
		Registry: NewRegistry(store, "services", true, ValidateService, DefaultService),
		vip:      vip,
	}
	// Seed VIPAllocator with ClusterIPs from any existing Services in the store.
	if existing, err := sr.List(""); err == nil {
		for _, svc := range existing {
			if svc != nil && svc.Spec.ClusterIP != "" {
				_ = sr.vip.AllocateIP(svc.Spec.ClusterIP)
			}
		}
	}
	return sr
}

func (r *ServiceRegistry) Create(svc *Service) (*Service, error) {
	if svc == nil {
		return r.Registry.Create(svc)
	}

	if svc.Spec.ClusterIP == "" {
		ip, err := r.vip.Allocate()
		if err != nil {
			return nil, err
		}
		svc.Spec.ClusterIP = ip
	} else {
		if err := r.vip.AllocateIP(svc.Spec.ClusterIP); err != nil {
			return nil, err
		}
	}

	created, err := r.Registry.Create(svc)
	if err != nil {
		_ = r.vip.Release(svc.Spec.ClusterIP)
		return nil, err
	}
	return created, nil
}

func (r *ServiceRegistry) Update(svc *Service) (*Service, error) {
	if svc == nil {
		return r.Registry.Update(svc)
	}
	ns := svc.Metadata.Namespace
	if ns == "" {
		ns = "default"
	}
	existing, err := r.Get(ns, svc.Metadata.Name)
	if err != nil {
		return nil, err
	}
	if svc.Spec.ClusterIP != "" && svc.Spec.ClusterIP != existing.Spec.ClusterIP {
		return nil, fmt.Errorf("%w: spec.clusterIP", ErrImmutableField)
	}
	if svc.Spec.DomainName != "" && svc.Spec.DomainName != existing.Spec.DomainName {
		return nil, fmt.Errorf("%w: spec.domainName", ErrImmutableField)
	}
	svc.Spec.ClusterIP = existing.Spec.ClusterIP
	svc.Spec.DomainName = existing.Spec.DomainName
	return r.Registry.Update(svc)
}

func (r *ServiceRegistry) Delete(ns, name string) error {
	existing, err := r.Get(ns, name)
	if err != nil {
		return err
	}
	if err := r.Registry.Delete(ns, name); err != nil {
		return err
	}
	if existing.Spec.ClusterIP != "" {
		_ = r.vip.Release(existing.Spec.ClusterIP)
	}
	return nil
}

func (r *ServiceRegistry) ListServices(ns string) (*ServiceList, error) {
	svcs, err := r.List(ns)
	if err != nil {
		return nil, err
	}
	items := make([]Service, 0, len(svcs))
	for _, s := range svcs {
		if s != nil {
			items = append(items, *s)
		}
	}
	return &ServiceList{
		TypeMeta: TypeMeta{Kind: "ServiceList", APIVersion: "v1"},
		Metadata: ListMeta{ResourceVersion: r.store.Revision()},
		Items:    items,
	}, nil
}

type EndpointsRegistry struct {
	*Registry[*Endpoints]
}

func NewEndpointsRegistry(store *kv.KVStore) *EndpointsRegistry {
	return &EndpointsRegistry{
		Registry: NewRegistry(store, "endpoints", true, ValidateEndpoints, DefaultEndpoints),
	}
}

func (r *EndpointsRegistry) ListEndpoints(ns string) (*EndpointsList, error) {
	eps, err := r.List(ns)
	if err != nil {
		return nil, err
	}
	items := make([]Endpoints, 0, len(eps))
	for _, e := range eps {
		if e != nil {
			items = append(items, *e)
		}
	}
	return &EndpointsList{
		TypeMeta: TypeMeta{Kind: "EndpointsList", APIVersion: "v1"},
		Metadata: ListMeta{ResourceVersion: r.store.Revision()},
		Items:    items,
	}, nil
}
