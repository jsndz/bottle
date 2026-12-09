package apiserver

type TypeMeta struct {
	Kind       string `json:"kind"`
	APIVersion string `json:"apiVersion"`
}

type Metadata struct {
	Name            string            `json:"name"`
	Namespace       string            `json:"namespace"`
	UID             string            `json:"uid"`
	ResourceVersion int64             `json:"resourceVersion"`
	Labels          map[string]string `json:"labels,omitempty"`
}

type Container struct {
	Name    string   `json:"name"`
	Image   string   `json:"image"`
	Command []string `json:"command,omitempty"`
}

type PodSpec struct {
	NodeName   string      `json:"nodeName,omitempty"`
	Containers []Container `json:"containers"`
}

type PodStatus struct {
	Phase     string `json:"phase"`
	PodIP     string `json:"podIP,omitempty"`
	StartTime int64  `json:"startTime,omitempty"`
}

type Pod struct {
	TypeMeta TypeMeta  `json:"typeMeta"`
	Metadata Metadata  `json:"metadata"`
	Spec     PodSpec   `json:"spec"`
	Status   PodStatus `json:"status"`
}

type NodeResources struct {
	CPU    int64 `json:"cpu"`
	Memory int64 `json:"memory"`
}

type NodeSpec struct {
	Address string `json:"address"`
}

type NodeStatus struct {
	Capacity      NodeResources `json:"capacity"`
	Conditions    []string      `json:"conditions"`
	LastHeartbeat int64         `json:"lastHeartbeat,omitempty"`
}

type Node struct {
	TypeMeta TypeMeta   `json:"typeMeta"`
	Metadata Metadata   `json:"metadata"`
	Spec     NodeSpec   `json:"spec"`
	Status   NodeStatus `json:"status"`
}

func (p *Pod) GetMetaData() *Metadata {
	return &p.Metadata
}

func (p *Pod) GetTypeMeta() *TypeMeta {
	return &p.TypeMeta
}

func (n *Node) GetMetaData() *Metadata {
	return &n.Metadata
}

func (n *Node) GetTypeMeta() *TypeMeta {
	return &n.TypeMeta
}

func (p *Pod) IsScheduled() bool {
	return p.Spec.NodeName != ""
}

func (p *Pod) IsRunning() bool {
	return p.Status.Phase == "Running"
}

func (p *Pod) IsTerminated() bool {
	return p.Status.Phase == "Succeeded" || p.Status.Phase == "Failed"
}

func (n *Node) IsReady() bool {
	for _, cond := range n.Status.Conditions {
		if cond == "Ready" {
			return true
		}
	}
	return false
}

type ListMeta struct {
	ResourceVersion int64 `json:"resourceVersion"`
}

type PodList struct {
	TypeMeta TypeMeta `json:"typeMeta"`
	Metadata ListMeta `json:"metadata"`
	Items    []Pod    `json:"items"`
}

type NodeList struct {
	TypeMeta TypeMeta `json:"typeMeta"`
	Metadata ListMeta `json:"metadata"`
	Items    []Node   `json:"items"`
}

type Binding struct {
	TypeMeta        TypeMeta `json:"typeMeta,omitempty"`
	Metadata        Metadata `json:"metadata,omitempty"`
	Namespace       string   `json:"namespace"`
	Name            string   `json:"name"`
	NodeName        string   `json:"nodeName"`
	ResourceVersion int64    `json:"resourceVersion,omitempty"`
}

func (b *Binding) GetNamespace() string {
	if b.Namespace != "" {
		return b.Namespace
	}
	if b.Metadata.Namespace != "" {
		return b.Metadata.Namespace
	}
	return "default"
}

func (b *Binding) GetName() string {
	if b.Name != "" {
		return b.Name
	}
	return b.Metadata.Name
}

func (b *Binding) GetResourceVersion() int64 {
	if b.ResourceVersion != 0 {
		return b.ResourceVersion
	}
	return b.Metadata.ResourceVersion
}

func (n *Node) SetReady(ready bool) {
	if ready {
		for _, cond := range n.Status.Conditions {
			if cond == "Ready" {
				return
			}
		}
		n.Status.Conditions = append(n.Status.Conditions, "Ready")
	} else {
		filtered := make([]string, 0, len(n.Status.Conditions))
		for _, cond := range n.Status.Conditions {
			if cond != "Ready" {
				filtered = append(filtered, cond)
			}
		}
		n.Status.Conditions = filtered
	}
}

type NodeHeartbeat struct {
	Name string `json:"name"`
}

type PodStatusUpdate struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Phase     string `json:"phase"`
	PodIP     string `json:"podIP,omitempty"`
	StartTime int64  `json:"startTime,omitempty"`
}

type ServiceSpec struct {
	ClusterIP  string `json:"clusterIP,omitempty"`
	DomainName string `json:"domainName,omitempty"`
	Selector   string `json:"selector"`
	Port       int    `json:"port"`
	TargetPort int    `json:"targetPort,omitempty"`
}

type Service struct {
	TypeMeta TypeMeta    `json:"typeMeta"`
	Metadata Metadata    `json:"metadata"`
	Spec     ServiceSpec `json:"spec"`
}

func (s *Service) GetMetaData() *Metadata {
	return &s.Metadata
}

func (s *Service) GetTypeMeta() *TypeMeta {
	return &s.TypeMeta
}

type ServiceList struct {
	TypeMeta TypeMeta  `json:"typeMeta"`
	Metadata ListMeta  `json:"metadata"`
	Items    []Service `json:"items"`
}

type Endpoints struct {
	TypeMeta TypeMeta `json:"typeMeta"`
	Metadata Metadata `json:"metadata"`
	Subsets  []string `json:"subsets,omitempty"`
}

func (e *Endpoints) GetMetaData() *Metadata {
	return &e.Metadata
}

func (e *Endpoints) GetTypeMeta() *TypeMeta {
	return &e.TypeMeta
}

type EndpointsList struct {
	TypeMeta TypeMeta    `json:"typeMeta"`
	Metadata ListMeta    `json:"metadata"`
	Items    []Endpoints `json:"items"`
}
