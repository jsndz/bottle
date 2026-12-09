package apiserver

import (
	"errors"
	"fmt"
	"net/netip"
)

var (
	ErrNameRequired          = errors.New("metadata.name is required")
	ErrNameInvalid           = errors.New("metadata.name must consist of lowercase alphanumeric characters or '-' and start/end with an alphanumeric character")
	ErrNamespaceInvalid      = errors.New("metadata.namespace must consist of lowercase alphanumeric characters or '-'")
	ErrNodeNamespaceNotEmpty = errors.New("metadata.namespace must be empty for node")
	ErrNoContainers          = errors.New("pod must have at least one container")
	ErrContainerNameEmpty    = errors.New("container name is required")
	ErrContainerImageEmpty   = errors.New("container image is required")
	ErrNodeAddressEmpty      = errors.New("node spec.address is required")
	ErrNegativeCPU           = errors.New("node capacity CPU cannot be negative")
	ErrNegativeMemory        = errors.New("node capacity memory cannot be negative")
	ErrInvalidPhase          = errors.New("invalid pod phase")
	ErrServiceSelectorEmpty  = errors.New("service spec.selector is required")
	ErrInvalidPort           = errors.New("service spec.port must be between 1 and 65535")
	ErrInvalidTargetPort     = errors.New("service spec.targetPort must be between 1 and 65535")
	ErrInvalidClusterIP      = errors.New("service spec.clusterIP must be a valid IPv4 address")
	ErrInvalidEndpointSubset = errors.New("endpoints subset must be a valid IPv4:port")
)

func isValidName(s string) bool {
	if len(s) == 0 || len(s) > 253 {
		return false
	}
	if s[0] == '-' || s[len(s)-1] == '-' {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' {
			continue
		}
		return false
	}
	return true
}

func validateNamespacedMetadata(meta Metadata) error {
	if meta.Name == "" {
		return ErrNameRequired
	}
	if !isValidName(meta.Name) {
		return ErrNameInvalid
	}
	if meta.Namespace != "" && !isValidName(meta.Namespace) {
		return ErrNamespaceInvalid
	}
	return nil
}

func ValidatePod(pod *Pod) error {
	if pod == nil {
		return errors.New("pod cannot be nil")
	}
	if err := validateNamespacedMetadata(pod.Metadata); err != nil {
		return err
	}
	if len(pod.Spec.Containers) == 0 {
		return ErrNoContainers
	}
	names := make(map[string]bool)
	for _, c := range pod.Spec.Containers {
		if c.Name == "" {
			return ErrContainerNameEmpty
		}
		if !isValidName(c.Name) {
			return fmt.Errorf("invalid container name %q", c.Name)
		}
		if names[c.Name] {
			return fmt.Errorf("duplicate container name %q", c.Name)
		}
		names[c.Name] = true
		if c.Image == "" {
			return fmt.Errorf("container %q: %w", c.Name, ErrContainerImageEmpty)
		}
	}
	if pod.Status.Phase != "" {
		switch pod.Status.Phase {
		case "Pending", "Running", "Succeeded", "Failed":
		default:
			return ErrInvalidPhase
		}
	}
	return nil
}

func ValidateNode(node *Node) error {
	if node == nil {
		return errors.New("node cannot be nil")
	}
	if node.Metadata.Name == "" {
		return ErrNameRequired
	}
	if !isValidName(node.Metadata.Name) {
		return ErrNameInvalid
	}
	if node.Metadata.Namespace != "" {
		return ErrNodeNamespaceNotEmpty
	}
	if node.Spec.Address == "" {
		return ErrNodeAddressEmpty
	}
	if node.Status.Capacity.CPU < 0 {
		return ErrNegativeCPU
	}
	if node.Status.Capacity.Memory < 0 {
		return ErrNegativeMemory
	}
	return nil
}

func DefaultPod(pod *Pod) {
	if pod == nil {
		return
	}
	if pod.TypeMeta.Kind == "" {
		pod.TypeMeta.Kind = "Pod"
	}
	if pod.TypeMeta.APIVersion == "" {
		pod.TypeMeta.APIVersion = "v1"
	}
	if pod.Metadata.Namespace == "" {
		pod.Metadata.Namespace = "default"
	}
	if pod.Status.Phase == "" {
		pod.Status.Phase = "Pending"
	}
}

func DefaultNode(node *Node) {
	if node == nil {
		return
	}
	if node.TypeMeta.Kind == "" {
		node.TypeMeta.Kind = "Node"
	}
	if node.TypeMeta.APIVersion == "" {
		node.TypeMeta.APIVersion = "v1"
	}
	node.Metadata.Namespace = ""
}

func ValidateService(svc *Service) error {
	if svc == nil {
		return errors.New("service cannot be nil")
	}
	if err := validateNamespacedMetadata(svc.Metadata); err != nil {
		return err
	}
	if svc.Spec.Selector == "" {
		return ErrServiceSelectorEmpty
	}
	if svc.Spec.Port < 1 || svc.Spec.Port > 65535 {
		return ErrInvalidPort
	}
	if svc.Spec.TargetPort != 0 && (svc.Spec.TargetPort < 1 || svc.Spec.TargetPort > 65535) {
		return ErrInvalidTargetPort
	}
	if svc.Spec.ClusterIP != "" {
		ip, err := netip.ParseAddr(svc.Spec.ClusterIP)
		if err != nil || !ip.Is4() {
			return fmt.Errorf("%w: %q", ErrInvalidClusterIP, svc.Spec.ClusterIP)
		}
	}
	return nil
}

func DefaultService(svc *Service) {
	if svc == nil {
		return
	}
	if svc.TypeMeta.Kind == "" {
		svc.TypeMeta.Kind = "Service"
	}
	if svc.TypeMeta.APIVersion == "" {
		svc.TypeMeta.APIVersion = "v1"
	}
	if svc.Metadata.Namespace == "" {
		svc.Metadata.Namespace = "default"
	}
	if svc.Spec.TargetPort == 0 && svc.Spec.Port > 0 {
		svc.Spec.TargetPort = svc.Spec.Port
	}
	if svc.Spec.DomainName == "" && svc.Metadata.Name != "" {
		svc.Spec.DomainName = fmt.Sprintf("%s.%s.svc.bottle", svc.Metadata.Name, svc.Metadata.Namespace)
	}
}

func ValidateEndpoints(ep *Endpoints) error {
	if ep == nil {
		return errors.New("endpoints cannot be nil")
	}
	if err := validateNamespacedMetadata(ep.Metadata); err != nil {
		return err
	}
	for _, subset := range ep.Subsets {
		ap, err := netip.ParseAddrPort(subset)
		if err != nil || !ap.Addr().Is4() || ap.Port() == 0 {
			return fmt.Errorf("%w: %q", ErrInvalidEndpointSubset, subset)
		}
	}
	return nil
}

func DefaultEndpoints(ep *Endpoints) {
	if ep == nil {
		return
	}
	if ep.TypeMeta.Kind == "" {
		ep.TypeMeta.Kind = "Endpoints"
	}
	if ep.TypeMeta.APIVersion == "" {
		ep.TypeMeta.APIVersion = "v1"
	}
	if ep.Metadata.Namespace == "" {
		ep.Metadata.Namespace = "default"
	}
}
