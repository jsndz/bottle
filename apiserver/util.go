package apiserver

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"
	"sync"
)

var (
	ErrVIPExhausted = errors.New("no available VIPs in CIDR")
	ErrVIPInUse     = errors.New("VIP is already allocated")
	ErrInvalidVIP   = errors.New("invalid VIP for CIDR")
)

type VIPAllocator struct {
	mu        sync.Mutex
	prefix    netip.Prefix
	network   netip.Addr
	broadcast netip.Addr
	next      netip.Addr
	used      map[netip.Addr]bool
	free      []netip.Addr
}

// NewVIPAllocator creates a VIPAllocator for the given IPv4 CIDR (e.g. "10.96.0.0/16").
func NewVIPAllocator(cidr string) (*VIPAllocator, error) {
	prefix, err := netip.ParsePrefix(cidr)
	if err != nil {
		return nil, fmt.Errorf("parse CIDR %q: %w", cidr, err)
	}
	if !prefix.Addr().Is4() {
		return nil, fmt.Errorf("CIDR %q must be IPv4", cidr)
	}
	if prefix.Bits() > 30 {
		return nil, fmt.Errorf("CIDR %q is too small to have usable host IPs", cidr)
	}

	masked := prefix.Masked()
	network := masked.Addr()
	return &VIPAllocator{
		prefix:    masked,
		network:   network,
		broadcast: broadcastAddr(masked),
		next:      network.Next(),
		used:      make(map[netip.Addr]bool),
	}, nil
}

// Allocate returns an unused ClusterIP from the CIDR, preferring previously released IPs.
func (a *VIPAllocator) Allocate() (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	for len(a.free) > 0 {
		last := len(a.free) - 1
		ip := a.free[last]
		a.free = a.free[:last]
		if a.used[ip] {
			continue
		}
		a.used[ip] = true
		return ip.String(), nil
	}

	for a.prefix.Contains(a.next) {
		candidate := a.next
		a.next = a.next.Next()
		if candidate == a.network || candidate == a.broadcast || a.used[candidate] {
			continue
		}
		a.used[candidate] = true
		return candidate.String(), nil
	}

	return "", ErrVIPExhausted
}

// AllocateIP reserves a specific ClusterIP (e.g. user-requested or recovered from store on startup).
func (a *VIPAllocator) AllocateIP(ipStr string) error {
	ip, err := a.parseUsableIP(ipStr)
	if err != nil {
		return err
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	if a.used[ip] {
		return fmt.Errorf("%w: %s", ErrVIPInUse, ipStr)
	}
	a.used[ip] = true
	return nil
}

// Release frees a previously allocated ClusterIP so it can be reused by future Allocate calls.
func (a *VIPAllocator) Release(ipStr string) error {
	ip, err := a.parseUsableIP(ipStr)
	if err != nil {
		return err
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	if !a.used[ip] {
		return nil
	}
	delete(a.used, ip)
	a.free = append(a.free, ip)
	return nil
}

func (a *VIPAllocator) parseUsableIP(ipStr string) (netip.Addr, error) {
	ip, err := netip.ParseAddr(ipStr)
	if err != nil || !ip.Is4() || !a.prefix.Contains(ip) || ip == a.network || ip == a.broadcast {
		return netip.Addr{}, fmt.Errorf("%w: %s", ErrInvalidVIP, ipStr)
	}
	return ip, nil
}

func broadcastAddr(p netip.Prefix) netip.Addr {
	addr := p.Addr().As4()
	mask := uint32(0xffffffff) << (32 - p.Bits())
	bcast := binary.BigEndian.Uint32(addr[:]) | ^mask
	var out [4]byte
	binary.BigEndian.PutUint32(out[:], bcast)
	return netip.AddrFrom4(out)
}
