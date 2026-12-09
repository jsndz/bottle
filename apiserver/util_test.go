package apiserver

import (
	"errors"
	"sync"
	"testing"
)

func TestVIPAllocator_AllocateAndReuse(t *testing.T) {
	alloc, err := NewVIPAllocator("10.96.0.0/16")
	if err != nil {
		t.Fatalf("NewVIPAllocator failed: %v", err)
	}

	ip1, err := alloc.Allocate()
	if err != nil {
		t.Fatalf("Allocate 1 failed: %v", err)
	}
	if ip1 != "10.96.0.1" {
		t.Fatalf("expected 10.96.0.1, got %s", ip1)
	}

	ip2, err := alloc.Allocate()
	if err != nil {
		t.Fatalf("Allocate 2 failed: %v", err)
	}
	if ip2 != "10.96.0.2" {
		t.Fatalf("expected 10.96.0.2, got %s", ip2)
	}

	if err := alloc.Release(ip1); err != nil {
		t.Fatalf("Release failed: %v", err)
	}

	// Freed IP should be reused before minting 10.96.0.3.
	reused, err := alloc.Allocate()
	if err != nil {
		t.Fatalf("Allocate after release failed: %v", err)
	}
	if reused != ip1 {
		t.Fatalf("expected reused IP %s, got %s", ip1, reused)
	}

	ip3, err := alloc.Allocate()
	if err != nil {
		t.Fatalf("Allocate 3 failed: %v", err)
	}
	if ip3 != "10.96.0.3" {
		t.Fatalf("expected 10.96.0.3, got %s", ip3)
	}
}

func TestVIPAllocator_AllocateIPAndValidation(t *testing.T) {
	alloc, err := NewVIPAllocator("10.96.0.0/24")
	if err != nil {
		t.Fatalf("NewVIPAllocator failed: %v", err)
	}

	if err := alloc.AllocateIP("10.96.0.1"); err != nil {
		t.Fatalf("AllocateIP 10.96.0.1 failed: %v", err)
	}
	if err := alloc.AllocateIP("10.96.0.1"); !errors.Is(err, ErrVIPInUse) {
		t.Fatalf("expected ErrVIPInUse, got %v", err)
	}

	// Fresh allocation should skip 10.96.0.1.
	nextIP, err := alloc.Allocate()
	if err != nil {
		t.Fatalf("Allocate failed: %v", err)
	}
	if nextIP != "10.96.0.2" {
		t.Fatalf("expected 10.96.0.2, got %s", nextIP)
	}

	for _, bad := range []string{"10.96.0.0", "10.96.0.255", "192.168.1.1", "not-an-ip"} {
		if err := alloc.AllocateIP(bad); !errors.Is(err, ErrInvalidVIP) {
			t.Fatalf("expected ErrInvalidVIP for %q, got %v", bad, err)
		}
	}
}

func TestVIPAllocator_Exhaustion(t *testing.T) {
	// /30 has 4 addresses: .0 (network), .1, .2 (usable), .3 (broadcast).
	alloc, err := NewVIPAllocator("10.96.0.0/30")
	if err != nil {
		t.Fatalf("NewVIPAllocator failed: %v", err)
	}

	ip1, err := alloc.Allocate()
	if err != nil || ip1 != "10.96.0.1" {
		t.Fatalf("expected 10.96.0.1, got %q (%v)", ip1, err)
	}
	ip2, err := alloc.Allocate()
	if err != nil || ip2 != "10.96.0.2" {
		t.Fatalf("expected 10.96.0.2, got %q (%v)", ip2, err)
	}

	if _, err := alloc.Allocate(); !errors.Is(err, ErrVIPExhausted) {
		t.Fatalf("expected ErrVIPExhausted, got %v", err)
	}

	if err := alloc.Release(ip1); err != nil {
		t.Fatalf("Release failed: %v", err)
	}
	reused, err := alloc.Allocate()
	if err != nil || reused != ip1 {
		t.Fatalf("expected reused %q, got %q (%v)", ip1, reused, err)
	}
}

func TestVIPAllocator_Concurrent(t *testing.T) {
	alloc, err := NewVIPAllocator("10.96.0.0/16")
	if err != nil {
		t.Fatalf("NewVIPAllocator failed: %v", err)
	}

	const workers = 20
	var wg sync.WaitGroup
	ips := make(chan string, workers)

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ip, err := alloc.Allocate()
			if err != nil {
				t.Errorf("Allocate failed: %v", err)
				return
			}
			ips <- ip
		}()
	}
	wg.Wait()
	close(ips)

	seen := make(map[string]bool)
	for ip := range ips {
		if seen[ip] {
			t.Fatalf("duplicate IP allocated: %s", ip)
		}
		seen[ip] = true
	}
	if len(seen) != workers {
		t.Fatalf("expected %d unique IPs, got %d", workers, len(seen))
	}
}
