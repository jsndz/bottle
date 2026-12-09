package network

import (
	"context"
	"encoding/binary"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jsndz/bottle/apiserver"
	"github.com/jsndz/bottle/kv"
	"github.com/jsndz/bottle/rpc"
	"github.com/jsndz/bottle/watch"
)

func encodeName(domain string) []byte {
	var result []byte
	for _, label := range strings.Split(strings.TrimSuffix(domain, "."), ".") {
		if label == "" {
			continue
		}
		result = append(result, byte(len(label)))
		result = append(result, []byte(label)...)
	}
	return append(result, 0)
}

func buildTestDNSQuery(id uint16, domain string, qtype uint16) []byte {
	hdr := make([]byte, 12)
	binary.BigEndian.PutUint16(hdr[0:2], id)
	binary.BigEndian.PutUint16(hdr[2:4], 0x0100) // RD=1
	binary.BigEndian.PutUint16(hdr[4:6], 1)      // QDCOUNT=1

	qname := encodeName(domain)
	tail := make([]byte, 4)
	binary.BigEndian.PutUint16(tail[0:2], qtype)
	binary.BigEndian.PutUint16(tail[2:4], 1) // CLASS=IN

	pkt := append(hdr, qname...)
	return append(pkt, tail...)
}

func sendUDPQuery(t *testing.T, addr string, query []byte) []byte {
	t.Helper()
	conn, err := net.DialTimeout("udp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial udp failed: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if _, err := conn.Write(query); err != nil {
		t.Fatalf("write query failed: %v", err)
	}
	buf := make([]byte, 512)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("read response failed: %v", err)
	}
	return buf[:n]
}

func TestDNSServer_HandleRequest(t *testing.T) {
	// Mock upstream UDP DNS server on 127.0.0.1:0.
	upstreamConn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("upstream listen failed: %v", err)
	}
	defer upstreamConn.Close()

	go func() {
		buf := make([]byte, 512)
		for {
			n, remote, err := upstreamConn.ReadFrom(buf)
			if err != nil {
				return
			}
			// Echo back a minimal A record (1.2.3.4) for external query.
			q := buf[:n]
			resp := make([]byte, len(q), len(q)+16)
			copy(resp, q)
			binary.BigEndian.PutUint16(resp[2:4], 0x8180)
			binary.BigEndian.PutUint16(resp[6:8], 1)
			ans := []byte{0xC0, 0x0C, 0, 1, 0, 1, 0, 0, 0, 60, 0, 4, 1, 2, 3, 4}
			resp = append(resp, ans...)
			_, _ = upstreamConn.WriteTo(resp, remote)
		}
	}()

	dns := NewDNSServer("127.0.0.1:0", upstreamConn.LocalAddr().String(), nil)
	if err := dns.Add("web.default.svc.bottle", "10.96.0.10"); err != nil {
		t.Fatalf("Add failed: %v", err)
	}

	// 1. Known *.svc.bottle A query
	q := buildTestDNSQuery(0x1234, "Web.Default.Svc.Bottle.", 1)
	resp := dns.HandleRequest(q)
	if len(resp) < 16 {
		t.Fatalf("unexpected short response: %d bytes", len(resp))
	}
	if binary.BigEndian.Uint16(resp[0:2]) != 0x1234 {
		t.Fatalf("ID mismatch")
	}
	if rcode := binary.BigEndian.Uint16(resp[2:4]) & 0x000F; rcode != 0 {
		t.Fatalf("expected RCODE 0, got %d", rcode)
	}
	if ancount := binary.BigEndian.Uint16(resp[6:8]); ancount != 1 {
		t.Fatalf("expected ANCOUNT 1, got %d", ancount)
	}
	gotIP := net.IP(resp[len(resp)-4:]).String()
	if gotIP != "10.96.0.10" {
		t.Fatalf("expected 10.96.0.10, got %s", gotIP)
	}

	// 2. Unknown *.svc.bottle -> NXDOMAIN (RCODE=3)
	respNX := dns.HandleRequest(buildTestDNSQuery(0x1235, "missing.default.svc.bottle", 1))
	if rcode := binary.BigEndian.Uint16(respNX[2:4]) & 0x000F; rcode != 3 {
		t.Fatalf("expected NXDOMAIN (3), got %d", rcode)
	}

	// 3. AAAA query on existing internal domain -> NODATA (RCODE=0, ANCOUNT=0)
	respAAAA := dns.HandleRequest(buildTestDNSQuery(0x1236, "web.default.svc.bottle", 28))
	if rcode := binary.BigEndian.Uint16(respAAAA[2:4]) & 0x000F; rcode != 0 {
		t.Fatalf("expected RCODE 0 for AAAA, got %d", rcode)
	}
	if ancount := binary.BigEndian.Uint16(respAAAA[6:8]); ancount != 0 {
		t.Fatalf("expected ANCOUNT 0 for AAAA, got %d", ancount)
	}

	// 4. External domain forwarded to upstream
	respExt := dns.HandleRequest(buildTestDNSQuery(0x1237, "example.com", 1))
	if got := net.IP(respExt[len(respExt)-4:]).String(); got != "1.2.3.4" {
		t.Fatalf("expected upstream 1.2.3.4, got %s", got)
	}
}

func TestDNSServer_WatchServicesAndResolveUDP(t *testing.T) {
	store := kv.NewKVStore()
	hub := watch.NewWatchHub()
	store.SetEventCallback(func(e watch.Event) {
		hub.Publish(e)
	})

	apiServer := apiserver.NewServer(":0", store, hub)
	rpcServer := rpc.NewServer("0")
	apiServer.RegisterRPC(rpcServer)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	defer lis.Close()
	go rpcServer.ServeListener(lis)

	pool := rpc.NewGlobalPool()
	client := rpc.NewClient(lis.Addr().String(), pool)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dns := NewDNSServer("127.0.0.1:0", "", client)
	if err := dns.Start(ctx); err != nil {
		t.Fatalf("dns.Start failed: %v", err)
	}
	defer dns.Close()
	time.Sleep(50 * time.Millisecond)

	// Create Service -> watchService adds DNS record.
	svc, err := apiServer.Services().Create(&apiserver.Service{
		Metadata: apiserver.Metadata{Name: "api", Namespace: "default"},
		Spec:     apiserver.ServiceSpec{Selector: "app=api", Port: 8080},
	})
	if err != nil {
		t.Fatalf("create service failed: %v", err)
	}

	// Poll briefly until watch event updates DNS records.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		resp := sendUDPQuery(t, dns.Addr(), buildTestDNSQuery(0x42, svc.Spec.DomainName, 1))
		if binary.BigEndian.Uint16(resp[6:8]) == 1 {
			gotIP := net.IP(resp[len(resp)-4:]).String()
			if gotIP != svc.Spec.ClusterIP {
				t.Fatalf("expected %s, got %s", svc.Spec.ClusterIP, gotIP)
			}
			goto deletedCheck
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for DNS record for %s", svc.Spec.DomainName)

deletedCheck:
	// Delete Service -> watchService removes DNS record -> NXDOMAIN.
	if err := apiServer.Services().Delete("default", "api"); err != nil {
		t.Fatalf("delete service failed: %v", err)
	}

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		resp := sendUDPQuery(t, dns.Addr(), buildTestDNSQuery(0x43, svc.Spec.DomainName, 1))
		if binary.BigEndian.Uint16(resp[2:4])&0x000F == 3 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for NXDOMAIN after service deletion")
}
