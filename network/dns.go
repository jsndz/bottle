package network

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/jsndz/bottle/apiserver"
	"github.com/jsndz/bottle/rpc"
	pb "github.com/jsndz/bottle/rpc/proto"
	"github.com/jsndz/bottle/viz"
	"github.com/jsndz/bottle/watch"
)

const (
	defaultDNSAddr       = ":1053"
	defaultUpstreamAddr  = "8.8.8.8:53"
	internalDomainSuffix = ".svc.bottle"
)

// DNSServer resolves *.svc.bottle Service domains to ClusterIPs and forwards external queries.
type DNSServer struct {
	mu           sync.RWMutex
	records      map[string]netip.Addr
	sources      map[string]apiserver.Metadata
	listenAddr   string
	upstreamAddr string
	client       *rpc.Client

	connMu   sync.Mutex
	conn     net.PacketConn
	cancel   context.CancelFunc
	recorder *viz.Recorder
}

func (s *DNSServer) SetRecorder(r *viz.Recorder) {
	s.recorder = r
	r.AddSnapshot("dns", s.snapshot)
}

func NewDNSServer(listenAddr, upstreamAddr string, client *rpc.Client) *DNSServer {
	if listenAddr == "" {
		listenAddr = defaultDNSAddr
	}
	if upstreamAddr == "" {
		upstreamAddr = defaultUpstreamAddr
	}
	return &DNSServer{
		records:      make(map[string]netip.Addr),
		sources:      make(map[string]apiserver.Metadata),
		listenAddr:   listenAddr,
		upstreamAddr: upstreamAddr,
		client:       client,
	}
}

func normalizeDomain(domain string) string {
	return strings.ToLower(strings.TrimSuffix(strings.TrimSpace(domain), "."))
}

func (s *DNSServer) Add(domain, ip string) error {
	addr, err := netip.ParseAddr(ip)
	if err != nil || !addr.Is4() {
		return fmt.Errorf("invalid IPv4 address %q", ip)
	}
	d := normalizeDomain(domain)
	if d == "" {
		return errors.New("domain cannot be empty")
	}
	s.mu.Lock()
	s.records[d] = addr
	s.mu.Unlock()
	return nil
}

func (s *DNSServer) Delete(domain string) {
	s.mu.Lock()
	delete(s.records, normalizeDomain(domain))
	delete(s.sources, normalizeDomain(domain))
	s.mu.Unlock()
}

// Addr returns the bound UDP address after Start has opened the socket.
func (s *DNSServer) Addr() string {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.conn == nil {
		return ""
	}
	return s.conn.LocalAddr().String()
}

// parseQuestion extracts the lowercased domain name, QTYPE, QCLASS, and raw question bytes.
func parseQuestion(query []byte) (domain string, qtype, qclass uint16, question []byte, ok bool) {
	if len(query) < 17 {
		return "", 0, 0, nil, false
	}
	var labels []string
	pos := 12
	for pos < len(query) {
		length := int(query[pos])
		if length == 0 {
			pos++
			if pos+4 > len(query) || len(labels) == 0 {
				return "", 0, 0, nil, false
			}
			qtype = binary.BigEndian.Uint16(query[pos : pos+2])
			qclass = binary.BigEndian.Uint16(query[pos+2 : pos+4])
			return strings.ToLower(strings.Join(labels, ".")), qtype, qclass, query[12 : pos+4], true
		}
		if length > 63 || pos+1+length >= len(query) {
			return "", 0, 0, nil, false
		}
		labels = append(labels, string(query[pos+1:pos+1+length]))
		pos += 1 + length
	}
	return "", 0, 0, nil, false
}

// HandleRequest processes a raw DNS wire query and returns the raw DNS wire response.
func (s *DNSServer) HandleRequest(query []byte) []byte {
	domain, qtype, qclass, question, ok := parseQuestion(query)
	if !ok {
		return nil
	}

	rdBit := binary.BigEndian.Uint16(query[2:4]) & 0x0100

	if !strings.HasSuffix(domain, internalDomainSuffix) {
		if resp := s.forwardUpstream(query); resp != nil {
			return resp
		}
		return buildHeaderOnlyResponse(query[:2], question, 0x8002|rdBit) // SERVFAIL
	}

	s.mu.RLock()
	clusterIP, found := s.records[domain]
	if s.recorder != nil {
		status, ip := "NXDOMAIN", ""
		if found {
			status = "NODATA"
			if qtype == 1 && qclass == 1 {
				status, ip = "A", clusterIP.String()
			}
		}
		resource, uid := "dns/"+domain, ""
		if meta, ok := s.sources[domain]; ok {
			resource = viz.Resource("services", meta.Namespace, meta.Name)
			uid = meta.UID
		}
		s.recorder.Record(viz.FlowStep{
			TraceID: viz.TraceID(resource, uid), Resource: resource,
			From: "client", To: "dns", Action: "DNS_QUERY",
			Summary: domain + " returned " + status + " " + ip,
			Payload: viz.MarshalPayload(map[string]any{"domain": domain, "type": qtype, "class": qclass, "result": status, "clusterIP": ip}),
		})
	}
	s.mu.RUnlock()
	if !found {
		return buildHeaderOnlyResponse(query[:2], question, 0x8403|rdBit) // NXDOMAIN
	}
	if qtype != 1 || qclass != 1 {
		return buildHeaderOnlyResponse(query[:2], question, 0x8400|rdBit) // NODATA
	}

	response := make([]byte, 12, 12+len(question)+16)
	copy(response[:2], query[:2])
	binary.BigEndian.PutUint16(response[2:4], 0x8400|rdBit) // QR=1, AA=1, RCODE=0
	binary.BigEndian.PutUint16(response[4:6], 1)            // QDCOUNT=1
	binary.BigEndian.PutUint16(response[6:8], 1)            // ANCOUNT=1
	response = append(response, question...)

	answer := make([]byte, 16)
	answer[0] = 0xC0 // Pointer to QNAME at offset 12
	answer[1] = 0x0C
	binary.BigEndian.PutUint16(answer[2:4], 1)   // TYPE=A
	binary.BigEndian.PutUint16(answer[4:6], 1)   // CLASS=IN
	binary.BigEndian.PutUint32(answer[6:10], 30) // TTL=30s
	binary.BigEndian.PutUint16(answer[10:12], 4) // RDLENGTH=4
	ip4 := clusterIP.As4()
	copy(answer[12:16], ip4[:])

	return append(response, answer...)
}

func buildHeaderOnlyResponse(id, question []byte, flags uint16) []byte {
	resp := make([]byte, 12, 12+len(question))
	copy(resp[:2], id)
	binary.BigEndian.PutUint16(resp[2:4], flags)
	binary.BigEndian.PutUint16(resp[4:6], 1) // QDCOUNT=1
	return append(resp, question...)
}

func (s *DNSServer) forwardUpstream(query []byte) []byte {
	conn, err := net.DialTimeout("udp", s.upstreamAddr, 2*time.Second)
	if err != nil {
		return nil
	}
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write(query); err != nil {
		return nil
	}
	buf := make([]byte, 512)
	n, err := conn.Read(buf)
	if err != nil {
		return nil
	}
	return buf[:n]
}

// Start binds the UDP socket, syncs existing Services, watches for Service updates, and serves requests.
func (s *DNSServer) Start(ctx context.Context) error {
	conn, err := net.ListenPacket("udp", s.listenAddr)
	if err != nil {
		return err
	}

	runCtx, cancel := context.WithCancel(ctx)
	s.connMu.Lock()
	s.conn = conn
	s.cancel = cancel
	s.connMu.Unlock()

	if s.client != nil {
		if err := s.syncServices(runCtx); err != nil {
			_ = s.Close()
			return err
		}
		ch, err := s.client.StartStream(runCtx, "watch.resource", []byte("/registry/services/"), nil)
		if err != nil {
			_ = s.Close()
			return err
		}
		go s.watchService(runCtx, ch)
	}

	go func() {
		<-runCtx.Done()
		_ = conn.Close()
	}()
	go s.serve(runCtx, conn)
	return nil
}

func (s *DNSServer) serve(ctx context.Context, conn net.PacketConn) {
	buf := make([]byte, 512)
	for {
		n, addr, err := conn.ReadFrom(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		pkt := append([]byte(nil), buf[:n]...)
		go func(q []byte, remote net.Addr) {
			if resp := s.HandleRequest(q); resp != nil {
				_, _ = conn.WriteTo(resp, remote)
			}
		}(pkt, addr)
	}
}

func (s *DNSServer) Close() error {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
	if s.conn != nil {
		err := s.conn.Close()
		s.conn = nil
		return err
	}
	return nil
}

func (s *DNSServer) syncServices(ctx context.Context) error {
	msg, err := s.client.Call(ctx, "service.list", []byte(""), nil)
	if err != nil {
		return err
	}
	if msg.Error != "" {
		return fmt.Errorf("service.list: %s", msg.Error)
	}
	var list apiserver.ServiceList
	if err := json.Unmarshal(msg.Payload, &list); err != nil {
		return err
	}
	for _, svc := range list.Items {
		if svc.Spec.DomainName != "" && svc.Spec.ClusterIP != "" {
			s.applyService(svc, false, "apiserver")
		}
	}
	return nil
}

func (s *DNSServer) watchService(ctx context.Context, ch <-chan *pb.Message) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			var ev watch.Event
			if err := json.Unmarshal(msg.Payload, &ev); err != nil {
				continue
			}
			raw := ev.Value
			if ev.Type == watch.DELETE {
				raw = ev.PrevValue
			}
			var svc apiserver.Service
			if json.Unmarshal(raw, &svc) == nil {
				s.applyService(svc, ev.Type == watch.DELETE, "watchhub")
			}
		}
	}
}

func (s *DNSServer) applyService(svc apiserver.Service, deleted bool, source string) {
	domain := normalizeDomain(svc.Spec.DomainName)
	if domain == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	action, summary := "UPDATE_DNS", domain+" → "+svc.Spec.ClusterIP
	if deleted {
		delete(s.records, domain)
		delete(s.sources, domain)
		action, summary = "DELETE_DNS", "Removed "+domain
	} else {
		addr, err := netip.ParseAddr(svc.Spec.ClusterIP)
		if err != nil || !addr.Is4() {
			return
		}
		s.records[domain] = addr
		s.sources[domain] = svc.Metadata
	}
	if s.recorder != nil {
		resource := viz.Resource("services", svc.Metadata.Namespace, svc.Metadata.Name)
		s.recorder.Record(viz.FlowStep{
			TraceID: viz.TraceID(resource, svc.Metadata.UID), Resource: resource,
			From: source, To: "dns", Action: action, Summary: summary,
			Payload: viz.MarshalPayload(map[string]string{"domain": domain, "clusterIP": svc.Spec.ClusterIP}),
		})
	}
}

func (s *DNSServer) snapshot() any {
	s.mu.RLock()
	defer s.mu.RUnlock()
	records := make(map[string]string, len(s.records))
	for domain, ip := range s.records {
		records[domain] = ip.String()
	}
	return records
}
