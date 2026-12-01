package loadbalancer

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/loxilb-io/kube-loxilb/pkg/api"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	corelisters "k8s.io/client-go/listers/core/v1"
)

func quicServiceHarness(t *testing.T) (*Manager, *corev1.Service, *fakeLoxiLB) {
	t.Helper()
	peer := newFakeLoxiLB(t, "loxilb")
	client := peer.client(t)
	client.IsAlive = true
	m, svc := addHarness(t, client)
	t.Cleanup(m.queue.ShutDown)
	svc.Spec.IPFamilies = []corev1.IPFamily{corev1.IPv4Protocol}
	svc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: "192.168.0.13"}}
	svc.Spec.Ports = []corev1.ServicePort{
		{Name: "https", Protocol: corev1.ProtocolTCP, Port: 443, TargetPort: intstr.FromInt(443), NodePort: 30443},
		{Name: "h3", Protocol: corev1.ProtocolUDP, Port: 443, TargetPort: intstr.FromInt(443), NodePort: 30443},
	}
	svc.Annotations = map[string]string{"loxilb.io/quic-cid": "yes", endPointSelAnnotation: "hash"}
	return m, svc, peer
}

func reconcileQuicService(t *testing.T, m *Manager, svc *corev1.Service) {
	t.Helper()
	m.serviceLister = corelisters.NewServiceLister(routeIndexer(svc))
	m.queue.Add(LbCacheKey{Namespace: svc.Namespace, Name: svc.Name})
	if !m.processNextWorkItem() {
		t.Fatal("queue shut down before reconciliation")
	}
	if m.queue.NumRequeues(LbCacheKey{Namespace: svc.Namespace, Name: svc.Name}) != 0 {
		t.Fatal("unexpected retry")
	}
}

func quicBodies(peer *fakeLoxiLB) []string {
	peer.mu.Lock()
	defer peer.mu.Unlock()
	return slices.Clone(peer.bodies)
}

func assertQuicWire(t *testing.T, bodies []string, selectors map[string]int, cr int) {
	t.Helper()
	if len(bodies) != len(selectors) {
		t.Fatalf("POST bodies = %v, want one for each of %v", bodies, selectors)
	}
	seen := make(map[string]bool)
	for _, body := range bodies {
		var wire struct {
			Service struct {
				Protocol string
				Sel      int
				QuicLb   json.RawMessage
			} `json:"serviceArguments"`
		}
		if err := json.Unmarshal([]byte(body), &wire); err != nil {
			t.Fatal(err)
		}
		svc := wire.Service
		want, ok := selectors[svc.Protocol]
		if !ok || seen[svc.Protocol] || svc.Sel != want {
			t.Fatalf("unexpected rule %s, wanted selectors %v", body, selectors)
		}
		seen[svc.Protocol] = true
		if want == 7 {
			if expected := fmt.Sprintf(`{"sidLen":4,"cr":%d}`, cr); string(svc.QuicLb) != expected {
				t.Errorf("UDP quicLb = %s, want %s", svc.QuicLb, expected)
			}
		} else if len(svc.QuicLb) != 0 {
			t.Errorf("%s unexpectedly includes quicLb: %s", svc.Protocol, svc.QuicLb)
		}
	}
}

func TestQuicCIDServiceWire(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cr      string
		udpOnly bool
		crWant  int
	}{
		{name: "mixed/default-cr"},
		{name: "mixed/explicit-zero", cr: "0"},
		{name: "udp-only/cr-seven", cr: "7", udpOnly: true, crWant: 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, svc, peer := quicServiceHarness(t)
			want := map[string]int{"tcp": 1, "udp": 7, "sctp": 1}
			if tc.udpOnly {
				svc.Spec.Ports = svc.Spec.Ports[1:]
				want = map[string]int{"udp": 7}
			} else {
				svc.Spec.Ports = append(svc.Spec.Ports, corev1.ServicePort{
					Name: "sctp", Protocol: corev1.ProtocolSCTP, Port: 444, NodePort: 30444,
				})
			}
			if tc.cr != "" {
				svc.Annotations["loxilb.io/quic-cid-cr"] = tc.cr
			}
			reconcileQuicService(t, m, svc)
			assertQuicWire(t, quicBodies(peer), want, tc.crWant)
		})
	}
}

func TestQuicCIDServiceRefusals(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  func(*Manager, *corev1.Service)
		message string
	}{
		{"no UDP", func(_ *Manager, s *corev1.Service) { s.Spec.Ports = s.Spec.Ports[:1] }, "quic-cid requires a UDP port"},
		{"IPv6 family", func(_ *Manager, s *corev1.Service) { s.Spec.IPFamilies[0] = corev1.IPv6Protocol }, "quic-cid requires IPv4-only addressing"},
		{"dual stack", func(_ *Manager, s *corev1.Service) {
			s.Spec.IPFamilies = append(s.Spec.IPFamilies, corev1.IPv6Protocol)
		}, "quic-cid requires IPv4-only addressing"},
		{"IPv6 VIP", func(_ *Manager, s *corev1.Service) { s.Spec.ExternalIPs = []string{"2001:db8::1"} }, "quic-cid requires IPv4 external addresses"},
		{"DSR", func(_ *Manager, s *corev1.Service) { s.Annotations[lbModeAnnotation] = "dsr" }, "quic-cid cannot be used in DSR or FullProxy mode"},
		{"FullProxy default", func(m *Manager, _ *corev1.Service) { m.networkConfig.SetLBMode = api.LBModeFullProxy }, "quic-cid cannot be used in DSR or FullProxy mode"},
		{"CHWBL", func(_ *Manager, s *corev1.Service) { s.Annotations[endPointSelAnnotation] = "chwbl" }, "quic-cid cannot be combined with an AI selector"},
		{"GPUAware", func(_ *Manager, s *corev1.Service) { s.Annotations[endPointSelAnnotation] = "gpuaware" }, "quic-cid cannot be combined with an AI selector"},
		{"WRRHash", func(_ *Manager, s *corev1.Service) { s.Annotations[endPointSelAnnotation] = "wrr-hash" }, "quic-cid cannot be combined with an AI selector"},
		{"CR below zero", func(_ *Manager, s *corev1.Service) { s.Annotations["loxilb.io/quic-cid-cr"] = "-1" }, "quic-cid-cr must be an integer from 0 to 7"},
		{"CR above seven", func(_ *Manager, s *corev1.Service) { s.Annotations["loxilb.io/quic-cid-cr"] = "8" }, "quic-cid-cr must be an integer from 0 to 7"},
		{"CR not numeric", func(_ *Manager, s *corev1.Service) { s.Annotations["loxilb.io/quic-cid-cr"] = "no" }, "quic-cid-cr must be an integer from 0 to 7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, svc, peer := quicServiceHarness(t)
			tc.change(m, svc)
			reconcileQuicService(t, m, svc)
			reconcileQuicService(t, m, svc)
			posts, deletes, _ := peer.counts()
			if posts != 0 || deletes != 0 || len(m.lbCache) != 0 {
				t.Errorf("refusal wrote rules or cache: POST=%d DELETE=%d cache=%d", posts, deletes, len(m.lbCache))
			}
			assertQuicRefusal(t, m, svc, tc.message, 2)
		})
	}
}

func assertQuicRefusal(t *testing.T, m *Manager, svc *corev1.Service, message string, count int32) {
	t.Helper()
	events, err := m.kubeClient.CoreV1().Events(svc.Namespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(events.Items) != 1 {
		t.Fatalf("expected one Service Warning Event, got %+v", events.Items)
	}
	event := events.Items[0]
	if event.Type != corev1.EventTypeWarning || event.Reason != "QuicCIDUnsupported" ||
		event.InvolvedObject.Name != svc.Name || event.Count != count || event.Message != message {
		t.Errorf("unexpected refusal Event: %+v, want message %q", event, message)
	}
}

func TestQuicCIDInvalidEditKeepsProgrammedRules(t *testing.T) {
	m, svc, peer := quicServiceHarness(t)
	reconcileQuicService(t, m, svc)
	assertQuicWire(t, quicBodies(peer), map[string]int{"tcp": 1, "udp": 7}, 0)

	bad := svc.DeepCopy()
	bad.Spec.Ports = bad.Spec.Ports[:1]
	bad.Annotations[endPointSelAnnotation] = "rr"
	reconcileQuicService(t, m, bad)
	posts, deletes, _ := peer.counts()
	if posts != 2 || deletes != 0 {
		t.Errorf("invalid edit rewrote programmed rules: POST=%d DELETE=%d", posts, deletes)
	}
	entry := m.lbCache[GenKey(svc.Namespace, svc.Name)]
	if len(entry.LbServicePairs) != 2 || entry.EpSelect != api.LbSelHash {
		t.Errorf("invalid edit changed cached rules: %+v", entry)
	}
	assertQuicRefusal(t, m, svc, "existing rules kept; endpoint changes are not applied until this is fixed: quic-cid requires a UDP port", 1)

	// Once valid again, a CR change and annotation removal both update the
	// wire rules. An identical reconcile between the changes sends nothing.
	svc.Annotations["loxilb.io/quic-cid-cr"] = "7"
	reconcileQuicService(t, m, svc)
	reconcileQuicService(t, m, svc)
	assertQuicWire(t, quicBodies(peer)[2:], map[string]int{"tcp": 1, "udp": 7}, 7)
	delete(svc.Annotations, "loxilb.io/quic-cid")
	reconcileQuicService(t, m, svc)
	assertQuicWire(t, quicBodies(peer)[4:], map[string]int{"tcp": 1, "udp": 1}, 0)
}

func TestQuicCIDUnannotatedRequestParity(t *testing.T) {
	// Emit the actual HTTP request bytes for the base/candidate comparison.
	// These fixtures and assertions also run unchanged on the upstream base.
	for _, tc := range []struct {
		name string
		sel  int
	}{
		{"", 0}, {"roundrobin", 0}, {"hash", 1}, {"persist", 3},
		{"lc", 4}, {"n2", 5}, {"n3", 6}, {"quic-cid", 0}, {"7", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, svc, peer := quicServiceHarness(t)
			delete(svc.Annotations, "loxilb.io/quic-cid")
			svc.Annotations["loxilb.io/quic-cid-cr"] = "7"
			svc.Annotations[endPointSelAnnotation] = tc.name
			reconcileQuicService(t, m, svc)
			bodies := quicBodies(peer)
			assertQuicWire(t, bodies, map[string]int{"tcp": tc.sel, "udp": tc.sel}, 0)
			for _, body := range bodies {
				t.Logf("WIRE %q %s", tc.name, body)
			}
		})
	}
}
