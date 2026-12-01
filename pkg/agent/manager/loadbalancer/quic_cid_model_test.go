package loadbalancer

import (
	"strings"
	"testing"

	"github.com/loxilb-io/kube-loxilb/pkg/api"
)

func TestQuicCIDRejectsUnqualifiedWireSelector(t *testing.T) {
	m, svc, _ := quicServiceHarness(t)
	for _, port := range svc.Spec.Ports {
		t.Run(string(port.Protocol), func(t *testing.T) {
			_, err := m.makeLoxiLoadBalancerModel(&LbArgs{sel: api.EpSelect(7)}, svc, port)
			if err == nil || !strings.Contains(err.Error(), "requires valid QUIC CID arguments") {
				t.Fatalf("bare wire selector 7 was not rejected: %v", err)
			}
		})
	}
}
