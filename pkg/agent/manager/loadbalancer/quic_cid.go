package loadbalancer

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"slices"
	"strconv"
	"time"

	"github.com/loxilb-io/kube-loxilb/pkg/api"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
)

const quicCIDAnnotation = "loxilb.io/quic-cid"
const quicCIDCRAnnotation = "loxilb.io/quic-cid-cr"
const quicCIDRefused = "QuicCIDUnsupported"

type quicCIDRefusal struct {
	service *corev1.Service
	reason  string
}

func (r *quicCIDRefusal) Error() string { return r.reason }

// refuseQuicCID reads the Service cache while the reconcile lock is held.
func (m *Manager) refuseQuicCID(svc *corev1.Service, reason string) error {
	if _, cached := m.lbCache[GenKey(svc.Namespace, svc.Name)]; cached {
		reason = "existing rules kept; endpoint changes are not applied until this is fixed: " + reason
	}
	return &quicCIDRefusal{service: svc, reason: reason}
}

func (m *Manager) quicCIDArgs(svc *corev1.Service, lbMode int, selector api.EpSelect) (api.QuicLbArg, string) {
	hasUDP := slices.ContainsFunc(svc.Spec.Ports, func(port corev1.ServicePort) bool {
		return port.Protocol == corev1.ProtocolUDP
	})
	if !hasUDP {
		return api.QuicLbArg{}, "quic-cid requires a UDP port"
	}
	for _, ip := range m.getLBServiceExternalIPs(svc) {
		if net.ParseIP(ip).To4() == nil {
			return api.QuicLbArg{}, "quic-cid requires IPv4 external addresses"
		}
	}
	if ip := m.getServicePrivateIP(svc); ip != "" && net.ParseIP(ip).To4() == nil {
		return api.QuicLbArg{}, "quic-cid requires an IPv4 private address"
	}
	mode := m.effectiveLbMode(lbMode)
	if mode == api.LBModeDsr || mode == api.LBModeFullProxy {
		return api.QuicLbArg{}, "quic-cid cannot be used in DSR or FullProxy mode"
	}
	if selector.IsInferenceGatewayOnly() {
		return api.QuicLbArg{}, "quic-cid cannot be combined with an AI selector"
	}
	cr := 0
	if raw, ok := svc.Annotations[quicCIDCRAnnotation]; ok {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 0 || value > 7 {
			return api.QuicLbArg{}, "quic-cid-cr must be an integer from 0 to 7"
		}
		cr = value
	}
	return api.QuicLbArg{SidLen: 4, Cr: uint8(cr)}, ""
}

// reportQuicCIDRefusal records one Warning per Service outside the cache lock.
func (m *Manager) reportQuicCIDRefusal(refusal *quicCIDRefusal) {
	svc, reason := refusal.service, refusal.reason
	klog.Warningf("service %s/%s: %s: %s", svc.Namespace, svc.Name, quicCIDRefused, reason)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	digest := sha256.Sum256([]byte(string(svc.UID) + "/" + svc.Name))
	name := fmt.Sprintf("quic-cid-%x", digest[:12])
	events := m.kubeClient.CoreV1().Events(svc.Namespace)
	event, err := events.Get(ctx, name, metav1.GetOptions{})
	now := metav1.Now()
	if apierrors.IsNotFound(err) {
		_, err = events.Create(ctx, &corev1.Event{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: svc.Namespace},
			InvolvedObject: corev1.ObjectReference{
				APIVersion: "v1", Kind: "Service", Namespace: svc.Namespace, Name: svc.Name, UID: svc.UID,
			},
			Type: corev1.EventTypeWarning, Reason: quicCIDRefused, Message: reason, Count: 1,
			FirstTimestamp: now, LastTimestamp: now, Source: corev1.EventSource{Component: "kube-loxilb"},
		}, metav1.CreateOptions{})
	} else if err == nil {
		event.Message = reason
		event.Count++
		event.LastTimestamp = now
		_, err = events.Update(ctx, event, metav1.UpdateOptions{})
	}
	if err != nil {
		klog.Warningf("cannot record quic-cid Service Event: %v", err)
	}
}
