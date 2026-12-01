package loadbalancer

import (
	"maps"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/client-go/tools/cache"
)

// Enqueue close add/remove notifications for the same Service together.
const endpointSliceCoalesceDelay = 200 * time.Millisecond

func (m *Manager) endpointSliceHandler() cache.ResourceEventHandlerFuncs {
	return cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) { m.endpointSliceChanged(nil, endpointSliceFromEvent(obj)) },
		UpdateFunc: func(old, cur interface{}) {
			m.endpointSliceChanged(endpointSliceFromEvent(old), endpointSliceFromEvent(cur))
		},
		DeleteFunc: func(obj interface{}) { m.endpointSliceChanged(endpointSliceFromEvent(obj), nil) },
	}
}

func endpointSliceFromEvent(obj interface{}) *discoveryv1.EndpointSlice {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	slice, _ := obj.(*discoveryv1.EndpointSlice)
	return slice
}

func sliceOwner(slice *discoveryv1.EndpointSlice) LbCacheKey {
	if slice == nil {
		return LbCacheKey{}
	}
	return LbCacheKey{Namespace: slice.Namespace, Name: slice.Labels[discoveryv1.LabelServiceName]}
}

func readySliceAddresses(slice *discoveryv1.EndpointSlice) map[string]struct{} {
	if slice == nil {
		return nil
	}
	addresses := make(map[string]struct{})
	for _, endpoint := range slice.Endpoints {
		// Match the existing Service endpoint reader: unknown readiness is usable.
		if endpoint.Conditions.Ready != nil && !*endpoint.Conditions.Ready {
			continue
		}
		for _, address := range endpoint.Addresses {
			addresses[address] = struct{}{}
		}
	}
	return addresses
}

func (m *Manager) endpointSliceChanged(oldSlice, newSlice *discoveryv1.EndpointSlice) {
	oldOwner, newOwner := sliceOwner(oldSlice), sliceOwner(newSlice)
	oldReady, newReady := readySliceAddresses(oldSlice), readySliceAddresses(newSlice)
	if oldOwner == newOwner {
		if !maps.Equal(oldReady, newReady) {
			m.enqueueEndpointSliceOwner(newOwner)
		}
		return
	}
	if len(oldReady) != 0 {
		m.enqueueEndpointSliceOwner(oldOwner)
	}
	if len(newReady) != 0 {
		m.enqueueEndpointSliceOwner(newOwner)
	}
}

func (m *Manager) enqueueEndpointSliceOwner(owner LbCacheKey) {
	if owner.Name == "" || owner.Namespace == "" {
		return
	}
	svc, err := m.serviceLister.Services(owner.Namespace).Get(owner.Name)
	if err != nil || svc.Spec.Type != corev1.ServiceTypeLoadBalancer ||
		svc.Labels[gatewayRouteLabel] == "true" || svc.Spec.LoadBalancerClass == nil || *svc.Spec.LoadBalancerClass != m.networkConfig.LoxilbLoadBalancerClass {
		return
	}
	m.queue.AddAfter(owner, endpointSliceCoalesceDelay)
}
