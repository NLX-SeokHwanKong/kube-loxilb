package loadbalancer

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"github.com/loxilb-io/kube-loxilb/pkg/agent/config"
)

type endpointSliceTestQueue struct {
	workqueue.RateLimitingInterface
	items []LbCacheKey
}

func (q *endpointSliceTestQueue) AddAfter(item interface{}, delay time.Duration) {
	if delay != endpointSliceCoalesceDelay {
		panic("unexpected coalescing delay")
	}
	q.items = append(q.items, item.(LbCacheKey))
}

func TestEndpointSliceEventsQueueOnlyReadyChangesForOwnedService(t *testing.T) {
	const namespace = "fixture"
	class, other := "example.test/ours", "example.test/other"
	services := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for name, lbClass := range map[string]*string{"ours": &class, "other": &other, "second": &class, "route": &class, "classless": nil} {
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
			Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer, LoadBalancerClass: lbClass}}
		if name == "route" {
			svc.Labels = map[string]string{gatewayRouteLabel: "true"}
		}
		if err := services.Add(svc); err != nil {
			t.Fatal(err)
		}
	}
	queue := &endpointSliceTestQueue{}
	manager := Manager{
		networkConfig: &config.NetworkConfig{LoxilbLoadBalancerClass: class},
		serviceLister: corelisters.NewServiceLister(services),
		queue:         queue,
	}
	handler := manager.endpointSliceHandler()
	makeSlice := func(service string, ipv4 ...string) *discoveryv1.EndpointSlice {
		return &discoveryv1.EndpointSlice{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Labels: map[string]string{discoveryv1.LabelServiceName: service}},
			Endpoints:  []discoveryv1.Endpoint{{Addresses: ipv4}},
		}
	}
	ready := makeSlice("ours", "192.0.2.1", "192.0.2.2")
	reordered := makeSlice("ours", "192.0.2.2", "192.0.2.1", "192.0.2.1")
	no := false
	unready := ready.DeepCopy()
	unready.Endpoints[0].Conditions.Ready = &no
	for _, svc := range []string{"other", "classless", "unknown", "route", ""} {
		handler.AddFunc(makeSlice(svc, "192.0.2.1"))
	}
	handler.AddFunc(unready)
	handler.UpdateFunc(ready, reordered)
	if len(queue.items) != 0 {
		t.Fatalf("unexpected no-op or foreign Service enqueue: %v", queue.items)
	}
	handler.AddFunc(ready)
	handler.UpdateFunc(ready, unready)
	handler.UpdateFunc(ready, makeSlice("second", "192.0.2.1", "192.0.2.2"))
	handler.DeleteFunc(cache.DeletedFinalStateUnknown{Obj: ready})
	wants := []string{"ours", "ours", "ours", "second", "ours"}
	if len(queue.items) != len(wants) {
		t.Fatalf("got %v; want %v", queue.items, wants)
	}
	for i, item := range queue.items {
		if item != (LbCacheKey{Namespace: namespace, Name: wants[i]}) {
			t.Errorf("enqueue %d: %v", i, item)
		}
	}
}
