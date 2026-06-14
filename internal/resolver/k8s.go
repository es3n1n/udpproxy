package resolver

import (
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
)

type K8s struct {
	backendPort uint16
	mu          sync.Mutex
	m           atomic.Pointer[map[[16]byte]netip.AddrPort]
}

func NewK8s(ctx context.Context, backendPort uint16) (*K8s, error) {
	cfg, err := buildConfig()
	if err != nil {
		return nil, fmt.Errorf("k8s config: %w", err)
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("k8s clientset: %w", err)
	}

	r := &K8s{backendPort: backendPort}
	empty := map[[16]byte]netip.AddrPort{}
	r.m.Store(&empty)

	factory := informers.NewSharedInformerFactoryWithOptions(cs, 10*time.Minute,
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.LabelSelector = LabelKey
		}),
	)
	informer := factory.Core().V1().Pods().Informer()
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { r.upsert(obj) },
		UpdateFunc: func(_, obj any) { r.upsert(obj) },
		DeleteFunc: r.onDelete,
	}); err != nil {
		return nil, fmt.Errorf("k8s handler: %w", err)
	}

	slog.Info("k8s informer starting", "label", LabelKey, "backendPort", backendPort)
	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		return nil, fmt.Errorf("k8s cache sync failed")
	}
	slog.Info("k8s cache synced", "instances", len(*r.m.Load()))
	return r, nil
}

func (r *K8s) Resolve(id [16]byte) (netip.AddrPort, bool) {
	ap, ok := (*r.m.Load())[id]
	return ap, ok
}

func (r *K8s) upsert(obj any) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	id, ok := decodeID(pod.Labels[LabelKey])
	if !ok {
		return
	}
	if !podReady(pod) {
		r.remove(id)
		return
	}
	ip, err := netip.ParseAddr(pod.Status.PodIP)
	if err != nil {
		r.remove(id)
		return
	}
	r.set(id, netip.AddrPortFrom(ip, r.backendPort))
}

func (r *K8s) onDelete(obj any) {
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	if id, ok := decodeID(pod.Labels[LabelKey]); ok {
		r.remove(id)
	}
}

func (r *K8s) set(id [16]byte, ap netip.AddrPort) {
	r.mu.Lock()
	defer r.mu.Unlock()
	old := *r.m.Load()
	if cur, ok := old[id]; ok && cur == ap {
		return
	}
	nm := make(map[[16]byte]netip.AddrPort, len(old)+1)
	for k, v := range old {
		nm[k] = v
	}
	nm[id] = ap
	r.m.Store(&nm)
	slog.Info("route set", "id", hex.EncodeToString(id[:]), "backend", ap)
}

func (r *K8s) remove(id [16]byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	old := *r.m.Load()
	if _, ok := old[id]; !ok {
		return
	}
	nm := make(map[[16]byte]netip.AddrPort, len(old))
	for k, v := range old {
		if k != id {
			nm[k] = v
		}
	}
	r.m.Store(&nm)
	slog.Info("route removed", "id", hex.EncodeToString(id[:]))
}

func podReady(p *corev1.Pod) bool {
	if p.Status.PodIP == "" || p.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func buildConfig() (*rest.Config, error) {
	if cfg, err := rest.InClusterConfig(); err == nil {
		return cfg, nil
	}
	return clientcmd.BuildConfigFromFlags("", "")
}
