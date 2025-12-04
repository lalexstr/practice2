package agent

import (
	"sync"

	"microservice/internal/payload"
	pb "microservice/proto"
)

type Agent struct {
	mu       sync.Mutex
	services map[string]*payload.Payload
}

func NewAgent() *Agent {
	return &Agent{
		services: make(map[string]*payload.Payload),
	}
}

func (a *Agent) StartPayload(req *pb.PayloadRequest) string {
	a.mu.Lock()
	defer a.mu.Unlock()

	if _, ok := a.services[req.Id]; ok {
		return "already running"
	}

	p := payload.New(req.Id, int(req.Workload))
	p.Start()
	a.services[req.Id] = p
	return "started"
}

func (a *Agent) StopPayload(req *pb.PayloadRequest) string {
	a.mu.Lock()
	defer a.mu.Unlock()

	if p, ok := a.services[req.Id]; ok {
		p.Stop()
		delete(a.services, req.Id)
		return "stopped"
	}
	return "not found"
}

func (a *Agent) ListPayloads() []string {
	a.mu.Lock()
	defer a.mu.Unlock()

	keys := make([]string, 0, len(a.services))
	for k := range a.services {
		keys = append(keys, k)
	}
	return keys
}
