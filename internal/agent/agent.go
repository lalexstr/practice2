package agent

import (
	"sync"

	"microservice/internal/payload"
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

func (a *Agent) StartPayload(id string, workload int) string {
	a.mu.Lock()
	defer a.mu.Unlock()

	if _, ok := a.services[id]; ok {
		return "already running"
	}

	p := payload.New(id, workload)
	p.Start()
	a.services[id] = p
	return "started"
}

func (a *Agent) StopPayload(id string) string {
	a.mu.Lock()
	defer a.mu.Unlock()

	if p, ok := a.services[id]; ok {
		p.Stop()
		delete(a.services, id)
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
