package payload

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"sync"
	"time"
)

type Status string

const (
	StatusRunning Status = "running"
	StatusStopped Status = "stopped"
	StatusCrashed Status = "crashed"
)

type Payload struct {
	ID        string
	Workload  int
	StartTime time.Time
	StopChan  chan struct{}
	Status    Status
	Crashed   bool
	mu        sync.RWMutex
}

type ExportedState struct {
	ID       string `json:"id"`
	Uptime   string `json:"uptime"`
	Crashed  bool   `json:"crashed"`
	Workload int    `json:"workload"`
}

func New(id string, workload int) *Payload {
	return &Payload{
		ID:       id,
		Workload: workload,
		StopChan: make(chan struct{}),
		Status:   StatusStopped,
	}
}

func (p *Payload) Start() {
	p.mu.Lock()
	p.Status = StatusRunning
	p.StartTime = time.Now()
	p.Crashed = false
	p.mu.Unlock()

	fmt.Printf("[SPP] Payload %s started (workload %d%%)\n", p.ID, p.Workload)
	go p.worker()

}

func (p *Payload) worker() {
	for {
		select {
		case <-p.StopChan:
			p.mu.Lock()
			p.Status = StatusStopped
			p.mu.Unlock()
			fmt.Printf("[SPP] Payload %s stopped\n", p.ID)
			return
		default:
			p.simulateLoad()
			p.simulateCrash()
			time.Sleep(100 * time.Millisecond)
		}
	}
}

func (p *Payload) simulateLoad() {
	for i := 0; i < p.Workload*1000; i++ {
		_ = i * i
	}
}

func (p *Payload) simulateCrash() {
	if rand.Float64() < 0.003 {
		p.mu.Lock()
		p.Status = StatusCrashed
		p.Crashed = true
		p.mu.Unlock()
		fmt.Printf("[SPP] Payload %s crashed!\n", p.ID)
	}
}

func (p *Payload) Stop() {
	close(p.StopChan)
}

func (p *Payload) ExportState() ExportedState {
	p.mu.RLock()
	defer p.mu.RUnlock()

	uptime := "0s"
	if !p.StartTime.IsZero() {
		uptime = time.Since(p.StartTime).Round(time.Millisecond).String()
	}

	return ExportedState{
		ID:       p.ID,
		Uptime:   uptime,
		Crashed:  p.Crashed,
		Workload: p.Workload,
	}

}

func (p *Payload) StartHTTPServer(port int) {
	http.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(p.ExportState())
	})

	addr := fmt.Sprintf(":%d", port)
	fmt.Printf("[SPP] Status endpoint running on %s\n", addr)
	go http.ListenAndServe(addr, nil)

}

func (p *Payload) UpdateConfig(workload int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.Workload = workload
	fmt.Printf("[SPP] Payload %s updated workload to %d%%\n", p.ID, p.Workload)
}
