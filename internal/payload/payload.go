package payload

import (
	"fmt"
	"time"
)

type Payload struct { // было Paylod → исправлено
	ID       string
	Workload int
	StopChan chan bool
}

func New(id string, workload int) *Payload {
	return &Payload{
		ID:       id,
		Workload: workload,
		StopChan: make(chan bool),
	}
}

func (p *Payload) Start() {
	fmt.Printf("Payload %s started with workload %d%%\n", p.ID, p.Workload)
	go func() {
		for {
			select {
			case <-p.StopChan:
				fmt.Printf("Payload %s stopped\n", p.ID)
				return
			default:
				time.Sleep(1 * time.Second)
			}
		}
	}()
}

func (p *Payload) Stop() {
	p.StopChan <- true
}
