package cluster

import (
	"encoding/json"
	"sort"
	"sync"
	"time"

	"microservice/internal/common"
)

type Cluster struct {
	mu sync.Mutex

	replicas map[string]*common.Replica

	desiredReplicas int
}

func NewCluster() *Cluster {
	return &Cluster{
		replicas:        make(map[string]*common.Replica),
		desiredReplicas: 0,
	}
}

func (c *Cluster) Desired() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.desiredReplicas
}

func (c *Cluster) SetDesired(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n < 0 {
		n = 0
	}
	c.desiredReplicas = n
}

func (c *Cluster) AddReplica(id, host string, workload int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.replicas[id] = &common.Replica{
		ID:        id,
		Host:      host,
		Status:    common.Running,
		StartTime: time.Now(),
		Workload:  workload,
	}
}

func (c *Cluster) RemoveReplica(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.replicas, id)
}

func (c *Cluster) SetStatus(id string, status common.ReplicaStatus) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r, ok := c.replicas[id]; ok {
		r.Status = status
	}
}

func (c *Cluster) List() []*common.Replica {
	c.mu.Lock()
	defer c.mu.Unlock()

	out := make([]*common.Replica, 0, len(c.replicas))
	for _, r := range c.replicas {
		cp := *r
		out = append(out, &cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (c *Cluster) StatusJSON() ([]byte, error) {
	type status struct {
		Desired  int               `json:"desired_replicas"`
		Replicas []*common.Replica `json:"replicas"`
	}

	s := status{
		Desired:  c.Desired(),
		Replicas: c.List(),
	}
	return json.MarshalIndent(s, "", "  ")
}
