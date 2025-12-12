package common

import "time"

type ReplicaStatus string

const (
	Running ReplicaStatus = "running"
	Stopped ReplicaStatus = "stopped"
	Crashed ReplicaStatus = "crashed"
)

type Replica struct {
	ID        string        `json:"id"`
	Host      string        `json:"host"`
	Status    ReplicaStatus `json:"status"`
	StartTime time.Time     `json:"start_time"`
	Workload  int           `json:"workload"`
}
