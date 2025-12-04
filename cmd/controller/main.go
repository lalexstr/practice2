package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"microservice/internal/cluster"
	"microservice/internal/common"
	"microservice/internal/config"
	pb "microservice/proto"

	"google.golang.org/grpc"
)

type AgentNode struct {
	Host string
	Port int
}

type Controller struct {
	cluster *cluster.Cluster
	nodes   []AgentNode

	token string

	minReplicas int
	maxReplicas int
}

func NewController() *Controller {
	nodesEnv := os.Getenv("AGENT_NODES")
	if nodesEnv == "" {
		// по умолчанию считаем, что есть один агент на localhost:50051
		nodesEnv = "localhost:50051"
	}

	var nodes []AgentNode
	for _, part := range strings.Split(nodesEnv, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		host, portStr, ok := strings.Cut(part, ":")
		if !ok {
			continue
		}
		port, err := strconv.Atoi(portStr)
		if err != nil {
			continue
		}
		nodes = append(nodes, AgentNode{Host: host, Port: port})
	}

	minReplicas := 0
	maxReplicas := 100
	if v := os.Getenv("MIN_REPLICAS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			minReplicas = n
		}
	}
	if v := os.Getenv("MAX_REPLICAS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			maxReplicas = n
		}
	}

	return &Controller{
		cluster:     cluster.NewCluster(),
		nodes:       nodes,
		token:       os.Getenv("CONTROLLER_TOKEN"),
		minReplicas: minReplicas,
		maxReplicas: maxReplicas,
	}
}

func (c *Controller) authorize(w http.ResponseWriter, r *http.Request) bool {
	if c.token == "" {
		return true
	}
	if r.Header.Get("X-Auth-Token") != c.token {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return false
	}
	return true
}

func (c *Controller) pickNode() AgentNode {
	if len(c.nodes) == 0 {
		return AgentNode{}
	}

	counts := make(map[string]int)
	for _, r := range c.cluster.List() {
		if r.Status == common.Running {
			counts[r.Host]++
		}
	}

	best := c.nodes[0]
	bestCount := counts[best.Host]
	for _, n := range c.nodes[1:] {
		if counts[n.Host] < bestCount {
			best = n
			bestCount = counts[n.Host]
		}
	}
	return best
}

func (c *Controller) addNodeHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !c.authorize(w, r) {
		return
	}
	var req struct {
		Host string `json:"host"`
		Port int    `json:"port"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Host == "" || req.Port == 0 {
		http.Error(w, "host and port required", http.StatusBadRequest)
		return
	}
	c.nodes = append(c.nodes, AgentNode{Host: req.Host, Port: req.Port})
	w.WriteHeader(http.StatusNoContent)
}

func (c *Controller) statusHandler(w http.ResponseWriter, r *http.Request) {
	data, err := c.cluster.StatusJSON()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (c *Controller) scaleHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !c.authorize(w, r) {
		return
	}
	var req struct {
		Replicas int `json:"replicas"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Replicas < 0 {
		http.Error(w, "replicas must be >= 0", http.StatusBadRequest)
		return
	}

	current := len(c.cluster.List())
	c.cluster.SetDesired(req.Replicas)

	if req.Replicas > current {
		// нужно поднять дополнительные реплики
		toAdd := req.Replicas - current
		for i := 0; i < toAdd; i++ {
			if err := c.startOneReplica(); err != nil {
				log.Printf("failed to start replica: %v", err)
			}
		}
	} else if req.Replicas < current {
		// нужно остановить лишние реплики
		toStop := current - req.Replicas
		reps := c.cluster.List()
		for i := 0; i < toStop && i < len(reps); i++ {
			if err := c.stopReplica(reps[i]); err != nil {
				log.Printf("failed to stop replica: %v", err)
			}
		}
	}

	w.WriteHeader(http.StatusNoContent)
}

func (c *Controller) startOneReplica() error {
	node := c.pickNode()
	if node.Host == "" {
		return fmt.Errorf("no available nodes")
	}

	id := fmt.Sprintf("replica-%d", rand.Int63())
	addr := fmt.Sprintf("%s:%d", node.Host, node.Port)

	conn, err := grpc.Dial(addr, grpc.WithInsecure())
	if err != nil {
		// если агент недоступен, считаем что нода упала
		log.Printf("agent %s unreachable: %v", addr, err)
		return err
	}
	defer conn.Close()

	client := pb.NewAgentServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cfg, err := config.LoadPayloadConfig(ctx, id)
	if err != nil {
		log.Printf("failed to load payload config for %s: %v, using defaults", id, err)
	}
	workload := int32(cfg.Workload)
	_, err = client.StartPayload(ctx, &pb.PayloadRequest{
		Id:       id,
		Workload: workload,
	})
	if err != nil {
		log.Printf("StartPayload on %s failed: %v", addr, err)
		return err
	}

	c.cluster.AddReplica(id, addr, int(workload))
	return nil
}

func (c *Controller) stopReplica(r *common.Replica) error {
	conn, err := grpc.Dial(r.Host, grpc.WithInsecure())
	if err != nil {
		log.Printf("agent %s unreachable when stopping: %v", r.Host, err)
		// считаем ноду упавшей, пометим реплику как stopped и удалим
		c.cluster.SetStatus(r.ID, common.Stopped)
		c.cluster.RemoveReplica(r.ID)
		return err
	}
	defer conn.Close()

	client := pb.NewAgentServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = client.StopPayload(ctx, &pb.PayloadRequest{
		Id: r.ID,
	})
	if err != nil {
		log.Printf("StopPayload on %s failed: %v", r.Host, err)
	}
	c.cluster.SetStatus(r.ID, common.Stopped)
	c.cluster.RemoveReplica(r.ID)
	return err
}

func (c *Controller) monitorLoop() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		desired := c.cluster.Desired()
		reps := c.cluster.List()

		for _, r := range reps {
			if r.Status != common.Running {
				continue
			}
			start := time.Now()
			conn, err := grpc.Dial(r.Host, grpc.WithInsecure(), grpc.WithBlock(), grpc.WithTimeout(3*time.Second))
			if err != nil {
				log.Printf("agent %s unreachable in monitor: %v", r.Host, err)
				c.cluster.SetStatus(r.ID, common.Stopped)
				c.cluster.RemoveReplica(r.ID)
				continue
			}
			latency := time.Since(start)
			conn.Close()
			log.Printf("healthcheck %s latency=%s", r.Host, latency)
		}

		var sumWorkload int
		var running int
		for _, r := range reps {
			if r.Status == common.Running {
				sumWorkload += r.Workload
				running++
			}
		}
		avgWorkload := 0
		if running > 0 {
			avgWorkload = sumWorkload / running
		}

		upThreshold := 70
		downThreshold := 30

		if avgWorkload > upThreshold && desired < c.maxReplicas {
			desired++
			c.cluster.SetDesired(desired)
			log.Printf("auto-scale: increasing desired replicas to %d (avg workload=%d)", desired, avgWorkload)
		}
		if avgWorkload < downThreshold && desired > c.minReplicas {
			desired--
			c.cluster.SetDesired(desired)
			log.Printf("auto-scale: decreasing desired replicas to %d (avg workload=%d)", desired, avgWorkload)
		}

		current := len(c.cluster.List())
		if current < desired {
			for i := 0; i < desired-current; i++ {
				if err := c.startOneReplica(); err != nil {
					log.Printf("auto-scale up failed: %v", err)
				}
			}
		} else if current > desired {
			toStop := current - desired
			reps = c.cluster.List()
			for i := 0; i < toStop && i < len(reps); i++ {
				if err := c.stopReplica(reps[i]); err != nil {
					log.Printf("auto-scale down failed: %v", err)
				}
			}
		}
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())

	ctrl := NewController()

	// HTTP API контроллера
	http.HandleFunc("/status", ctrl.statusHandler)
	http.HandleFunc("/scale", ctrl.scaleHandler)
	http.HandleFunc("/add-node", ctrl.addNodeHandler)

	port := os.Getenv("CONTROLLER_PORT")
	if port == "" {
		port = "8080"
	}

	go ctrl.monitorLoop()

	addr := net.JoinHostPort("0.0.0.0", port)
	log.Printf("Controller listening on %s", addr)
	if err := http.ListenAndServe(addr, nil); err != nil {
		log.Fatalf("controller failed: %v", err)
	}
}
