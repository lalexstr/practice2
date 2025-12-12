package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "microservice/proto"

	"google.golang.org/grpc"

	"microservice/internal/cluster"
	"microservice/internal/common"
)

type AgentNode struct {
	Host string
	Port int
}

type Controller struct {
	cluster *cluster.Cluster
	nodes   []AgentNode
	token   string
	mu      sync.Mutex

	minReplicas int
	maxReplicas int
}

func NewController() *Controller {
	nodesEnv := os.Getenv("AGENT_NODES")
	if nodesEnv == "" {
		nodesEnv = "localhost:50051"
	}

	var nodes []AgentNode
	for _, n := range strings.Split(nodesEnv, ",") {
		host, portStr, _ := strings.Cut(n, ":")
		port, _ := strconv.Atoi(portStr)
		nodes = append(nodes, AgentNode{Host: host, Port: port})
	}

	minReplicas := 1
	maxReplicas := 10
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

func (c *Controller) addNodeHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if r.Header.Get("X-Auth-Token") != c.token {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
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

	c.mu.Lock()
	c.nodes = append(c.nodes, AgentNode{Host: req.Host, Port: req.Port})
	c.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
	fmt.Fprintln(w, "node added")

}

func (c *Controller) statusHandler(w http.ResponseWriter, r *http.Request) {
	data, _ := c.cluster.StatusJSON()
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (c *Controller) scaleHandler(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Replicas int `json:"replicas"`
	}
	json.NewDecoder(r.Body).Decode(&req)

	if req.Replicas < 0 {
		req.Replicas = 0
	}
	if req.Replicas < c.minReplicas {
		req.Replicas = c.minReplicas
	}
	if req.Replicas > c.maxReplicas {
		req.Replicas = c.maxReplicas
	}

	c.cluster.SetDesired(req.Replicas)
	w.WriteHeader(http.StatusNoContent)

}

func (c *Controller) pickNode() AgentNode {
	c.mu.Lock()
	defer c.mu.Unlock()

	loads := make(map[string]int)
	for _, r := range c.cluster.List() {
		if r.Status == common.Running {
			loads[r.Host] += r.Workload
		}
	}

	minLoad := int(^uint(0) >> 1)
	var candidates []AgentNode
	for _, n := range c.nodes {
		l := loads[n.Host]
		if l < minLoad {
			minLoad = l
			candidates = []AgentNode{n}
		} else if l == minLoad {
			candidates = append(candidates, n)
		}
	}

	if len(candidates) == 0 {
		return AgentNode{}
	}

	return candidates[rand.Intn(len(candidates))]
}

func (c *Controller) startOneReplica() {
	node := c.pickNode()
	if node.Host == "" {
		log.Println("no available nodes")
		return
	}

	id := fmt.Sprintf("payload-%d", rand.Int63())
	addr := fmt.Sprintf("%s:%d", node.Host, node.Port)

	conn, err := grpc.Dial(addr, grpc.WithInsecure())
	if err != nil {
		log.Printf("agent %s unreachable: %v", addr, err)
		return
	}
	defer conn.Close()

	client := pb.NewAgentServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	workload := int32(50 + rand.Int31n(50))
	_, err = client.StartPayload(ctx, &pb.PayloadRequest{
		Id:       id,
		Workload: workload,
	})
	if err != nil {
		log.Printf("failed to start payload on %s: %v", addr, err)
		return
	}

	c.cluster.AddReplica(id, addr, int(workload))

}

func (c *Controller) stopReplica(r *common.Replica) {
	conn, err := grpc.Dial(r.Host, grpc.WithInsecure())
	if err != nil {
		log.Printf("agent %s unreachable: %v", r.Host, err)
		c.cluster.SetStatus(r.ID, common.Stopped)
		c.cluster.RemoveReplica(r.ID)
		return
	}
	defer conn.Close()

	client := pb.NewAgentServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = client.StopPayload(ctx, &pb.PayloadRequest{Id: r.ID})
	if err != nil {
		log.Printf("failed to stop payload on %s: %v", r.Host, err)
	}
	c.cluster.SetStatus(r.ID, common.Stopped)
	c.cluster.RemoveReplica(r.ID)

}

func (c *Controller) monitorLoop() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		desired := c.cluster.Desired()
		reps := c.cluster.List()

		running := 0
		for _, r := range reps {
			if r.Status != common.Running {
				continue
			}

			conn, err := grpc.Dial(r.Host, grpc.WithInsecure(), grpc.WithBlock(), grpc.WithTimeout(3*time.Second))
			if err != nil {
				log.Printf("agent %s unreachable in monitor: %v", r.Host, err)
				c.cluster.SetStatus(r.ID, common.Stopped)
				c.cluster.RemoveReplica(r.ID)
				continue
			}

			client := pb.NewAgentServiceClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			statusResp, err := client.GetStatus(ctx, &pb.Empty{})
			cancel()
			conn.Close()

			if err != nil {
				log.Printf("failed to get status from %s: %v", r.Host, err)
				c.cluster.SetStatus(r.ID, common.Stopped)
				c.cluster.RemoveReplica(r.ID)
				continue
			}

			found := false
			for _, state := range statusResp.States {
				if state.Id == r.ID && state.Crashed {
					found = true
					break
				}
			}

			if found {
				c.cluster.SetStatus(r.ID, common.Stopped)
				c.cluster.RemoveReplica(r.ID)
				log.Printf("replica %s crashed, will restart", r.ID)
				c.startOneReplica()
			} else {
				running++
			}
		}

		if running < desired {
			for i := 0; i < desired-running; i++ {
				c.startOneReplica()
			}
		}
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())
	ctrl := NewController()

	http.HandleFunc("/status", ctrl.statusHandler)
	http.HandleFunc("/scale", ctrl.scaleHandler)
	http.HandleFunc("/add-node", ctrl.addNodeHandler)

	port := os.Getenv("CONTROLLER_PORT")
	if port == "" {
		port = "8080"
	}

	go ctrl.monitorLoop()

	addr := fmt.Sprintf("0.0.0.0:%s", port)
	log.Printf("Controller running on %s", addr)
	http.ListenAndServe(addr, nil)

}
