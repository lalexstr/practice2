package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	pb "microservice/proto"

	"google.golang.org/grpc"
)

type scaleRequest struct {
	Replicas int `json:"replicas"`
}

var controllerURL string
var controllerToken string

func doPostJSON(url string, body any) error {
	data, _ := json.Marshal(body)
	req, _ := http.NewRequest("POST", url, bytes.NewReader(data))
	req.Header.Set("Content-Type", "application/json")
	if controllerToken != "" {
		req.Header.Set("X-Auth-Token", controllerToken)
	}

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("request failed: %s %s", resp.Status, string(b))
	}
	return nil

}

func getStatusHTTP(url string) error {
	resp, err := http.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	fmt.Println(string(body))
	return nil
}

func getGRPCStatus(agentAddr string) error {
	conn, err := grpc.Dial(agentAddr, grpc.WithInsecure(), grpc.WithBlock(), grpc.WithTimeout(3*time.Second))
	if err != nil {
		return err
	}
	defer conn.Close()

	client := pb.NewAgentServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	statusResp, err := client.GetStatus(ctx, &pb.Empty{})
	if err != nil {
		return err
	}

	fmt.Printf("Payloads on %s:\n", agentAddr)
	for _, state := range statusResp.States {
		fmt.Printf("  Payload %s: workload=%d%% crashed=%v\n", state.Id, state.Workload, state.Crashed)
	}

	return nil

}

func statusHandler(w http.ResponseWriter, r *http.Request) {
	resp, err := http.Get(controllerURL + "/status")
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	w.Header().Set("Content-Type", "application/json")
	w.Write(body)
}

func scaleHandler(w http.ResponseWriter, r *http.Request) {
	var req scaleRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if err := doPostJSON(controllerURL+"/scale", req); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	w.WriteHeader(204)
}

func cliMain() {
	if len(os.Args) < 2 {
		fmt.Println("Usage:\n  client scale <replicas>\n  client status\n  client grpc-status <agent_host:port>")
		os.Exit(1)
	}

	cmd := os.Args[1]

	switch cmd {
	case "scale":
		if len(os.Args) < 3 {
			fmt.Println("scale requires <replicas>")
			os.Exit(1)
		}
		replicas, err := strconv.Atoi(os.Args[2])
		if err != nil {
			log.Fatal(err)
		}
		if err := doPostJSON(controllerURL+"/scale", scaleRequest{Replicas: replicas}); err != nil {
			log.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
		getStatusHTTP(controllerURL + "/status")

	case "status":
		if err := getStatusHTTP(controllerURL + "/status"); err != nil {
			log.Fatal(err)
		}

	case "grpc-status":
		if len(os.Args) < 3 {
			fmt.Println("grpc-status requires <agent_host:port>")
			os.Exit(1)
		}
		agentAddr := os.Args[2]
		if err := getGRPCStatus(agentAddr); err != nil {
			log.Fatal(err)
		}

	default:
		fmt.Println("Unknown command:", cmd)
		os.Exit(1)
	}

}

func main() {
	controllerURL = os.Getenv("CONTROLLER_URL")
	if controllerURL == "" {
		controllerURL = "[http://localhost:8080](http://localhost:8080)"
	}
	controllerToken = os.Getenv("CONTROLLER_TOKEN")

	if len(os.Args) > 1 {
		cliMain()
		return
	}

	port := os.Getenv("CLIENT_PORT")
	if port == "" {
		port = "9090"
	}

	http.HandleFunc("/status", statusHandler)
	http.HandleFunc("/scale", scaleHandler)

	fmt.Println("Client HTTP server running on :" + port)
	log.Fatal(http.ListenAndServe(":"+port, nil))

}
