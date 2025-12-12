package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"

	pb "microservice/proto"

	"google.golang.org/grpc"

	"microservice/internal/payload"
)

type AgentServer struct {
	pb.UnimplementedAgentServiceServer
	mu       sync.Mutex
	services map[string]*payload.Payload
}

func NewAgentServer() *AgentServer {
	return &AgentServer{
		services: make(map[string]*payload.Payload),
	}
}

func (s *AgentServer) StartPayload(ctx context.Context, req *pb.PayloadRequest) (*pb.PayloadResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.services[req.Id]; exists {
		return &pb.PayloadResponse{Status: "already running"}, nil
	}

	p := payload.New(req.Id, int(req.Workload))
	p.Start()
	s.services[req.Id] = p

	return &pb.PayloadResponse{Status: "started"}, nil

}

func (s *AgentServer) StopPayload(ctx context.Context, req *pb.PayloadRequest) (*pb.PayloadResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if p, ok := s.services[req.Id]; ok {
		p.Stop()
		delete(s.services, req.Id)
		return &pb.PayloadResponse{Status: "stopped"}, nil
	}

	return &pb.PayloadResponse{Status: "not found"}, nil

}

func (s *AgentServer) GetStatus(ctx context.Context, req *pb.Empty) (*pb.PayloadStatusResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	resp := &pb.PayloadStatusResponse{}
	for id, p := range s.services {
		state := p.ExportState()
		resp.States = append(resp.States, &pb.PayloadState{
			Id:       id,
			Workload: int32(state.Workload),
			Uptime:   state.Uptime,
			Crashed:  state.Crashed,
		})
	}
	return resp, nil

}

func main() {
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("listen error: %v", err)
	}

	server := grpc.NewServer()
	pb.RegisterAgentServiceServer(server, NewAgentServer())

	fmt.Println("Agent running on :50051")
	if err := server.Serve(lis); err != nil {
		log.Fatalf("serve error: %v", err)
	}

}
