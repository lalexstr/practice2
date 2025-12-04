package main

import (
	"context"
    "fmt"
    "log"
    "net"
    "sync"

	"microservice/internal/payload"
	pb "microservice/proto"

	"google.golang.org/grpc/reflection"

    "google.golang.org/grpc"
)

type server struct {
	pb.UnimplementedAgentServiceServer
	mu       sync.Mutex
	services map[string]*payload.Payload
}

func NewServer() *server {
	return &server{services: make(map[string]*payload.Payload)}
}

func (s *server) StartPayload(ctx context.Context, req *pb.PayloadRequest) (*pb.PayloadResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.services[req.Id]; ok {
		return &pb.PayloadResponse{Status: "already running"}, nil
	}

	p := payload.New(req.Id, int(req.Workload))
	p.Start()
	s.services[req.Id] = p
	return &pb.PayloadResponse{Status: "started"}, nil
}

func (s *server) StopPayload(ctx context.Context, req *pb.PayloadRequest) (*pb.PayloadResponse, error) {
    s.mu.Lock()
    defer s.mu.Unlock()

    if p, ok := s.services[req.Id]; ok {
        p.Stop()
        delete(s.services, req.Id)
        return &pb.PayloadResponse{Status: "stopped"}, nil
    }
    return &pb.PayloadResponse{Status: "not found"}, nil
}

func main() {
    lis, err := net.Listen("tcp", ":50051")
    if err != nil {
        log.Fatalf("failed to listen: %v", err)
    }

    s := grpc.NewServer()
    pb.RegisterAgentServiceServer(s, NewServer())

	reflection.Register(s)

    fmt.Println("Agent running on :50051")
    if err := s.Serve(lis); err != nil {
        log.Fatalf("failed to serve: %v", err)
    }
}
