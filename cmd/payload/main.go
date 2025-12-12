package main

import (
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"microservice/internal/payload"
)

func main() {
	if len(os.Args) < 4 {
		fmt.Println("Usage: payload <id> <workload> <port>")
		return
	}

	id := os.Args[1]
	workload, err := strconv.Atoi(os.Args[2])
	if err != nil {
		fmt.Println("Invalid workload:", os.Args[2])
		return
	}
	port, err := strconv.Atoi(os.Args[3])
	if err != nil {
		fmt.Println("Invalid port:", os.Args[3])
		return
	}

	p := payload.New(id, workload)
	p.Start()
	p.StartHTTPServer(port)

	fmt.Println("[SPP] Running... Press Ctrl+C to stop")

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	fmt.Println("[SPP] Graceful shutdown...")
	p.Stop()
}
