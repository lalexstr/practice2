package main

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"microservice/internal/payload"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: payload <id> <workload>")
		return
	}

	id := os.Args[1]
	wl, err := strconv.Atoi(os.Args[2])
	if err != nil {
		fmt.Println("Invalid workload:", os.Args[2])
		return
	}

	p := payload.New(id, wl)
	p.Start()

	fmt.Println("Payload running. Press Ctrl+C to stop...")
	for {
		time.Sleep(1 * time.Second)
	}
}
