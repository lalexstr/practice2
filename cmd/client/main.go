package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"time"
)

type scaleRequest struct {
	Replicas int `json:"replicas"`
}

func doPostJSON(url, token string, body any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("X-Auth-Token", token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("request to %s failed: %s: %s", url, resp.Status, string(b))
	}
	return nil
}

func getStatus(url string) error {
	resp, err := http.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	fmt.Println(string(b))
	return nil
}

func main() {
	base := os.Getenv("CONTROLLER_URL")
	if base == "" {
		base = "http://localhost:8080"
	}

	token := os.Getenv("CONTROLLER_TOKEN")

	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage:")
		fmt.Fprintln(os.Stderr, "  client scale <replicas>")
		fmt.Fprintln(os.Stderr, "  client status")
		os.Exit(1)
	}

	cmd := os.Args[1]

	switch cmd {
	case "scale":
		if len(os.Args) < 3 {
			fmt.Fprintln(os.Stderr, "scale requires <replicas>")
			os.Exit(1)
		}
		var replicas int
		_, err := fmt.Sscanf(os.Args[2], "%d", &replicas)
		if err != nil {
			fmt.Fprintln(os.Stderr, "invalid replicas value:", os.Args[2])
			os.Exit(1)
		}
		if err := doPostJSON(base+"/scale", token, scaleRequest{Replicas: replicas}); err != nil {
			log.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
		if err := getStatus(base + "/status"); err != nil {
			log.Fatal(err)
		}
	case "status":
		if err := getStatus(base + "/status"); err != nil {
			log.Fatal(err)
		}
	default:
		fmt.Fprintln(os.Stderr, "unknown command:", cmd)
		os.Exit(1)
	}
}
