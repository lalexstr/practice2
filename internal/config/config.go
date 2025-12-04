package config

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"
)

type PayloadConfig struct {
	Workload int `json:"workload"`
}

func LoadPayloadConfig(ctx context.Context, serviceID string) (PayloadConfig, error) {
	endpoint := os.Getenv("S3_ENDPOINT")
	bucket := os.Getenv("S3_BUCKET")

	if endpoint == "" || bucket == "" {
		return PayloadConfig{Workload: 50}, nil
	}

	url := fmt.Sprintf("%s/%s/%s.json", endpoint, bucket, serviceID)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return PayloadConfig{}, err
	}

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			DialContext: (&net.Dialer{
				Timeout: 5 * time.Second,
			}).DialContext,
		},
	}

	resp, err := client.Do(req)
	if err != nil {
		return PayloadConfig{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return PayloadConfig{}, fmt.Errorf("unexpected status from S3: %s", resp.Status)
	}

	var cfg PayloadConfig
	if err := json.NewDecoder(resp.Body).Decode(&cfg); err != nil {
		return PayloadConfig{}, err
	}
	if cfg.Workload <= 0 {
		cfg.Workload = 50
	}
	return cfg, nil
}
