package schema

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type RegistryClient struct {
	baseURL string
	client  *http.Client
}

type Registration struct {
	ID      int
	Version int
	Subject string
}

func NewRegistryClient(baseURL string) *RegistryClient {
	return &RegistryClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

func (c *RegistryClient) RegisterAvro(ctx context.Context, subject string, schema string) (Registration, error) {
	payload := map[string]string{
		"schemaType": "AVRO",
		"schema":     schema,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return Registration{}, err
	}

	url := fmt.Sprintf("%s/subjects/%s/versions", c.baseURL, subject)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return Registration{}, err
	}
	req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")

	resp, err := c.client.Do(req)
	if err != nil {
		return Registration{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		response, _ := io.ReadAll(resp.Body)
		return Registration{}, fmt.Errorf("schema registry returned %s: %s", resp.Status, strings.TrimSpace(string(response)))
	}

	var registered struct {
		ID int `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&registered); err != nil {
		return Registration{}, err
	}

	latest, err := c.latest(ctx, subject)
	if err != nil {
		return Registration{}, err
	}
	latest.ID = registered.ID
	return latest, nil
}

func (c *RegistryClient) latest(ctx context.Context, subject string) (Registration, error) {
	url := fmt.Sprintf("%s/subjects/%s/versions/latest", c.baseURL, subject)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return Registration{}, err
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return Registration{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		response, _ := io.ReadAll(resp.Body)
		return Registration{}, fmt.Errorf("schema registry latest returned %s: %s", resp.Status, strings.TrimSpace(string(response)))
	}

	var latest struct {
		Subject string `json:"subject"`
		ID      int    `json:"id"`
		Version int    `json:"version"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&latest); err != nil {
		return Registration{}, err
	}

	return Registration{
		ID:      latest.ID,
		Version: latest.Version,
		Subject: latest.Subject,
	}, nil
}
