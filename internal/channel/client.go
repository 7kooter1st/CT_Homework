package channel

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// TransferRequest соответствует HTTP Transfer канального уровня (п. 5.3.2).
type TransferRequest struct {
	SenderID   string `json:"sender_id"`
	SourceLang string `json:"source_lang,omitempty"`
	TargetLang string `json:"target_lang"`
	Text       string `json:"text"`
}

type Client struct {
	baseURL     string
	transferPath string
	httpClient  *http.Client
}

func New(baseURL, transferPath string) *Client {
	return &Client{
		baseURL:      baseURL,
		transferPath: transferPath,
		httpClient:   &http.Client{Timeout: 2 * time.Minute},
	}
}

func (c *Client) Transfer(ctx context.Context, req TransferRequest) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	url := c.baseURL + c.transferPath
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	r.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(r)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("channel transfer: %s", resp.Status)
	}
	return nil
}
