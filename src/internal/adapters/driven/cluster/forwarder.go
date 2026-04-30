package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	drivenports "github.com/huynhanx03/chatrix/internal/ports/driven"
)

const forwardedHeader = "X-Chatrix-Forwarded"

type HTTPForwarder struct {
	client *http.Client
}

var _ drivenports.ScoreForwarder = (*HTTPForwarder)(nil)

func NewHTTPForwarder(client *http.Client) *HTTPForwarder {
	if client == nil {
		client = &http.Client{}
	}
	return &HTTPForwarder{client: client}
}

func (f *HTTPForwarder) ForwardIncrement(ctx context.Context, owner Node, req drivenports.ForwardIncrementRequest) (*drivenports.ForwardIncrementResponse, error) {
	baseURL, err := normalizeBaseURL(owner.Addr)
	if err != nil {
		return nil, fmt.Errorf("invalid owner address %q: %w", owner.Addr, err)
	}
	endpoint := fmt.Sprintf("%s/api/v1/rooms/%s/scores/%s/increment", baseURL, url.PathEscape(req.RoomID), url.PathEscape(req.UserID))
	body, err := json.Marshal(map[string]any{"delta": req.Delta})
	if err != nil {
		return nil, fmt.Errorf("marshal forward body: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create forward request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set(forwardedHeader, "1")

	for name, values := range req.Header {
		if len(values) == 0 {
			continue
		}
		if strings.EqualFold(name, "Content-Length") || strings.EqualFold(name, "Host") {
			continue
		}
		for _, value := range values {
			httpReq.Header.Add(name, value)
		}
	}

	resp, err := f.client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("forward increment request: %w", err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read forward response: %w", err)
	}

	return &drivenports.ForwardIncrementResponse{
		StatusCode: resp.StatusCode,
		Body:       respBody,
	}, nil
}

func normalizeBaseURL(addr string) (string, error) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return "", fmt.Errorf("empty address")
	}
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		return strings.TrimRight(addr, "/"), nil
	}
	return "http://" + strings.TrimRight(addr, "/"), nil
}
