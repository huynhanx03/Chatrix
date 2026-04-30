package driven

import (
	"context"
	"net/http"
)

type ForwardIncrementRequest struct {
	RoomID string
	UserID string
	Delta  float64
	Header http.Header
}

type ForwardIncrementResponse struct {
	StatusCode int
	Body       []byte
}

type ScoreForwarder interface {
	ForwardIncrement(ctx context.Context, owner Node, req ForwardIncrementRequest) (*ForwardIncrementResponse, error)
}
