package database

import (
	"context"
)

type QueryOptions struct {
	Page     int
	PageSize int
	SortBy   string
	Desc     bool
}

type Paginated[T any] struct {
	Items      []T
	Page       int
	PageSize   int
	TotalItems int64
}

// Repository defines the common interface for all repositories
type Repository[T any, ID any] interface {
	Create(ctx context.Context, model *T) error
	Update(ctx context.Context, model *T) error
	Delete(ctx context.Context, id ID) error
	Get(ctx context.Context, id ID) (*T, error)
	Find(ctx context.Context, opts *QueryOptions) (*Paginated[*T], error)

	Exists(ctx context.Context, id ID) (bool, error)

	CreateBulk(ctx context.Context, models []*T) error
	DeleteBulk(ctx context.Context, ids []ID) error
}
