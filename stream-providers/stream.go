package stream_providers

import "context"

type Stream[T any] interface {
	Create(ctx context.Context, name string) error
}
