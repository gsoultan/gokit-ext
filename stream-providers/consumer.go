package stream_providers

import (
	"context"
)

type Consumer[T any] interface {
	Consume(context.Context) T
	Close() (err error)
}
