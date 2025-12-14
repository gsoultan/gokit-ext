package consumer

import (
	"context"

	"github.com/nats-io/nats.go/jetstream"
)

type Handler interface {
	Consume(ctx context.Context) func(msg jetstream.Msg)
}
