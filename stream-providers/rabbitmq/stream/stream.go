package stream

import (
	"context"
	stream_providers "gokit-ext/stream-providers"

	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

type st struct {
	conn *stream.Environment
}

func (s *st) Create(ctx context.Context, name string) error {
	return s.conn.DeclareStream(name, new(stream.StreamOptions))
}

func NewStream(conn stream_providers.Connection[*stream.Environment]) stream_providers.Stream[any] {
	a := new(st)
	a.conn = conn.GetConnection()
	return a
}
