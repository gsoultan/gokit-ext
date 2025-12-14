package nats

import (
	"context"
	stream_providers "gokit-ext/stream-providers"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type stream struct {
	js      jetstream.JetStream
	streams map[string]jetstream.Stream
}

func (s *stream) CreateStream(ctx context.Context, name string) (err error) {
	var stream jetstream.Stream
	if stream, err = s.js.Stream(ctx, name); err == nil {
		return err
	}
	s.streams[name] = stream
	return
}

func (s *stream) GetStream(name string) jetstream.Stream {
	return s.streams[name]
}

func (s *stream) makeStream(conn stream_providers.Connection[*nats.Conn]) {
	var err error
	if s.js, err = jetstream.New(conn.GetConnection()); err != nil {
		panic(err)
	}
}

func NewStream(conn stream_providers.Connection[*nats.Conn]) stream_providers.Stream[jetstream.Stream] {
	a := new(stream)
	a.streams = make(map[string]jetstream.Stream)
	a.makeStream(conn)
	return a
}
