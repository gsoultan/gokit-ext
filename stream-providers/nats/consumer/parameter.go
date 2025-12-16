package consumer

import (
	"gokit-ext/consumer"

	"github.com/go-kit/kit/endpoint"
	"github.com/nats-io/nats.go/jetstream"
)

type Parameter struct {
	Config    jetstream.ConsumerConfig
	Stream    jetstream.Stream
	Endpoint  endpoint.Endpoint
	Decode    consumer.DecodeRequestFunc[jetstream.Msg]
	Encode    consumer.EncodeResponseFunc[jetstream.Msg]
	After     []consumer.ConsumerResponseFunc[jetstream.Msg]
	Finalizer []consumer.ConsumerFinalizerFunc[jetstream.Msg]
}
