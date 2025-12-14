package consumer

import "github.com/nats-io/nats.go/jetstream"

type Parameter struct {
	Config jetstream.ConsumerConfig
	Stream jetstream.Stream
}
