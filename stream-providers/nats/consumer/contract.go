package consumer

import (
	"github.com/nats-io/nats.go/jetstream"
)

type Handler func(msg jetstream.Msg)
