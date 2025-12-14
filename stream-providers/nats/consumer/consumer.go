package consumer

import (
	"context"
	stream_providers "gokit-ext/stream-providers"

	"github.com/nats-io/nats.go/jetstream"
)

type consumerImpl struct {
	consumers map[string]jetstream.Consumer
}

func (c *consumerImpl) GetConsumers() []jetstream.Consumer {
	var consumers []jetstream.Consumer
	for _, d := range c.consumers {
		consumers = append(consumers, d)
	}
	return consumers
}

func (c *consumerImpl) GetConsumer(name string) jetstream.Consumer {
	return c.consumers[name]
}

func (c *consumerImpl) AddConsumer(ctx context.Context, param Parameter) (err error) {
	c.consumers[param.Config.Name], err = param.Stream.CreateOrUpdateConsumer(ctx, param.Config)
	return
}

func NewConsumer() stream_providers.Consumer[jetstream.Consumer, Parameter] {
	a := new(consumerImpl)
	a.consumers = make(map[string]jetstream.Consumer)
	return a
}
