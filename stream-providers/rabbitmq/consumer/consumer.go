package consumer

import (
	"context"
	sp "gokit-ext/stream-providers"

	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

type consumerImpl[T Handler] struct {
	consumer *stream.Consumer
	handler  T
}

func (c *consumerImpl[T]) GetHandler() Handler {
	return c.handler
}

func (c *consumerImpl[T]) SetHandler(handler T) {
	c.handler = handler
}

func (c *consumerImpl[T]) makeConsumer(ctx context.Context, conn sp.Connection[*stream.Environment], parameters *Parameter) (err error) {
	c.consumer, err = conn.GetConnection().NewConsumer(parameters.StreamName, parameters.MessageHandler, parameters.ConsumerOptions)
	if err != nil {
		return err
	}
	if parameters.ConsumerOptions.ConsumerName == "" {
		parameters.ConsumerOptions.ConsumerName = parameters.StreamName
	}
	return nil
}

func NewConsumer(ctx context.Context, conn sp.Connection[*stream.Environment], parameter *Parameter) sp.Consumer[Handler] {
	a := new(consumerImpl[Handler])
	err := a.makeConsumer(ctx, conn, parameter)
	if err != nil {
		return nil
	}
	return a
}
