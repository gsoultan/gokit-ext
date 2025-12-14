package consumer

import (
	"context"
	"gokit-ext/consumer"

	"github.com/go-kit/kit/endpoint"
	"github.com/go-kit/kit/transport"
	"github.com/go-kit/log"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

type handler struct {
	e            endpoint.Endpoint
	dec          consumer.DecodeRequestFunc[*amqp.Message]
	enc          consumer.EncodeResponseFunc[*amqp.Message]
	after        []consumer.ConsumerResponseFunc[*amqp.Message]
	errorHandler transport.ErrorHandler
	finalizer    []consumer.ConsumerFinalizerFunc[*amqp.Message]
}

func (c *handler) Consume(ctx context.Context) func(customerContext stream.ConsumerContext, msg *amqp.Message) {
	return func(customerContext stream.ConsumerContext, msg *amqp.Message) {
		var request, response any
		var err error

		defer c.onConsumerFinalizer(ctx, msg)

		if request, err = c.dec(ctx, msg); err != nil {
			c.errorHandler.Handle(ctx, err)
			return
		}

		if response, err = c.e(ctx, request); err != nil {
			c.errorHandler.Handle(ctx, err)
			return
		}

		for _, f := range c.after {
			ctx = f(ctx, msg)
		}

		_, err = c.enc(ctx, msg, response)
		c.errorHandler.Handle(ctx, err)
	}
}

func (c *handler) onAfterConsume(ctx context.Context, msg *amqp.Message) {
	for _, f := range c.after {
		ctx = f(ctx, msg)
	}
}

func (c *handler) onConsumerFinalizer(ctx context.Context, msg *amqp.Message) {
	if len(c.finalizer) <= 0 {
		return
	}
	for _, f := range c.finalizer {
		f(ctx, msg)
	}
}

func NewHandler(e endpoint.Endpoint, dec consumer.DecodeRequestFunc[*amqp.Message], enc consumer.EncodeResponseFunc[*amqp.Message], options ...consumer.ConsumerOption[*handler]) Handler {
	a := new(handler)
	a.e = e
	a.dec = dec
	a.enc = enc
	a.errorHandler = transport.NewLogErrorHandler(log.NewNopLogger())
	for _, option := range options {
		option(a)
	}
	return a
}
