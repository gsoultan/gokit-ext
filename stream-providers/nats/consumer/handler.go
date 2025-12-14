package consumer

import (
	"context"
	"gokit-ext/consumer"

	"github.com/go-kit/kit/endpoint"
	"github.com/go-kit/kit/transport"
	"github.com/go-kit/log"
	"github.com/nats-io/nats.go/jetstream"
)

type handler struct {
	e            endpoint.Endpoint
	dec          consumer.DecodeRequestFunc[jetstream.Msg]
	enc          consumer.EncodeResponseFunc[jetstream.Msg]
	after        []consumer.ConsumerResponseFunc[jetstream.Msg]
	errorHandler transport.ErrorHandler
	finalizer    []consumer.ConsumerFinalizerFunc[jetstream.Msg]
}

func (c *handler) Consume(ctx context.Context) func(msg jetstream.Msg) {
	return func(msg jetstream.Msg) {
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

func (c *handler) onAfterConsume(ctx context.Context, msg jetstream.Msg) {
	for _, f := range c.after {
		ctx = f(ctx, msg)
	}
}

func (c *handler) onConsumerFinalizer(ctx context.Context, msg jetstream.Msg) {
	if len(c.finalizer) <= 0 {
		return
	}

	for _, f := range c.finalizer {
		f(ctx, msg)
	}
}

func NewConsumer(e endpoint.Endpoint, dec consumer.DecodeRequestFunc[jetstream.Msg], enc consumer.EncodeResponseFunc[jetstream.Msg], options ...consumer.ConsumerOption[*handler]) Handler {
	s := &handler{e: e, dec: dec, enc: enc}
	s.errorHandler = transport.NewLogErrorHandler(log.NewNopLogger())
	for _, option := range options {
		option(s)
	}
	return s
}
