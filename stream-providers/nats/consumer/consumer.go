package consumer

import (
	"context"
	"errors"
	stream_providers "gokit-ext/stream-providers"

	"github.com/go-kit/kit/transport"
	"github.com/go-kit/log"
	"github.com/nats-io/nats.go/jetstream"
)

type consumerImpl[T Handler] struct {
	consumer     jetstream.Consumer
	conParam     *Parameter
	errorHandler transport.ErrorHandler
}

func (c *consumerImpl[T]) Consume(ctx context.Context) T {
	return func(msg jetstream.Msg) {
		var request, response any
		var err error

		defer c.onConsumerFinalizer(ctx, msg)

		if request, err = c.conParam.Decode(ctx, msg); err != nil {
			c.errorHandler.Handle(ctx, err)
			return
		}

		if response, err = c.conParam.Endpoint(ctx, request); err != nil {
			c.errorHandler.Handle(ctx, err)
			return
		}

		for _, f := range c.conParam.After {
			ctx = f(ctx, msg)
		}

		_, err = c.conParam.Encode(ctx, msg, response)
		c.errorHandler.Handle(ctx, err)
	}
}

func (c *consumerImpl[T]) onAfterConsume(ctx context.Context, msg jetstream.Msg) {
	for _, f := range c.conParam.After {
		ctx = f(ctx, msg)
	}
}

func (c *consumerImpl[T]) onConsumerFinalizer(ctx context.Context, msg jetstream.Msg) {
	if len(c.conParam.Finalizer) <= 0 {
		return
	}

	for _, f := range c.conParam.Finalizer {
		f(ctx, msg)
	}
}

func (c *consumerImpl[T]) Close() (err error) {
	return nil
}

func (c *consumerImpl[T]) makeConsumer(ctx context.Context, stream jetstream.Stream, param *Parameter) (err error) {
	c.consumer, err = stream.CreateOrUpdateConsumer(ctx, param.Config)
	return err
}

func NewConsumer(ctx context.Context, stream jetstream.Stream, param *Parameter) stream_providers.Consumer[Handler] {
	a := new(consumerImpl[Handler])
	a.conParam = param
	a.errorHandler = transport.NewLogErrorHandler(log.NewNopLogger())
	if err := a.makeConsumer(ctx, stream, param); err != nil {
		panic(errors.New("consumer initialization failed: " + err.Error()))
	}
	return a
}
