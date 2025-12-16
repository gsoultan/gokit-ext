package consumer

import (
	"context"
	"errors"
	"gokit-ext/consumer"
	sp "gokit-ext/stream-providers"

	"github.com/go-kit/kit/endpoint"
	"github.com/go-kit/kit/transport"
	"github.com/go-kit/log"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/ha"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

type consumerImpl[T Handler] struct {
	consumer     *ha.ReliableConsumer
	conParam     *Parameter
	after        []consumer.ConsumerResponseFunc[*amqp.Message]
	errorHandler transport.ErrorHandler
	finalizer    []consumer.ConsumerFinalizerFunc[*amqp.Message]
	e            endpoint.Endpoint
	d            consumer.DecodeRequestFunc[*amqp.Message]
	encode       consumer.EncodeResponseFunc[*amqp.Message]
}

func (c *consumerImpl[T]) Close() (err error) {
	return c.consumer.Close()
}

func (c *consumerImpl[T]) Consume(ctx context.Context) T {
	return func(customerContext stream.ConsumerContext, msg *amqp.Message) {
		var request, response any
		var err error

		defer c.onConsumerFinalizer(ctx, msg)

		if request, err = c.d(ctx, msg); err != nil {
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

		_, err = c.encode(ctx, msg, response)
		c.errorHandler.Handle(ctx, err)
	}
}

func (c *consumerImpl[T]) onAfterConsume(ctx context.Context, msg *amqp.Message) {
	for _, f := range c.after {
		ctx = f(ctx, msg)
	}
}

func (c *consumerImpl[T]) onConsumerFinalizer(ctx context.Context, msg *amqp.Message) {
	if len(c.finalizer) <= 0 {
		return
	}
	for _, f := range c.finalizer {
		f(ctx, msg)
	}
}

func (c *consumerImpl[T]) makeConsumer(ctx context.Context, conn sp.Connection[*stream.Environment], parameters *Parameter) (err error) {
	if parameters.ConsumerOptions.ConsumerName == "" {
		parameters.ConsumerOptions.ConsumerName = parameters.StreamName
	}
	if c.consumer, err = ha.NewReliableConsumer(conn.GetConnection(), parameters.StreamName, parameters.ConsumerOptions, stream.MessagesHandler(c.Consume(ctx))); err != nil {
		return err
	}
	return nil
}

func NewConsumer(ctx context.Context, e endpoint.Endpoint, d consumer.DecodeRequestFunc[*amqp.Message], en consumer.EncodeResponseFunc[*amqp.Message], conn sp.Connection[*stream.Environment], parameter *Parameter) sp.Consumer[Handler] {
	a := new(consumerImpl[Handler])
	a.e = e
	a.d = d
	a.encode = en
	a.errorHandler = transport.NewLogErrorHandler(log.NewNopLogger())
	if err := a.makeConsumer(ctx, conn, parameter); err != nil {
		panic(errors.New("consumer initialization failed: " + err.Error()))
	}
	return a
}
