package consumer

import (
	"context"

	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

type Handler interface {
	Consume(ctx context.Context) func(customerContext stream.ConsumerContext, msg *amqp.Message)
}
