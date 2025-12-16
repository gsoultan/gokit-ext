package consumer

import (
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

type Handler func(customerContext stream.ConsumerContext, msg *amqp.Message)
