package consumer

import (
	"gokit-ext/consumer"

	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

type Parameter struct {
	StreamName      string
	ConsumerOptions *stream.ConsumerOptions
	Encode          consumer.EncodeResponseFunc[*amqp.Message]
}
