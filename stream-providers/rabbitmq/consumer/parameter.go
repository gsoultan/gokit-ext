package consumer

import "github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"

type Parameter struct {
	StreamName      string
	MessageHandler  stream.MessagesHandler
	ConsumerOptions *stream.ConsumerOptions
}
