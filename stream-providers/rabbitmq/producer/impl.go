package producer

import (
	"errors"
	stream_providers "gokit-ext/stream-providers"

	msg "github.com/rabbitmq/rabbitmq-stream-go-client/pkg/message"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

type rabbitMQ struct {
	prod *stream.Producer
}

func (r *rabbitMQ) Close() (err error) {
	return r.prod.Close()
}

func (r *rabbitMQ) Send(message any) (err error) {
	if _, ok := message.(msg.StreamMessage); !ok {
		return errors.New("invalid message type, must be amqp.Message")
	}
	return r.prod.Send(message.(msg.StreamMessage))
}

func (r *rabbitMQ) makeProducer(conn stream_providers.Connection[*stream.Environment], streamName string, options *stream.ProducerOptions) *stream.Producer {
	var err error
	var p *stream.Producer

	if p, err = conn.GetConnection().NewProducer(streamName, options); err != nil {
		panic(errors.New("producer creation failed, err: " + err.Error()))
	}
	return p
}

func NewRabbitMQ(c stream_providers.Connection[*stream.Environment], streamName string, options *stream.ProducerOptions) stream_providers.Producer {
	a := new(rabbitMQ)
	a.prod = a.makeProducer(c, streamName, options)
	return a
}
