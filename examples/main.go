package main

import (
	"context"
	"gokit-ext/stream-providers/rabbitmq"
	"gokit-ext/stream-providers/rabbitmq/consumer"
	"gokit-ext/stream-providers/rabbitmq/producer"
	"gokit-ext/stream-providers/rabbitmq/stream"

	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	st "github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

func main() {
	ctx := context.Background()
	options := st.NewEnvironmentOptions().SetHost("localhost").
		SetVHost("/").SetPort(5552).SetUser("admin").SetPassword("admin")
	con := rabbitmq.NewConnection(options)
	s := stream.NewStream(con)
	err := s.Create(ctx, "test")
	if err != nil {
		return
	}
	p := producer.NewRabbitMQ(con, "test", nil)
	err = p.Send(amqp.NewMessage([]byte("test")))
	if err != nil {
		return
	}

	c := consumer.NewConsumer(con)
	c.AddConsumer(ctx, con)
}
