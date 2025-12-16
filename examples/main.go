package main

import (
	"context"
	"fmt"
	"gokit-ext/stream-providers/rabbitmq"
	"gokit-ext/stream-providers/rabbitmq/consumer"
	"gokit-ext/stream-providers/rabbitmq/stream"
	"time"

	"github.com/go-kit/kit/endpoint"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	st "github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

func main() {
	ctx := context.Background()
	options := st.NewEnvironmentOptions().SetHost("10.0.0.163").
		SetVHost("stream").SetPort(5552).SetUser("stream").
		SetPassword("stream")
	con := rabbitmq.NewConnection(options)
	s := stream.NewStream(con)
	err := s.Create(ctx, "test")
	if err != nil {
		return
	}
	/*p := producer.NewRabbitMQ(con, "test", nil)
	err = p.Send(amqp.NewMessage([]byte("hi3")))
	if err != nil {
		return
	}*/

	param := new(consumer.Parameter)
	param.ConsumerOptions = new(st.ConsumerOptions)
	param.ConsumerOptions.SetConsumerName("stream")
	param.ConsumerOptions.SetCRCCheck(false)
	param.ConsumerOptions.SetOffset(st.OffsetSpecification{}.Next())
	param.ConsumerOptions.SetAutoCommit(st.NewAutoCommitStrategy().
		SetFlushInterval(1 * time.Second))
	param.StreamName = "test"
	consumer.NewConsumer(ctx, MakeTestEndpoint(), DecodeTest, EncodeTest, con, param)

}

func DecodeTest(ctx context.Context, message *amqp.Message) (request any, err error) {
	return string(message.GetData()), nil
}

func EncodeTest(ctx context.Context, msg *amqp.Message, i any) (response any, err error) {
	return i, nil
}

func MakeTestEndpoint() endpoint.Endpoint {
	return func(ctx context.Context, request interface{}) (response interface{}, err error) {
		fmt.Println(request)
		return
	}
}
