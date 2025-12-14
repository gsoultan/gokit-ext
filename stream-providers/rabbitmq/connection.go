package rabbitmq

import (
	stream_providers "gokit-ext/stream-providers"

	str "github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

type connection[T any] struct {
	env *str.Environment
}

func (c *connection[T]) GetConnection() *str.Environment {
	return c.env
}

func (c *connection[T]) makeConnection(options *str.EnvironmentOptions) (err error) {
	c.env, err = str.NewEnvironment(options)
	if err != nil {
		return err
	}
	return nil
}

func NewConnection(options *str.EnvironmentOptions) stream_providers.Connection[*str.Environment] {
	a := new(connection[*str.Environment])
	if err := a.makeConnection(options); err != nil {
		panic(err)
	}
	return a
}
