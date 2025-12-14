package nats

import (
	stream_providers "gokit-ext/stream-providers"
	"strings"

	"github.com/nats-io/nats.go"
)

type connection struct {
	conn *nats.Conn
}

func (c *connection) GetConnection() *nats.Conn {
	return c.conn
}

func (c *connection) makeConnection(urls []string, options nats.Option) (err error) {
	url := strings.Join(urls, ",")
	c.conn, err = nats.Connect(url, options)
	return err
}

func NewConnection(urls []string, options nats.Option) stream_providers.Connection[*nats.Conn] {
	a := new(connection)
	if err := a.makeConnection(urls, options); err != nil {
		panic(err)
	}
	return a
}
