package stream_providers

type Producer interface {
	Send(message any) (err error)
	Close() (err error)
}
