package stream_providers

type Consumer[Handler any] interface {
	GetHandler() Handler
}
