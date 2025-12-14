package stream_providers

type Message[T any] interface {
	GetMessage() T
}
