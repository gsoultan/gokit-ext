package stream_providers

type Connection[T any] interface {
	GetConnection() T
}
