package consumer

import (
	"context"
)

type ConsumerResponseFunc[message any] func(ctx context.Context, msg message) context.Context

// ConsumerFinalizerFunc can be used to perform work at the end of an stream
// request, after the response has been written to the client.
type ConsumerFinalizerFunc[message any] func(ctx context.Context, msg message)

// ConsumerOption sets an optional parameter for clients.
type ConsumerOption[T any] func(consumer T)
