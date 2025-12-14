package consumer

import (
	"context"
)

type DecodeRequestFunc[message any] func(context.Context, message) (request any, err error)
