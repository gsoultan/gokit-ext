package consumer

import (
	"context"
)

type EncodeResponseFunc[message any] func(ctx context.Context, msg message, i any) (response any, err error)
