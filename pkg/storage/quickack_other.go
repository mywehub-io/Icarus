//go:build !linux

package storage

import (
	"context"
	"net"
)

type dialFunc = func(ctx context.Context, network, address string) (net.Conn, error)

// acknowledgeAtOnce matters only to how Linux delays acknowledgements.
func acknowledgeAtOnce(dial dialFunc) dialFunc { return dial }
