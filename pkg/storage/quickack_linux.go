//go:build linux

package storage

import (
	"context"
	"net"
	"syscall"
)

type dialFunc = func(ctx context.Context, network, address string) (net.Conn, error)

// acknowledgeAtOnce makes connections that acknowledge data as it arrives.
//
// The table service sends an answer of more than a few KB in two parts and holds the second until
// the first is acknowledged. Linux waits up to 40 ms before it acknowledges, to send that along with
// data, so about one read in a hundred took 40 ms longer. The kernel goes back to waiting by itself,
// so the option is set again before every read.
func acknowledgeAtOnce(dial dialFunc) dialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		tcp, ok := conn.(*net.TCPConn)
		if !ok {
			return conn, nil
		}
		raw, err := tcp.SyscallConn()
		if err != nil {
			return conn, nil
		}
		return &quickAckConn{TCPConn: tcp, raw: raw}, nil
	}
}

type quickAckConn struct {
	*net.TCPConn
	raw syscall.RawConn
}

func (c *quickAckConn) Read(p []byte) (int, error) {
	// A failure only costs the speed-up.
	_ = c.raw.Control(func(fd uintptr) {
		_ = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_QUICKACK, 1)
	})
	return c.TCPConn.Read(p)
}
