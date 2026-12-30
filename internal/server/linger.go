package server

import (
	"net"
	"sync/atomic"
	"time"

	"github.com/valyala/fasthttp"
)

// How long and how much a refused request may still send once it is answered.
const (
	lingerIdle  = time.Second // without receiving anything
	lingerTotal = 10 * time.Second
	lingerBytes = 32 << 20
)

// lingerListener gives the server connections that can linger.
type lingerListener struct{ net.Listener }

func (l lingerListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &lingerConn{Conn: c}, nil
}

// lingerConn can be closed without losing the last answer. A request is often
// refused before its body has been read: closing the connection then makes the
// kernel reset it, and the reset overtakes the answer. A sender that writes its
// whole request before it reads, as most do, would never see the 413, only a
// broken connection that looks worth retrying.
type lingerConn struct {
	net.Conn
	linger atomic.Bool
}

// Close ends our side first if the connection has to linger, and throws away
// what the sender still sends until it closes too or runs out of time.
func (c *lingerConn) Close() error {
	if w, ok := c.Conn.(interface{ CloseWrite() error }); c.linger.Swap(false) && ok && w.CloseWrite() == nil {
		c.discard()
	}
	return c.Conn.Close()
}

func (c *lingerConn) discard() {
	buf := make([]byte, 4<<10)
	end := time.Now().Add(lingerTotal)
	for left := lingerBytes; left > 0; {
		idle := time.Now().Add(lingerIdle)
		if idle.After(end) {
			idle = end
		}
		if c.SetReadDeadline(idle) != nil {
			return
		}
		n, err := c.Read(buf)
		if err != nil {
			return
		}
		left -= n
	}
}

// closeAfterAnswer makes this answer the last one of its connection, whatever
// is left of the request.
func closeAfterAnswer(ctx *fasthttp.RequestCtx) {
	ctx.Response.SetConnectionClose()
	if c, ok := ctx.Conn().(*lingerConn); ok {
		c.linger.Store(true)
	}
}
