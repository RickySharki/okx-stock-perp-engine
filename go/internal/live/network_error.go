package live

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"

	"github.com/gorilla/websocket"
)

func networkFailure(stage string, err error) error {
	var closeErr *websocket.CloseError
	var dnsErr *net.DNSError
	var certErr *tls.CertificateVerificationError
	var netErr net.Error
	reason := "transport_error"
	switch {
	case errors.As(err, &closeErr):
		reason = fmt.Sprintf("ws_close_%d", closeErr.Code)
		if closeErr.Code == websocket.CloseAbnormalClosure {
			reason = "ws_abnormal_1006"
		}
	case errors.As(err, &dnsErr):
		reason = "dns_failure"
	case errors.As(err, &certErr):
		reason = "tls_certificate"
	case errors.Is(err, syscall.ECONNRESET):
		reason = "tcp_reset"
	case errors.Is(err, syscall.ECONNREFUSED):
		reason = "tcp_refused"
	case errors.Is(err, syscall.EPIPE):
		reason = "broken_pipe"
	case errors.Is(err, syscall.EHOSTUNREACH), errors.Is(err, syscall.ENETUNREACH):
		reason = "no_route"
	case errors.Is(err, context.Canceled):
		reason = "cancelled"
	case errors.As(err, &netErr) && netErr.Timeout():
		reason = "timeout"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		reason = "eof"
	case errors.Is(err, websocket.ErrBadHandshake):
		reason = "ws_handshake"
	case errors.Is(err, net.ErrClosed):
		reason = "socket_closed"
	}
	return fmt.Errorf("%s network error: %s", stage, reason)
}
