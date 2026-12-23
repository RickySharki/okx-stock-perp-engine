package live

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"syscall"
	"testing"

	"github.com/gorilla/websocket"
)

func TestNetworkFailureRedactsPeerDetails(test *testing.T) {
	for _, example := range []struct {
		err  error
		want string
	}{
		{&websocket.CloseError{Code: 1001, Text: "private detail"}, "ws_close_1001"},
		{&websocket.CloseError{Code: 1006}, "ws_abnormal_1006"},
		{&net.DNSError{Name: "private host"}, "dns_failure"},
		{&net.OpError{Op: "read", Err: syscall.ECONNRESET}, "tcp_reset"},
		{syscall.ENETUNREACH, "no_route"},
		{context.DeadlineExceeded, "timeout"},
		{io.ErrUnexpectedEOF, "eof"},
		{errors.New("private detail"), "transport_error"},
	} {
		wrapped := &url.Error{Op: "GET", URL: "https://example.invalid/?private", Err: example.err}
		if got := networkFailure("WS read", wrapped).Error(); got != "WS read network error: "+example.want {
			test.Errorf("unexpected classification for %T", example.err)
		}
	}
}
