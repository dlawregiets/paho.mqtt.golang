/*
 * This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v2.0
 * and Eclipse Distribution License v1.0 which accompany this distribution.
 *
 * The Eclipse Public License is available at
 *    https://www.eclipse.org/legal/epl-2.0/
 * and the Eclipse Distribution License is available at
 *   http://www.eclipse.org/org/documents/edl-v10.php.
 *
 * Contributors:
 */

package mqtt

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/coder/websocket"
)

// WebsocketOptions are config options for a websocket dialer
type WebsocketOptions struct {
	// Deprecated: coder/websocket does not expose buffer sizing, so this is ignored.
	ReadBufferSize int
	// Deprecated: coder/websocket does not expose buffer sizing, so this is ignored.
	WriteBufferSize int
	Proxy           ProxyFunction
}

type ProxyFunction func(req *http.Request) (*url.URL, error)

// NewWebsocket returns a new websocket and returns a net.Conn compatible interface using the coder/websocket package
func NewWebsocket(host string, tlsc *tls.Config, timeout time.Duration, requestHeader http.Header, options *WebsocketOptions) (net.Conn, error) {
	if timeout == 0 { // should not happen as client.go now honours the docs "duration of 0 never times out" and sets timeout to max duration
		WARN.Println(CLI, "Websocket timeout was 0")
		timeout = 10 * time.Second
	}

	if options == nil {
		// Apply default options
		options = &WebsocketOptions{}
	}
	if options.Proxy == nil {
		options.Proxy = http.ProxyFromEnvironment
	}

	transport := &http.Transport{
		Proxy:           options.Proxy,
		TLSClientConfig: tlsc,
	}
	defer transport.CloseIdleConnections()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	ws, resp, err := websocket.Dial(ctx, host, &websocket.DialOptions{
		HTTPClient:   &http.Client{Transport: transport},
		HTTPHeader:   requestHeader,
		Subprotocols: []string{"mqtt"},
	})
	if err != nil {
		if resp != nil {
			WARN.Println(CLI, fmt.Sprintf("Websocket handshake failure. StatusCode: %d", resp.StatusCode))
		}
		return nil, err
	}

	// NetConn disables coder/websocket's default 32KiB read limit and adapts the
	// connection to net.Conn (including deadlines).
	return &wsConn{
		Conn: websocket.NetConn(context.Background(), ws, websocket.MessageBinary),
		ws:   ws,
	}, nil
}

// wsConn adapts the net.Conn from websocket.NetConn so that Close does not wait
// for the WebSocket close handshake. websocket.Conn.Close waits up to 5s for the
// peer to answer, which stalls disconnect when a read is in flight; gorilla did
// not wait, and MQTT has already signalled a graceful close with DISCONNECT.
type wsConn struct {
	net.Conn
	ws *websocket.Conn
}

func (c *wsConn) Close() error {
	// Abort first so the cleanup below cannot wait on the close handshake.
	_ = c.ws.CloseNow()
	return c.Conn.Close()
}
