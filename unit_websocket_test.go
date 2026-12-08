package mqtt

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/eclipse/paho.mqtt.golang/packets"
)

// bigPayload is larger than the 32KiB read limit coder/websocket applies by
// default, so it proves websocket.NetConn disables that limit.
const bigPayload = 200 * 1024

// newTestWsBroker returns a server that speaks MQTT over websocket, plus its
// "ws://" URL. It answers CONNECT with CONNACK, and SUBSCRIBE with SUBACK
// followed by one publish of publishSize bytes. Sizes of client PUBLISHes are
// sent to published (may be nil).
func newTestWsBroker(t *testing.T, publishSize int, published chan<- int) (srv *httptest.Server, host string) {
	t.Helper()
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"mqtt"}})
		if err != nil {
			return
		}
		conn := websocket.NetConn(context.Background(), c, websocket.MessageBinary)
		defer func() { _ = conn.Close() }()

		for {
			p, err := packets.ReadPacket(conn)
			if err != nil {
				return
			}
			switch pkt := p.(type) {
			case *packets.ConnectPacket:
				ack := packets.NewControlPacket(packets.Connack).(*packets.ConnackPacket)
				ack.ReturnCode = packets.Accepted
				if ack.Write(conn) != nil {
					return
				}
			case *packets.SubscribePacket:
				suback := packets.NewControlPacket(packets.Suback).(*packets.SubackPacket)
				suback.MessageID = pkt.MessageID
				suback.ReturnCodes = []byte{0}
				if suback.Write(conn) != nil {
					return
				}
				if publishSize > 0 {
					pub := packets.NewControlPacket(packets.Publish).(*packets.PublishPacket)
					pub.TopicName = pkt.Topics[0]
					pub.Payload = []byte(strings.Repeat("x", publishSize))
					if pub.Write(conn) != nil {
						return
					}
				}
			case *packets.PublishPacket:
				if published != nil {
					published <- len(pkt.Payload)
				}
			}
		}
	}))
	t.Cleanup(srv.Close)
	host = "ws://" + strings.TrimPrefix(srv.URL, "http://")
	return srv, host
}

func waitToken(t *testing.T, tok Token, what string) {
	t.Helper()
	if !tok.WaitTimeout(10 * time.Second) {
		t.Fatalf("%s timed out", what)
	}
	if err := tok.Error(); err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

// Test_WebsocketSession runs a client session over ws://, including payloads in
// both directions that exceed the websocket library's default read limit.
func Test_WebsocketSession(t *testing.T) {
	published := make(chan int, 1)
	_, host := newTestWsBroker(t, bigPayload, published)

	received := make(chan int, 1)
	opts := NewClientOptions().AddBroker(host).SetClientID("ws-session").SetKeepAlive(30).SetConnectTimeout(5 * time.Second)
	c := NewClient(opts)
	defer c.Disconnect(250)

	handler := func(_ Client, m Message) { received <- len(m.Payload()) }

	waitToken(t, c.Connect(), "connect")
	if !c.IsConnectionOpen() {
		t.Fatal("connection not open after connect")
	}
	waitToken(t, c.Subscribe("ws/1", 0, handler), "subscribe")

	select {
	case n := <-received:
		if n != bigPayload {
			t.Fatalf("client received %d bytes, want %d", n, bigPayload)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("client did not receive the publish sent by the broker")
	}

	waitToken(t, c.Publish("ws/2", 0, false, strings.Repeat("y", bigPayload)), "publish")
	select {
	case n := <-published:
		if n != bigPayload {
			t.Fatalf("broker received %d bytes, want %d", n, bigPayload)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("broker did not receive the publish sent by the client")
	}
}

// Test_WebsocketTLS checks that the tls.Config passed to NewWebsocket is used
// for wss:// connections.
func Test_WebsocketTLS(t *testing.T) {
	read := make(chan int, 1)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		_, msg, err := c.Read(context.Background())
		if err != nil {
			return
		}
		read <- len(msg)
	}))
	t.Cleanup(srv.Close)

	conn, err := NewWebsocket("wss://"+strings.TrimPrefix(srv.URL, "https://"),
		&tls.Config{InsecureSkipVerify: true}, 5*time.Second, nil, nil)
	if err != nil {
		t.Fatalf("wss dial: %v", err)
	}
	defer func() { _ = conn.Close() }()

	if _, err := conn.Write([]byte("hello")); err != nil {
		t.Fatalf("wss write: %v", err)
	}
	select {
	case n := <-read:
		if n != 5 {
			t.Fatalf("server read %d bytes, want 5", n)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("server did not receive data over wss")
	}
}

// Test_WebsocketReadDeadline checks that a read deadline set on the net.Conn
// returned by NewWebsocket unblocks a pending Read.
func Test_WebsocketReadDeadline(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		_, _, _ = c.Read(context.Background()) // hold the connection open without sending data
	}))
	t.Cleanup(srv.Close)

	conn, err := NewWebsocket("ws://"+strings.TrimPrefix(srv.URL, "http://"), nil, 5*time.Second, nil, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()

	if err := conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	start := time.Now()
	if _, err := conn.Read(make([]byte, 8)); err == nil {
		t.Fatal("read did not fail after the deadline")
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("read deadline took %v to unblock Read", took)
	}
}

// Test_WebsocketCloseUnblocks checks that Close returns promptly while a Read is
// in flight: websocket.Conn.Close waits up to 5s for the close handshake, which
// would stall disconnect.
func Test_WebsocketCloseUnblocks(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		// Block until the client closes; returning on error is the point of this server.
		_, _, err = c.Read(context.Background())
		if err != nil {
			return
		}
	}))
	t.Cleanup(srv.Close)

	conn, err := NewWebsocket("ws://"+strings.TrimPrefix(srv.URL, "http://"), nil, 5*time.Second, nil, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		_, err := conn.Read(make([]byte, 8))
		if err == nil {
			t.Error("Read returned no error after Close")
		}
	}()

	closed := make(chan struct{}, 1)
	start := time.Now()
	go func() {
		// The test asserts on blocking, not on Close's result, so the error is ignored.
		_ = conn.Close()
		closed <- struct{}{}
	}()
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("Close blocked while a Read was in flight")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("Close took %v, want under 2s", took)
	}
	select {
	case <-readDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not unblock the pending Read")
	}
}
