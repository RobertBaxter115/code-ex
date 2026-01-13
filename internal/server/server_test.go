package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"pubsub/internal/hub"

	"github.com/gorilla/websocket"
)

func TestServerWebSocketUpgrade(t *testing.T) {
	h := hub.New()
	srv := New(h)

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Errorf("expected status 101, got %d", resp.StatusCode)
	}
}

func TestServerMultipleClients(t *testing.T) {
	h := hub.New()
	srv := New(h)

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"

	clients := make([]*websocket.Conn, 5)
	for i := 0; i < 5; i++ {
		conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		clients[i] = conn
	}
	defer func() {
		for _, c := range clients {
			c.Close()
		}
	}()

	time.Sleep(50 * time.Millisecond)

	if h.Count() != 5 {
		t.Errorf("expected 5 clients, got %d", h.Count())
	}
}

func TestServerBroadcastToMultiple(t *testing.T) {
	h := hub.New()
	srv := New(h)

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"

	sender, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()

	receivers := make([]*websocket.Conn, 3)
	for i := 0; i < 3; i++ {
		conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		receivers[i] = conn
	}
	defer func() {
		for _, c := range receivers {
			c.Close()
		}
	}()

	time.Sleep(50 * time.Millisecond)

	msg := []byte("broadcast test")
	if err := sender.WriteMessage(websocket.TextMessage, msg); err != nil {
		t.Fatal(err)
	}

	for i, receiver := range receivers {
		receiver.SetReadDeadline(time.Now().Add(time.Second))
		_, received, err := receiver.ReadMessage()
		if err != nil {
			t.Fatalf("receiver %d: %v", i, err)
		}
		if string(received) != string(msg) {
			t.Errorf("receiver %d: expected %q, got %q", i, msg, received)
		}
	}
}

func TestServerClientDisconnect(t *testing.T) {
	h := hub.New()
	srv := New(h)

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"

	conn1, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}

	conn2, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn2.Close()

	time.Sleep(50 * time.Millisecond)

	if h.Count() != 2 {
		t.Errorf("expected 2 clients, got %d", h.Count())
	}

	conn1.Close()
	time.Sleep(100 * time.Millisecond)

	if h.Count() != 1 {
		t.Errorf("expected 1 client after disconnect, got %d", h.Count())
	}
}
