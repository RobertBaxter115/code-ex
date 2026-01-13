package client

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

var testUpgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

// mockHub implements Broadcaster for testing
type mockHub struct {
	mu           sync.Mutex
	clients      map[*Client]struct{}
	broadcasts   [][]byte
	unregistered []*Client
}

func newMockHub() *mockHub {
	return &mockHub{
		clients:    make(map[*Client]struct{}),
		broadcasts: make([][]byte, 0),
	}
}

func (h *mockHub) Register(c *Client) {
	h.mu.Lock()
	h.clients[c] = struct{}{}
	h.mu.Unlock()
}

func (h *mockHub) Unregister(c *Client) {
	h.mu.Lock()
	delete(h.clients, c)
	h.unregistered = append(h.unregistered, c)
	h.mu.Unlock()
}

func (h *mockHub) Broadcast(sender *Client, msg []byte) {
	h.mu.Lock()
	h.broadcasts = append(h.broadcasts, msg)
	for c := range h.clients {
		if c == sender {
			continue
		}
		select {
		case c.Send <- msg:
		default:
		}
	}
	h.mu.Unlock()
}

func (h *mockHub) Count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

func TestClientNew(t *testing.T) {
	hub := newMockHub()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatal(err)
		}
		client := New(hub, conn)
		hub.Register(client)
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	time.Sleep(50 * time.Millisecond)

	if hub.Count() != 1 {
		t.Errorf("expected 1 client, got %d", hub.Count())
	}
}

func TestClientReadPumpBroadcasts(t *testing.T) {
	hub := newMockHub()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatal(err)
		}
		client := New(hub, conn)
		hub.Register(client)
		go client.WritePump()
		go client.ReadPump()
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	time.Sleep(50 * time.Millisecond)

	msg := []byte("test message")
	if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
		t.Fatal(err)
	}

	time.Sleep(50 * time.Millisecond)

	hub.mu.Lock()
	if len(hub.broadcasts) != 1 {
		t.Errorf("expected 1 broadcast, got %d", len(hub.broadcasts))
	}
	if len(hub.broadcasts) > 0 && string(hub.broadcasts[0]) != string(msg) {
		t.Errorf("expected broadcast %q, got %q", msg, hub.broadcasts[0])
	}
	hub.mu.Unlock()
}

func TestClientWritePump(t *testing.T) {
	hub := newMockHub()
	clientCh := make(chan *Client, 1)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatal(err)
		}
		c := New(hub, conn)
		hub.Register(c)
		go c.WritePump()
		go c.ReadPump()
		clientCh <- c
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// Wait for client to be created
	serverClient := <-clientCh

	// Send message to client's Send channel
	msg := []byte("hello from server")
	serverClient.Send <- msg

	conn.SetReadDeadline(time.Now().Add(time.Second))
	_, received, err := conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}

	if string(received) != string(msg) {
		t.Errorf("expected %q, got %q", msg, received)
	}
}

func TestClientClose(t *testing.T) {
	hub := newMockHub()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatal(err)
		}
		client := New(hub, conn)
		hub.Register(client)
		go client.WritePump()
		go client.ReadPump()
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(50 * time.Millisecond)

	conn.Close()
	time.Sleep(100 * time.Millisecond)

	hub.mu.Lock()
	if len(hub.unregistered) != 1 {
		t.Errorf("expected 1 unregistered client, got %d", len(hub.unregistered))
	}
	hub.mu.Unlock()
}

func TestClientCloseIdempotent(t *testing.T) {
	hub := newMockHub()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatal(err)
		}
		client := New(hub, conn)

		// Close multiple times should not panic
		client.Close()
		client.Close()
		client.Close()
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	time.Sleep(50 * time.Millisecond)
}
