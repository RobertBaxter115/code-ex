package hub

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"pubsub/internal/client"

	"github.com/gorilla/websocket"
)

var testUpgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

func TestHubRegisterUnregister(t *testing.T) {
	h := New()

	if h.Count() != 0 {
		t.Errorf("expected 0 clients, got %d", h.Count())
	}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatal(err)
		}
		c := client.New(h, conn)
		h.Register(c)
	}))
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	time.Sleep(50 * time.Millisecond)

	if h.Count() != 1 {
		t.Errorf("expected 1 client, got %d", h.Count())
	}
}

func TestHubBroadcast(t *testing.T) {
	h := New()

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatal(err)
		}
		c := client.New(h, conn)
		h.Register(c)
		go c.WritePump()
		go c.ReadPump()
	}))
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")

	conn1, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn1.Close()

	conn2, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn2.Close()

	time.Sleep(50 * time.Millisecond)

	if h.Count() != 2 {
		t.Errorf("expected 2 clients, got %d", h.Count())
	}

	msg := []byte("hello world")
	if err := conn1.WriteMessage(websocket.TextMessage, msg); err != nil {
		t.Fatal(err)
	}

	conn2.SetReadDeadline(time.Now().Add(time.Second))
	_, received, err := conn2.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}

	if string(received) != string(msg) {
		t.Errorf("expected %q, got %q", msg, received)
	}
}

func TestHubConcurrentAccess(t *testing.T) {
	h := New()

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatal(err)
		}
		c := client.New(h, conn)
		h.Register(c)
		go c.WritePump()
		go c.ReadPump()
	}))
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")

	var wg sync.WaitGroup
	conns := make([]*websocket.Conn, 10)

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
			if err != nil {
				t.Error(err)
				return
			}
			conns[idx] = conn
		}(i)
	}
	wg.Wait()

	time.Sleep(100 * time.Millisecond)

	if h.Count() != 10 {
		t.Errorf("expected 10 clients, got %d", h.Count())
	}

	for _, conn := range conns {
		if conn != nil {
			conn.Close()
		}
	}
}

func TestSenderDoesNotReceiveOwnMessage(t *testing.T) {
	h := New()

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatal(err)
		}
		c := client.New(h, conn)
		h.Register(c)
		go c.WritePump()
		go c.ReadPump()
	}))
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")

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

	conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, _, err = conn.ReadMessage()
	if err == nil {
		t.Error("sender should not receive own message")
	}
}
