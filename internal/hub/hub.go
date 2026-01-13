package hub

import (
	"sync"

	"pubsub/internal/client"
)

type Hub struct {
	mu      sync.RWMutex
	clients map[*client.Client]struct{}
}

func New() *Hub {
	return &Hub{
		clients: make(map[*client.Client]struct{}),
	}
}

func (h *Hub) Register(c *client.Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.clients[c] = struct{}{}
}

func (h *Hub) Unregister(c *client.Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.clients, c)
}

func (h *Hub) Broadcast(sender *client.Client, msg []byte) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	for c := range h.clients {
		if c == sender {
			continue
		}
		select {
		case c.Send <- msg:
		default:
			go h.removeClient(c)
		}
	}
}

func (h *Hub) removeClient(c *client.Client) {
	h.Unregister(c)
	c.Close()
}

func (h *Hub) Count() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}
