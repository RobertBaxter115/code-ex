package main

import (
	"log"
	"net/http"
	"os"

	"pubsub/internal/hub"
	"pubsub/internal/server"
)

func main() {
	addr := ":8080"
	if port := os.Getenv("PORT"); port != "" {
		addr = ":" + port
	}

	h := hub.New()
	srv := server.New(h)

	log.Printf("starting server on %s", addr)
	if err := http.ListenAndServe(addr, srv.Handler()); err != nil {
		log.Fatal(err)
	}
}
