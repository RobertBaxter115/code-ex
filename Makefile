.PHONY: build run test clean

build:
	go build -o pubsub ./cmd/pubsub

run: build
	./pubsub

test:
	go test -v -race ./...

clean:
	rm -f pubsub
