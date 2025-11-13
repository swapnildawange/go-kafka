# Makefile for go-kafka-server

.PHONY: build run test clean

build:
	go build -o bin/server ./cmd/server

run: build
	./bin/server

test:
	go test ./...

clean:
	go clean
	rm -rf bin/server