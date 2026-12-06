BIN     := sparkrelay
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
IMAGE   ?= sparkrelay:$(VERSION)

.PHONY: build test vet fmt image clean

build:
	CGO_ENABLED=0 go build -trimpath \
	  -ldflags="-s -w -X main.Version=$(VERSION)" -o $(BIN) .

test:
	go test ./...

vet:
	go vet ./...

fmt:
	gofmt -l -w .

image:
	docker build --build-arg VERSION=$(VERSION) -t $(IMAGE) .

clean:
	rm -f $(BIN)
