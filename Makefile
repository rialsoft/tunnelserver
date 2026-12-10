BINARY := tunnelserver
PKGS := ./...

.PHONY: build test vet fmt clean

build:
	go build -o $(BINARY) ./cmd/tunnelserver

test:
	go test $(PKGS) -race

vet:
	go vet $(PKGS)

fmt:
	gofmt -w .

clean:
	rm -f $(BINARY)
