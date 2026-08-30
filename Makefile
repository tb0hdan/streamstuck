BINARY := streamstuck

.PHONY: build test race vet lint clean run

build:
	go build -o bin/$(BINARY) ./cmd/streamstuck

test:
	go test ./...

race:
	go test -race -count=1 ./...

vet:
	go vet ./...

lint: vet
	gofmt -l . | tee /dev/stderr | (! read)

clean:
	rm -rf bin

run: build
	./bin/$(BINARY) -config config.json
