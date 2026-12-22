.PHONY: build test test-race chaos fuzz bench chart demo cluster-start cluster-stop clean

build:
	go build -o bin/ ./cmd/...

test:
	go test -short ./...

test-race:
	go test -race ./...

chaos:
	go test -v -count=3 -run TestBankChaos ./internal/cluster/

fuzz:
	go test -run=^$$ -fuzz=FuzzParse -fuzztime=30s ./internal/sql/
	go test -run=^$$ -fuzz=FuzzBatchDecode -fuzztime=30s ./internal/storage/

bench:
	go test -run=^$$ -bench=. -benchtime=3s ./internal/storage/ ./internal/cluster/

# Read-your-write latency per consistency level (docs/read-latency.{json,svg}); takes ~12 minutes.
chart:
	go run ./scripts/readlatency

demo: build
	./bin/chakredb demo --nodes 5 --shards 8

cluster-start: build
	scripts/cluster.sh start

cluster-stop:
	scripts/cluster.sh stop

clean:
	rm -rf bin data logs
