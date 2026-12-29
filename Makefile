export CGO_ENABLED := 0
.PHONY: test build linux windows package clean

test:
	go vet ./...
	go test -count=1 -timeout=60s ./...

build: windows

linux:
	GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o dist/raccoon2api-go-linux-amd64 ./cmd/raccoon2api-go
	GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="-s -w" -o dist/raccoon2api-go-linux-arm64 ./cmd/raccoon2api-go

windows:
	GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o dist/raccoon2api-go-windows-amd64.exe ./cmd/raccoon2api-go

# Cross-compile all targets and produce archives + SHA256SUMS in dist/
package:
	go run ./scripts/pack

clean:
	rm -rf dist
