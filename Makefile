export CGO_ENABLED := 0
.PHONY: test linux windows
test:
	go vet ./...
	go test -count=1 -timeout=60s ./...
linux:
	GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o dist/raccoon2api-go-linux-amd64 .
	GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="-s -w" -o dist/raccoon2api-go-linux-arm64 .
windows:
	GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o dist/raccoon2api-go-windows-amd64.exe .
