.PHONY: build clean oci

BINARY := dist/objstore

build:
	@mkdir -p dist
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go -C src/objstore build \
		-trimpath -ldflags="-s -w" -o ../../$(BINARY) .

oci: build
	podman build -t localhost/objstore:dev -f Containerfile .

clean:
	rm -rf dist/