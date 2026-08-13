PROTO_FILE=api/proto/orbit.proto

.PHONY: proto test-go test-py

proto:
	./scripts/generate_proto.sh

test-go:
	go test ./...

test-py:
	PYTHONPATH=worker python3 -m pytest worker/tests
