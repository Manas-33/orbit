package api_test

import (
	"testing"

	orbitv1 "github.com/manas-33/orbit/gen/orbit/v1"
)

// TestProtoDescriptorLoads guards against a corrupted generated protobuf
// descriptor. The embedded FileDescriptor is parsed in the package's init(), so a
// malformed rawDesc panics the moment this package is linked into a test binary —
// which is exactly the failure that slipped past build/vet/test once before (a
// hand-edited descriptor with mismatched length prefixes). Running under the plain
// `go test ./...` tier means CI catches it without needing protoc.
func TestProtoDescriptorLoads(t *testing.T) {
	if orbitv1.File_orbit_proto == nil {
		t.Fatal("orbit proto FileDescriptor is nil")
	}
	if got := orbitv1.File_orbit_proto.Services().Len(); got != 1 {
		t.Fatalf("expected 1 service in descriptor, got %d", got)
	}
}
