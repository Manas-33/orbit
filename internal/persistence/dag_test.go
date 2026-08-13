package persistence

import "testing"

func TestDetectCycle(t *testing.T) {
	tests := []struct {
		name    string
		nodes   []string
		deps    map[string][]string
		wantErr bool
	}{
		{"linear chain", []string{"a", "b", "c"}, map[string][]string{"b": {"a"}, "c": {"b"}}, false},
		{"diamond", []string{"a", "b", "c", "d"}, map[string][]string{"c": {"a", "b"}, "d": {"c"}}, false},
		{"no edges", []string{"a", "b"}, nil, false},
		{"direct cycle", []string{"a", "b"}, map[string][]string{"a": {"b"}, "b": {"a"}}, true},
		{"self loop", []string{"a"}, map[string][]string{"a": {"a"}}, true},
		{"three-node cycle", []string{"a", "b", "c"}, map[string][]string{"a": {"b"}, "b": {"c"}, "c": {"a"}}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := detectCycle(tt.nodes, tt.deps)
			if tt.wantErr && err == nil {
				t.Fatal("expected a cycle error, got nil")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
