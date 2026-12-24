package inboxsession

import "testing"

func TestBindingIDFromOwner(t *testing.T) {
	tests := []struct {
		owner string
		want  string
		ok    bool
	}{
		{owner: "wa-bind:52c998eb-9f86-4b88-aceb-0163f9c3c6fa", want: "52c998eb-9f86-4b88-aceb-0163f9c3c6fa", ok: true},
		{owner: "wa-bind:not-a-uuid", ok: false},
		{owner: "@binding_legacy:localhost", ok: false},
	}
	for _, tt := range tests {
		got, ok := BindingIDFromOwner(tt.owner)
		if got != tt.want || ok != tt.ok {
			t.Fatalf("BindingIDFromOwner(%q) = %q, %v, want %q, %v", tt.owner, got, ok, tt.want, tt.ok)
		}
	}
}
