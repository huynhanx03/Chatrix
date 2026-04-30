package roomstripe

import "testing"

func TestOwnerKeyDeterministic(t *testing.T) {
	k1 := OwnerKey("room-1", "user-7", 16)
	k2 := OwnerKey("room-1", "user-7", 16)
	if k1 != k2 {
		t.Fatalf("owner key must be deterministic: %q != %q", k1, k2)
	}
}

func TestOwnerKeyDisabledWhenSingleStripe(t *testing.T) {
	if got := OwnerKey("room-1", "user-7", 1); got != "room-1" {
		t.Fatalf("expected room key without stripe, got %q", got)
	}
}
