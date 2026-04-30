package cluster

import (
	"strconv"
	"testing"
)

func TestRingLookupStable(t *testing.T) {
	nodes := []Node{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	ring := NewRing(nodes, 128)

	room := "room-42"
	first, ok := ring.Lookup(room)
	if !ok {
		t.Fatalf("expected owner")
	}
	for i := 0; i < 10; i++ {
		n, ok := ring.Lookup(room)
		if !ok {
			t.Fatalf("expected owner")
		}
		if n.ID != first.ID {
			t.Fatalf("owner changed: %s -> %s", first.ID, n.ID)
		}
	}
}

func TestRingDistribution(t *testing.T) {
	nodes := []Node{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	ring := NewRing(nodes, 256)

	counts := map[string]int{"a": 0, "b": 0, "c": 0}
	for i := 0; i < 3000; i++ {
		n, ok := ring.Lookup("room-" + strconv.Itoa(i))
		if !ok {
			t.Fatalf("expected owner")
		}
		counts[n.ID]++
	}
	for id, c := range counts {
		if c < 500 {
			t.Fatalf("node %s distribution too low: %d", id, c)
		}
	}
}

func TestRingNodeChangeMovesFractionOfRooms(t *testing.T) {
	baseNodes := []Node{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	nextNodes := []Node{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "d"}}

	baseRing := NewRing(baseNodes, 256)
	nextRing := NewRing(nextNodes, 256)

	const totalRooms = 10000
	moved := 0
	for i := 0; i < totalRooms; i++ {
		roomID := "room-" + strconv.Itoa(i)
		prevOwner, ok := baseRing.Lookup(roomID)
		if !ok {
			t.Fatalf("expected base owner")
		}
		nextOwner, ok := nextRing.Lookup(roomID)
		if !ok {
			t.Fatalf("expected next owner")
		}
		if prevOwner.ID != nextOwner.ID {
			moved++
		}
	}

	movedRatio := float64(moved) / float64(totalRooms)
	if movedRatio > 0.45 {
		t.Fatalf("too many rooms moved after adding one node: moved=%d ratio=%.3f", moved, movedRatio)
	}
}
