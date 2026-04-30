package cluster

import drivenports "github.com/huynhanx03/chatrix/internal/ports/driven"

// OwnershipResolver knows which node owns a room.
type StaticOwnership struct {
	current Node
	ring    *Ring
}

var _ drivenports.RoomOwnerResolver = (*StaticOwnership)(nil)

func NewStaticOwnership(current Node, nodes []Node, virtualNodes int) *StaticOwnership {
	return &StaticOwnership{current: current, ring: NewRing(nodes, virtualNodes)}
}

func (o *StaticOwnership) OwnerForRoom(roomID string) (Node, bool) {
	if o.ring == nil {
		return Node{}, false
	}
	return o.ring.Lookup(roomID)
}

func (o *StaticOwnership) IsOwner(roomID string) bool {
	n, ok := o.OwnerForRoom(roomID)
	if !ok {
		return false
	}
	return n.ID == o.current.ID
}

func (o *StaticOwnership) CurrentNode() Node { return o.current }

func (o *StaticOwnership) Distribution() map[string]int64 {
	if o.ring == nil {
		return map[string]int64{}
	}
	return o.ring.Distribution()
}

func (o *StaticOwnership) RingVersion() uint64 {
	if o.ring == nil {
		return 0
	}
	return o.ring.Version()
}
