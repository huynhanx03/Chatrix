package driven

type Node struct {
	ID   string
	Addr string
}

type RoomOwnerResolver interface {
	OwnerForRoom(roomID string) (Node, bool)
	IsOwner(roomID string) bool
	CurrentNode() Node
}
