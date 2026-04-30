package cluster

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/cespare/xxhash/v2"
)

type hashPoint struct {
	hash uint64
	node Node
}

// Ring maps room ids to node owners using virtual nodes.
type Ring struct {
	points       []hashPoint
	virtualNodes int
	version      uint64
}

func NewRing(nodes []Node, virtualNodes int) *Ring {
	if virtualNodes <= 0 {
		virtualNodes = 128
	}
	points := make([]hashPoint, 0, len(nodes)*virtualNodes)
	for _, n := range nodes {
		for i := 0; i < virtualNodes; i++ {
			key := n.ID + ":" + strconv.Itoa(i)
			stableHash := xxhash.Sum64String(key)
			points = append(points, hashPoint{hash: stableHash, node: n})
		}
	}
	sort.Slice(points, func(i, j int) bool { return points[i].hash < points[j].hash })
	return &Ring{
		points:       points,
		virtualNodes: virtualNodes,
		version:      computeRingVersion(nodes, virtualNodes),
	}
}

func (r *Ring) Lookup(roomID string) (Node, bool) {
	if len(r.points) == 0 {
		return Node{}, false
	}
	h := xxhash.Sum64String(roomID)
	i := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= h })
	if i == len(r.points) {
		i = 0
	}
	return r.points[i].node, true
}

func (r *Ring) Distribution() map[string]int64 {
	res := make(map[string]int64)
	for _, p := range r.points {
		res[p.node.ID]++
	}
	return res
}

func (r *Ring) Version() uint64 {
	return r.version
}

func computeRingVersion(nodes []Node, virtualNodes int) uint64 {
	if len(nodes) == 0 {
		return 0
	}
	keys := make([]string, 0, len(nodes))
	for _, n := range nodes {
		keys = append(keys, fmt.Sprintf("%s@%s", n.ID, n.Addr))
	}
	sort.Strings(keys)
	joined := strings.Join(keys, "|") + "|" + strconv.Itoa(virtualNodes)
	return xxhash.Sum64String(joined)
}
