package roomstripe

import (
	"fmt"
	"hash/crc32"
)

const (
	// MinStripes keeps behavior backward compatible when striping is disabled.
	MinStripes = 1
	// MaxStripes prevents unbounded cardinality in ownership keys.
	MaxStripes = 1024
)

func Normalize(stripes int) int {
	if stripes < MinStripes {
		return MinStripes
	}
	if stripes > MaxStripes {
		return MaxStripes
	}
	return stripes
}

func StripeIndex(userID string, stripes int) int {
	stripes = Normalize(stripes)
	if stripes <= 1 || userID == "" {
		return 0
	}
	return int(crc32.ChecksumIEEE([]byte(userID)) % uint32(stripes))
}

func OwnerKey(roomID, userID string, stripes int) string {
	stripe := StripeIndex(userID, stripes)
	if stripe == 0 {
		return roomID
	}
	return fmt.Sprintf("%s#s%03d", roomID, stripe)
}
