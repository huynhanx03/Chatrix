package redis

import "fmt"

func ScoreKey(roomID string) string { return fmt.Sprintf("lb:{%s}:scores", roomID) }
func SeqKey(roomID string) string   { return fmt.Sprintf("lb:{%s}:seq", roomID) }
func EventChannel(roomID string) string {
	return fmt.Sprintf("lb:{%s}:events", roomID)
}
