package api

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strconv"
)

// OperationID derives a stable UUID from ordered components for retried work.
// Changing this encoding would break stored tool and canonical event receipts.
func OperationID(parts ...string) string {
	data, _ := json.Marshal(parts)
	digest := sha256.Sum256(data)
	digest[6] = digest[6]&15 | 0x80
	digest[8] = digest[8]&63 | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", digest[:4], digest[4:6], digest[6:8], digest[8:10], digest[10:16])
}

// RunEventID addresses the event at a zero-based index in a committed step.
func RunEventID(run string, step, index int) string {
	return OperationID("run-event", run, strconv.Itoa(step), strconv.Itoa(index))
}
