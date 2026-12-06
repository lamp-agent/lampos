package browserflow

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
)

// StepOperationID binds the action trace to its replay and one-based step.
func StepOperationID(operationID string, step int) string {
	sum := sha256.Sum256([]byte(operationID + ":" + strconv.Itoa(step)))
	return hex.EncodeToString(sum[:])
}
