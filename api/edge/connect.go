package edge

import "time"

const (
	HeaderDevice    = "X-Lamp-Edge-Device"
	HeaderNonce     = "X-Lamp-Edge-Nonce"
	HeaderMounts    = "X-Lamp-Edge-Mounts"
	HeaderSignature = "X-Lamp-Edge-Signature"
)

type ChallengeRequest struct {
	DeviceID string `json:"device_id"`
}
type Challenge struct {
	Nonce     string    `json:"nonce"`
	ExpiresAt time.Time `json:"expires_at"`
}

// ConnectProofMessage authenticates the exact wire representation, including the mount.
func ConnectProofMessage(deviceID, nonce, mountsHeader string) []byte {
	return []byte("lamp-edge-connect-v1\n" + deviceID + "\n" + nonce + "\n" + mountsHeader)
}
