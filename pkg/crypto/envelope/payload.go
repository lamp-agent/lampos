package envelope

import "context"

// PayloadCipher is for bounded, short-lived protocol state. It uses its own
// context domain and a separate deployment key ring. Credential callers retain
// the smaller Seal/Open limits, including during rotation.
type PayloadCipher struct{ Keys KeyWrapper }

const maxPayload = 256 << 10

func payloadContext(aad []byte) []byte {
	if len(aad) == 0 {
		return nil
	}
	return append([]byte("lamp/payload/v1\x00"), aad...)
}

func (p PayloadCipher) Seal(ctx context.Context, aad, data []byte) ([]byte, error) {
	return seal(ctx, p.Keys, payloadContext(aad), data, maxPayload)
}

func (p PayloadCipher) Open(ctx context.Context, aad, encoded []byte) ([]byte, error) {
	return open(ctx, p.Keys, payloadContext(aad), encoded, maxPayload)
}
