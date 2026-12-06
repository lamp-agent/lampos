package api

// TrustLevel identifies the authority of a model input. It is computed by
// the server from authenticated authorship and tool receipts.
type TrustLevel string

const (
	TrustedSystem     TrustLevel = "TRUSTED_SYSTEM"
	TrustedOwner      TrustLevel = "TRUSTED_OWNER"
	UntrustedExternal TrustLevel = "UNTRUSTED_EXTERNAL"
)
