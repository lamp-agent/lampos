package api

import "time"

const (
	EvidenceDocumentPage   = "document_page"
	EvidenceImageRegion    = "image_region"
	EvidenceAudioVideoSpan = "audio_video_span"
	EvidenceArtifactChunk  = "artifact_chunk"
)

// CreateMemoryEvidenceRequest identifies a source and a location within it.
// Coordinates are normalized x, y, width and height. Times are milliseconds.
type CreateMemoryEvidenceRequest struct {
	MemoryID      string    `json:"memory_id"`
	Modality      string    `json:"modality"`
	ArtifactURI   string    `json:"artifact_uri"`
	MIMEType      string    `json:"mime_type"`
	Title         string    `json:"title"`
	PageNumber    *int      `json:"page_number,omitempty"`
	BBoxJSON      []float64 `json:"bbox_json,omitempty"`
	StartMS       *int64    `json:"start_ms,omitempty"`
	EndMS         *int64    `json:"end_ms,omitempty"`
	QuoteExcerpt  string    `json:"quote_excerpt"`
	ContentSHA256 string    `json:"content_sha256"`
}

type EvidenceAnchor struct {
	CreateMemoryEvidenceRequest
	EvidenceID string    `json:"evidence_id"`
	CreatedAt  time.Time `json:"created_at"`
}

type MemoryEvidenceList struct {
	Items []EvidenceAnchor `json:"items"`
}
