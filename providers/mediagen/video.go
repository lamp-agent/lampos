package mediagen

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func (p *httpProvider) SubmitVideoJob(ctx context.Context, q Request) (job string, err error) {
	if err := validateRequest(q, "video"); err != nil {
		return "", err
	}
	ctx, span := startMedia(ctx, "openai", p.ep.Model, "video", q.Prompt)
	defer func() { telemetry.End(span, err) }()
	ctx, finish, err := p.enter(ctx, "async-video")
	if err != nil {
		return "", err
	}
	defer finish()
	q.Modality = "video"
	body := struct {
		Model     string `json:"model"`
		Prompt    string `json:"prompt"`
		Seconds   string `json:"seconds,omitempty"`
		Size      string `json:"size,omitempty"`
		Reference *struct {
			URL string `json:"image_url"`
		} `json:"input_reference,omitempty"`
	}{Model: p.ep.Model, Prompt: q.Prompt, Size: requestSize(q, p.ep.Model)}
	if q.DurationSec > 0 {
		body.Seconds = strconv.Itoa(q.DurationSec)
	}
	if len(q.References) == 1 {
		ref := q.References[0]
		verified, media, err := imageReference(ref)
		if err != nil {
			return "", err
		}
		data, err := io.ReadAll(media)
		if err != nil {
			return "", err
		}
		body.Reference = &struct {
			URL string `json:"image_url"`
		}{URL: "data:" + verified.MIME() + ";base64," + base64.StdEncoding.EncodeToString(data)}
	}
	data, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	resp, err := p.request(ctx, http.MethodPost, "/videos", q.OperationID, "application/json", bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	var out struct {
		ID string `json:"id"`
	}
	if err = parseJSON(resp, maxJobJSON, &out); err != nil {
		return "", err
	}
	if !providerID.MatchString(out.ID) {
		return "", errResponse
	}
	return out.ID, nil
}

func (p *httpProvider) GetVideoJobStatus(ctx context.Context, id string) (status VideoStatus, err error) {
	if !providerID.MatchString(id) {
		return VideoStatus{}, api.ErrInvalid
	}
	ctx, span := startMedia(ctx, "openai", p.ep.Model, "video_poll", "")
	defer func() { telemetry.End(span, err) }()
	ctx, finish, err := p.enter(ctx, "async-video")
	if err != nil {
		return VideoStatus{}, err
	}
	out, err := p.poll(ctx, id)
	if err != nil || out.Asset == nil {
		finish()
		return out, err
	}
	a := keepSlot(*out.Asset, finish)
	out.Asset = &a
	return out, nil
}

func (p *httpProvider) poll(ctx context.Context, id string) (VideoStatus, error) {
	path := "/videos/" + id
	resp, err := p.request(ctx, http.MethodGet, path, "", "", nil)
	if err != nil {
		return VideoStatus{}, err
	}
	var out struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		URL    string `json:"url"`
	}
	if err = parseJSON(resp, maxJobJSON, &out); err != nil {
		return VideoStatus{}, err
	}
	if out.ID != id {
		return VideoStatus{}, errResponse
	}
	switch strings.ToLower(out.Status) {
	case "queued", "pending", "running", "in_progress", "processing":
		return VideoStatus{State: Pending}, nil
	case "failed", "canceled", "cancelled", "expired":
		return VideoStatus{State: Failed}, nil
	case "succeeded", "completed":
		var a Asset
		if out.URL != "" {
			a, err = p.download(ctx, out.URL, "video")
		} else {
			resp, err = p.request(ctx, http.MethodGet, path+"/content", "", "", nil)
			if err == nil {
				a, err = assetFrom(resp.Body, resp.ContentLength, "video")
			}
		}
		if err != nil {
			return VideoStatus{}, err
		}
		return VideoStatus{State: Succeeded, Asset: &a}, nil
	default:
		return VideoStatus{}, errResponse
	}
}
