package mediagen

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

type ProviderPlugin interface {
	plugin.Plugin
	MediaGenProvider
}

type mediaAdapter struct {
	plugin.Base
	MediaGenProvider
}

type guardedMedia struct {
	r       *plugin.Registry
	id      string
	p       ProviderPlugin
	http    *httpProvider
	slots   chan struct{}
	timeout time.Duration
}

// A live response body depends on its original request context. Keep the
// endpoint lease until the consumer closes it, including on partial reads.
func (p *guardedMedia) call(ctx context.Context, hook string, fn func(context.Context) (*Asset, error)) error {
	release := func() {}
	if p.slots != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.timeout)
		if err := model.AcquireSlot(ctx, p.slots); err != nil {
			cancel()
			return err
		}
		release = sync.OnceFunc(func() { cancel(); <-p.slots })
		context.AfterFunc(ctx, release)
	}
	var asset *Asset
	err := p.r.Open(ctx, p.id, hook, func(c context.Context) error {
		var err error
		if p.slots != nil {
			c = model.PluginContext(c)
		}
		asset, err = fn(c)
		if err == nil && asset != nil && asset.Body == nil {
			return errResponse
		}
		return err
	})
	if err != nil || asset == nil {
		if asset != nil && asset.Body != nil {
			_ = p.r.Open(context.WithoutCancel(ctx), p.id, "close_body", func(context.Context) error { return asset.Body.Close() })
			asset.Body = nil
		}
		release()
	} else if p.slots != nil {
		asset.Body = &pluginBody{p: p, ctx: ctx, body: asset.Body, release: release}
	}
	return err
}

type pluginBody struct {
	p       *guardedMedia
	ctx     context.Context
	body    io.ReadCloser
	release func()
}

func (b *pluginBody) Read(buf []byte) (n int, err error) {
	var eof bool
	err = b.p.r.Open(b.ctx, b.p.id, "read", func(context.Context) error {
		var e error
		n, e = b.body.Read(buf)
		if n < 0 || n > len(buf) {
			n = 0
			return errResponse
		}
		if e == io.EOF {
			eof = true
			return nil
		}
		return e
	})
	if err == nil && eof {
		err = io.EOF
	}
	return
}

func (b *pluginBody) Close() error {
	defer b.release()
	return b.p.r.Open(context.WithoutCancel(b.ctx), b.p.id, "close_body", func(context.Context) error { return b.body.Close() })
}

func (p *guardedMedia) generate(ctx context.Context, hook, kind string, q Request, f func(context.Context, Request) (Asset, error)) (a Asset, err error) {
	if err := validateRequest(q, kind); err != nil {
		return Asset{}, err
	}
	err = p.call(ctx, hook, func(c context.Context) (*Asset, error) {
		var e error
		a, e = f(c, q)
		return &a, e
	})
	return
}

func (p *guardedMedia) GenerateImage(ctx context.Context, q Request) (Asset, error) {
	return p.generate(ctx, "generate_image", "image", q, p.p.GenerateImage)
}
func (p *guardedMedia) EditImage(ctx context.Context, q Request) (Asset, error) {
	return p.generate(ctx, "edit_image", "image_edit", q, p.p.EditImage)
}
func (p *guardedMedia) GenerateAudioClip(ctx context.Context, q Request) (Asset, error) {
	return p.generate(ctx, "generate_audio", "audio", q, p.p.GenerateAudioClip)
}
func (p *guardedMedia) SubmitVideoJob(ctx context.Context, q Request) (id string, err error) {
	if err := validateRequest(q, "video"); err != nil {
		return "", err
	}
	err = p.call(ctx, "submit_video", func(c context.Context) (*Asset, error) {
		var e error
		id, e = p.p.SubmitVideoJob(c, q)
		if e == nil && !providerID.MatchString(id) {
			e = errResponse
		}
		return nil, e
	})
	return
}
func (p *guardedMedia) GetVideoJobStatus(ctx context.Context, id string) (s VideoStatus, err error) {
	if !providerID.MatchString(id) {
		return VideoStatus{}, errResponse
	}
	err = p.call(ctx, "poll_video", func(c context.Context) (*Asset, error) {
		var e error
		s, e = p.p.GetVideoJobStatus(c, id)
		if s.Asset != nil {
			a := *s.Asset
			s.Asset = &a
		}
		return s.Asset, e
	})
	return
}
