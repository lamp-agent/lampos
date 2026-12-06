package guestd

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/draw"
	"image/png"
	"os"
)

// Render a coarse wireframe, never a screenshot containing account details.
// A diagnostic failure must not erase progress or trigger another action.
func (rs *replaySession) layoutPreview(ctx context.Context, dir string) string {
	obs, err := rs.observe(ctx, nil, true, false)
	if err != nil || obs.url == "" || len(obs.boxes) > 64 {
		return ""
	}
	img := image.NewRGBA(image.Rect(0, 0, 320, 180))
	draw.Draw(img, img.Bounds(), image.NewUniform(color.RGBA{242, 246, 249, 255}), image.Point{}, draw.Src)
	ink := image.NewUniform(color.RGBA{102, 131, 156, 255})
	for _, box := range obs.boxes {
		x, y := max(0, box[0]), max(0, box[1])
		right, bottom := min(32, box[2]), min(18, box[3])
		if right <= x || bottom <= y {
			continue
		}
		draw.Draw(img, image.Rect(x*10+1, y*10+1, right*10-1, bottom*10-1), ink, image.Point{}, draw.Src)
	}
	var data bytes.Buffer
	if png.Encode(&data, img) != nil {
		return ""
	}
	s := rs.server
	s.filesMu.Lock()
	defer s.filesMu.Unlock()
	available, err := s.availableQuota(ctx, "")
	if err != nil || int64(data.Len()) > available {
		return ""
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return ""
	}
	defer root.Close()
	for _, name := range []string{".lamp", ".lamp/drift"} {
		if err = root.Mkdir(name, 0755); err != nil && !errors.Is(err, os.ErrExist) {
			return ""
		}
		info, err := root.Lstat(name)
		if err != nil || !info.IsDir() {
			return ""
		}
	}
	path := ".lamp/drift/" + JobID(rs.request.Key) + ".png"
	f, err := root.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return ""
	}
	_, err = f.Write(data.Bytes())
	if errors.Join(err, f.Sync(), f.Close()) != nil {
		return ""
	}
	return path
}
