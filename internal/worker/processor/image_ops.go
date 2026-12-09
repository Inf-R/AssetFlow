package processor

import (
	"bytes"
	"fmt"
	"image"
	"image/jpeg"
	_ "image/png"
	"math"

	xdraw "golang.org/x/image/draw"
	_ "golang.org/x/image/webp"
)

type VariantSpec struct {
	Name      string
	MaxWidth  int
	Quality   int
	Extension string
}

var DefaultImageVariants = []VariantSpec{
	{Name: "thumbnail", MaxWidth: 300, Quality: 82, Extension: "jpg"},
	{Name: "medium", MaxWidth: 1080, Quality: 85, Extension: "jpg"},
}

type GeneratedVariant struct {
	Name      string
	MimeType  string
	Extension string
	Width     int32
	Height    int32
	Data      []byte
}

type ImageResult struct {
	OriginalWidth  int32
	OriginalHeight int32
	Variants       []GeneratedVariant
}

// ProcessImage decodes an image (JPEG, PNG, WebP) and re-encodes clean, resized JPEG variants.
// Re-encoding from raw decoded pixels strips all EXIF/GPS/XMP metadata automatically.
func ProcessImage(raw []byte, specs []VariantSpec) (*ImageResult, error) {
	src, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptImage, err)
	}

	bounds := src.Bounds()
	origW := bounds.Dx()
	origH := bounds.Dy()
	if origW <= 0 || origH <= 0 {
		return nil, fmt.Errorf("%w: invalid image dimensions %dx%d", ErrCorruptImage, origW, origH)
	}

	if len(specs) == 0 {
		specs = DefaultImageVariants
	}

	variants := make([]GeneratedVariant, 0, len(specs))
	for _, spec := range specs {
		targetW, targetH := fitWidth(origW, origH, spec.MaxWidth)
		dst := image.NewRGBA(image.Rect(0, 0, targetW, targetH))
		xdraw.BiLinear.Scale(dst, dst.Bounds(), src, bounds, xdraw.Over, nil)

		var buf bytes.Buffer
		quality := spec.Quality
		if quality <= 0 || quality > 100 {
			quality = 85
		}
		if err := jpeg.Encode(&buf, dst, &jpeg.Options{Quality: quality}); err != nil {
			return nil, fmt.Errorf("encode variant %s: %w", spec.Name, err)
		}

		variants = append(variants, GeneratedVariant{
			Name:      spec.Name,
			MimeType:  "image/jpeg",
			Extension: spec.Extension,
			Width:     int32(targetW),
			Height:    int32(targetH),
			Data:      buf.Bytes(),
		})
	}

	return &ImageResult{
		OriginalWidth:  int32(origW),
		OriginalHeight: int32(origH),
		Variants:       variants,
	}, nil
}

// fitWidth scales down proportionally to maxWidth without ever upscaling smaller images.
func fitWidth(origW, origH, maxWidth int) (int, int) {
	if maxWidth <= 0 || origW <= maxWidth {
		return origW, origH
	}
	ratio := float64(maxWidth) / float64(origW)
	newH := int(math.Round(float64(origH) * ratio))
	if newH < 1 {
		newH = 1
	}
	return maxWidth, newH
}
