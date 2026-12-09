package processor_test

import (
	"bytes"
	"errors"
	"image"
	"image/color"
	"image/png"
	"testing"

	"github.com/Inf-R/assetflow/internal/worker/processor"
)

func makeTestPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			img.Set(x, y, color.RGBA{R: uint8(x % 255), G: uint8(y % 255), B: 180, A: 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode test png: %v", err)
	}
	return buf.Bytes()
}

func TestDetectAndValidateMIME(t *testing.T) {
	pngData := makeTestPNG(t, 64, 64)
	if got := processor.DetectMIME(pngData); got != "image/png" {
		t.Fatalf("expected image/png, got %q", got)
	}
	if err := processor.ValidateMIME("image/png", "image/png"); err != nil {
		t.Fatalf("expected valid png validation, got %v", err)
	}

	pdfData := []byte("%PDF-1.7\n1 0 obj\n<<>>\nendobj\n")
	if got := processor.DetectMIME(pdfData); got != "application/pdf" {
		t.Fatalf("expected application/pdf, got %q", got)
	}

	// Spoofed shell script pretending to be JPEG must be rejected
	spoofed := []byte("#!/bin/sh\necho malicious\n")
	detected := processor.DetectMIME(spoofed)
	if err := processor.ValidateMIME("image/jpeg", detected); !errors.Is(err, processor.ErrSpoofedFile) {
		t.Fatalf("expected ErrSpoofedFile for spoofed script, got %v (detected=%q)", err, detected)
	}

	// Mismatched declared vs detected (real PNG declared as JPEG)
	if err := processor.ValidateMIME("image/jpeg", "image/png"); !errors.Is(err, processor.ErrSpoofedFile) {
		t.Fatalf("expected ErrSpoofedFile on MIME mismatch, got %v", err)
	}
}

func TestProcessImage_ResizeAndCleanReencode(t *testing.T) {
	rawPNG := makeTestPNG(t, 1600, 800)

	res, err := processor.ProcessImage(rawPNG, processor.DefaultImageVariants)
	if err != nil {
		t.Fatalf("ProcessImage failed: %v", err)
	}
	if res.OriginalWidth != 1600 || res.OriginalHeight != 800 {
		t.Fatalf("unexpected original dimensions: %dx%d", res.OriginalWidth, res.OriginalHeight)
	}
	if len(res.Variants) != 2 {
		t.Fatalf("expected 2 variants, got %d", len(res.Variants))
	}

	thumb := res.Variants[0]
	if thumb.Name != "thumbnail" || thumb.Width != 300 || thumb.Height != 150 {
		t.Fatalf("unexpected thumbnail variant: %+v", thumb)
	}
	if processor.DetectMIME(thumb.Data) != "image/jpeg" {
		t.Fatalf("expected clean JPEG magic bytes for thumbnail")
	}

	med := res.Variants[1]
	if med.Name != "medium" || med.Width != 1080 || med.Height != 540 {
		t.Fatalf("unexpected medium variant: %+v", med)
	}
}

func TestProcessImage_NeverUpscalesSmallImage(t *testing.T) {
	smallPNG := makeTestPNG(t, 200, 100)
	res, err := processor.ProcessImage(smallPNG, processor.DefaultImageVariants)
	if err != nil {
		t.Fatalf("ProcessImage small failed: %v", err)
	}
	for _, v := range res.Variants {
		if v.Width != 200 || v.Height != 100 {
			t.Fatalf("variant %s was upscaled to %dx%d", v.Name, v.Width, v.Height)
		}
	}
}
