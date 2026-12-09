package processor

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

var (
	ErrSpoofedFile     = errors.New("spoofed file content")
	ErrUnsupportedFile = errors.New("unsupported file format")
	ErrCorruptImage    = errors.New("corrupt or unreadable image")
)

var allowedDetectedMIME = map[string]struct{}{
	"image/jpeg":      {},
	"image/png":       {},
	"image/webp":      {},
	"application/pdf": {},
}

// ComputeSHA256 returns the lowercase hex-encoded SHA-256 digest of data.
func ComputeSHA256(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// DetectMIME inspects raw file magic bytes rather than trusting the filename extension.
func DetectMIME(data []byte) string {
	if len(data) >= 3 && data[0] == 0xFF && data[1] == 0xD8 && data[2] == 0xFF {
		return "image/jpeg"
	}
	if len(data) >= 8 && bytes.Equal(data[:8], []byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A}) {
		return "image/png"
	}
	if len(data) >= 12 && string(data[0:4]) == "RIFF" && string(data[8:12]) == "WEBP" {
		return "image/webp"
	}
	if len(data) >= 5 && bytes.Equal(data[:5], []byte("%PDF-")) {
		return "application/pdf"
	}
	// Strip optional charset parameters returned by http.DetectContentType
	detected := http.DetectContentType(data)
	if idx := strings.Index(detected, ";"); idx != -1 {
		detected = strings.TrimSpace(detected[:idx])
	}
	return detected
}

// ValidateMIME ensures detected magic bytes belong to the allowed whitelist and match the declared MIME type.
func ValidateMIME(declared, detected string) error {
	declared = strings.ToLower(strings.TrimSpace(declared))
	detected = strings.ToLower(strings.TrimSpace(detected))

	if _, ok := allowedDetectedMIME[detected]; !ok {
		return fmt.Errorf("%w: detected %q is not an allowed media/document type", ErrSpoofedFile, detected)
	}
	if declared != "" && declared != detected {
		return fmt.Errorf("%w: declared %q does not match detected magic bytes %q", ErrSpoofedFile, declared, detected)
	}
	return nil
}
