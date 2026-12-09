package s3client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Inf-R/assetflow/internal/config"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

var ErrObjectNotFound = errors.New("object not found in storage")

type ObjectMeta struct {
	SizeBytes   int64
	ContentType string
}

// Client wraps AWS S3 SDK v2 for both internal backend operations (Head/Get/Put)
// and public client-facing Presigned URLs (which sign against S3_PUBLIC_ENDPOINT
// so AWS SigV4 Host headers remain valid across Docker networks).
type Client struct {
	internal *s3.Client
	presign  *s3.PresignClient
	bucket   string
}

func New(ctx context.Context, cfg config.S3Config) (*Client, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(
		ctx,
		awsconfig.WithRegion(cfg.Region),
		awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, ""),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("load aws s3 config: %w", err)
	}

	scheme := "http"
	if cfg.UseSSL {
		scheme = "https"
	}

	internalEndpoint := normalizeEndpoint(scheme, cfg.Endpoint)
	publicEndpoint := normalizeEndpoint(scheme, cfg.PublicEndpoint)

	internalClient := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(internalEndpoint)
		o.UsePathStyle = true
	})

	publicS3Client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(publicEndpoint)
		o.UsePathStyle = true
	})

	return &Client{
		internal: internalClient,
		presign:  s3.NewPresignClient(publicS3Client),
		bucket:   cfg.Bucket,
	}, nil
}

func normalizeEndpoint(scheme, endpoint string) string {
	if strings.HasPrefix(endpoint, "http://") || strings.HasPrefix(endpoint, "https://") {
		return endpoint
	}
	return scheme + "://" + endpoint
}

func (c *Client) Ping(ctx context.Context) error {
	_, err := c.internal.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(c.bucket),
	})
	if err != nil {
		return fmt.Errorf("s3 head bucket %q: %w", c.bucket, err)
	}
	return nil
}

// EnsureBucket checks if the configured bucket exists and creates it if missing.
func (c *Client) EnsureBucket(ctx context.Context) error {
	if err := c.Ping(ctx); err == nil {
		return nil
	}
	_, err := c.internal.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String(c.bucket),
	})
	if err != nil {
		// Re-check in case another replica created it concurrently
		if pingErr := c.Ping(ctx); pingErr == nil {
			return nil
		}
		return fmt.Errorf("create s3 bucket %q: %w", c.bucket, err)
	}
	return nil
}

func (c *Client) PresignPutObject(ctx context.Context, key, contentType string, ttl time.Duration) (string, error) {
	out, err := c.presign.PresignPutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(c.bucket),
		Key:         aws.String(key),
		ContentType: aws.String(contentType),
	}, s3.WithPresignExpires(ttl))
	if err != nil {
		return "", fmt.Errorf("presign put object: %w", err)
	}
	return out.URL, nil
}

func (c *Client) PresignGetObject(ctx context.Context, key, downloadFilename string, ttl time.Duration) (string, error) {
	input := &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	}
	if downloadFilename != "" {
		safeName := strings.ReplaceAll(downloadFilename, `"`, "")
		input.ResponseContentDisposition = aws.String(fmt.Sprintf(`inline; filename="%s"`, safeName))
	}

	out, err := c.presign.PresignGetObject(ctx, input, s3.WithPresignExpires(ttl))
	if err != nil {
		return "", fmt.Errorf("presign get object: %w", err)
	}
	return out.URL, nil
}

func (c *Client) HeadObject(ctx context.Context, key string) (*ObjectMeta, error) {
	out, err := c.internal.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isNotFoundErr(err) {
			return nil, ErrObjectNotFound
		}
		return nil, fmt.Errorf("s3 head object: %w", err)
	}

	return &ObjectMeta{
		SizeBytes:   aws.ToInt64(out.ContentLength),
		ContentType: aws.ToString(out.ContentType),
	}, nil
}

func (c *Client) GetObject(ctx context.Context, key string) (io.ReadCloser, error) {
	out, err := c.internal.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isNotFoundErr(err) {
			return nil, ErrObjectNotFound
		}
		return nil, fmt.Errorf("s3 get object: %w", err)
	}
	return out.Body, nil
}

func (c *Client) PutObject(ctx context.Context, key, contentType string, body io.Reader, sizeBytes int64) error {
	_, err := c.internal.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(c.bucket),
		Key:           aws.String(key),
		ContentType:   aws.String(contentType),
		Body:          body,
		ContentLength: aws.Int64(sizeBytes),
	})
	if err != nil {
		return fmt.Errorf("s3 put object: %w", err)
	}
	return nil
}

func isNotFoundErr(err error) bool {
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) && respErr.HTTPStatusCode() == http.StatusNotFound {
		return true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code := apiErr.ErrorCode()
		return code == "NotFound" || code == "NoSuchKey"
	}
	return false
}
