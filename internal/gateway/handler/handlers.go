package handler

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/Inf-R/assetflow/internal/gateway/middleware"
	"github.com/Inf-R/assetflow/internal/gateway/response"
	"github.com/Inf-R/assetflow/internal/gateway/service"
	"github.com/gin-gonic/gin"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type Pinger interface {
	Ping(ctx context.Context) error
}

type HealthHandler struct {
	metadataHealth healthpb.HealthClient
	s3             Pinger
	kafka          Pinger
}

func NewHealthHandler(metadataHealth healthpb.HealthClient, s3, kafka Pinger) *HealthHandler {
	return &HealthHandler{
		metadataHealth: metadataHealth,
		s3:             s3,
		kafka:          kafka,
	}
}

type HealthResponse struct {
	Status          string `json:"status" example:"ok"`
	MetadataService string `json:"metadata_service" example:"up"`
	ObjectStorage   string `json:"object_storage" example:"up"`
	Kafka           string `json:"kafka" example:"up"`
}

// Check godoc
// @Summary      Health check
// @Description  Checks connectivity to gRPC metadata-service, S3/MinIO bucket, and Redpanda/Kafka brokers
// @Tags         System
// @Produce      json
// @Success      200  {object}  response.Envelope{data=HealthResponse}
// @Failure      503  {object}  response.Envelope{data=HealthResponse}
// @Router       /health [get]
func (h *HealthHandler) Check(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()

	res := HealthResponse{
		Status:          "ok",
		MetadataService: "up",
		ObjectStorage:   "up",
		Kafka:           "up",
	}
	healthy := true

	if h.metadataHealth != nil {
		hc, err := h.metadataHealth.Check(ctx, &healthpb.HealthCheckRequest{})
		if err != nil || hc.GetStatus() != healthpb.HealthCheckResponse_SERVING {
			res.MetadataService = "down"
			healthy = false
		}
	}
	if h.s3 != nil {
		if err := h.s3.Ping(ctx); err != nil {
			res.ObjectStorage = "down"
			healthy = false
		}
	}
	if h.kafka != nil {
		if err := h.kafka.Ping(ctx); err != nil {
			res.Kafka = "down"
			healthy = false
		}
	}

	if !healthy {
		res.Status = "degraded"
		c.JSON(http.StatusServiceUnavailable, response.Envelope{
			Success: false,
			Data:    res,
			Error: &response.ErrorBody{
				Code:    "DEPENDENCY_UNAVAILABLE",
				Message: "one or more downstream dependencies failed health check",
			},
		})
		return
	}

	response.OK(c, res)
}

type AuthHandler struct {
	svc *service.GatewayService
}

func NewAuthHandler(svc *service.GatewayService) *AuthHandler {
	return &AuthHandler{svc: svc}
}

// Register godoc
// @Summary      Register a new user
// @Description  Creates a user via metadata-service gRPC and issues a JWT access token
// @Tags         Auth
// @Accept       json
// @Produce      json
// @Param        request  body      service.RegisterInput  true  "Registration payload"
// @Success      201      {object}  response.Envelope{data=service.AuthResponse}
// @Failure      400      {object}  response.Envelope
// @Failure      409      {object}  response.Envelope
// @Router       /api/v1/auth/register [post]
func (h *AuthHandler) Register(c *gin.Context) {
	var input service.RegisterInput
	if err := c.ShouldBindJSON(&input); err != nil {
		response.ErrorWithCode(c, http.StatusBadRequest, "VALIDATION_ERROR", err.Error())
		return
	}
	res, err := h.svc.Register(c.Request.Context(), input)
	if err != nil {
		response.FromError(c, err)
		return
	}
	response.Created(c, res)
}

// Login godoc
// @Summary      Authenticate user
// @Description  Verifies credentials against metadata-service gRPC and returns a JWT access token
// @Tags         Auth
// @Accept       json
// @Produce      json
// @Param        request  body      service.LoginInput  true  "Login payload"
// @Success      200      {object}  response.Envelope{data=service.AuthResponse}
// @Failure      400      {object}  response.Envelope
// @Failure      401      {object}  response.Envelope
// @Router       /api/v1/auth/login [post]
func (h *AuthHandler) Login(c *gin.Context) {
	var input service.LoginInput
	if err := c.ShouldBindJSON(&input); err != nil {
		response.ErrorWithCode(c, http.StatusBadRequest, "VALIDATION_ERROR", err.Error())
		return
	}
	res, err := h.svc.Login(c.Request.Context(), input)
	if err != nil {
		response.FromError(c, err)
		return
	}
	response.OK(c, res)
}

type AssetHandler struct {
	svc *service.GatewayService
}

func NewAssetHandler(svc *service.GatewayService) *AssetHandler {
	return &AssetHandler{svc: svc}
}

// PresignUpload godoc
// @Summary      Request direct-to-S3 Presigned PUT URL
// @Description  Registers a PENDING_UPLOAD asset in metadata-service and returns a short-lived S3 Presigned PUT URL
// @Tags         Assets
// @Accept       json
// @Produce      json
// @Security     BearerAuth
// @Param        request  body      service.PresignUploadInput  true  "Upload metadata"
// @Success      201      {object}  response.Envelope{data=service.PresignUploadResponse}
// @Failure      400      {object}  response.Envelope
// @Failure      401      {object}  response.Envelope
// @Failure      413      {object}  response.Envelope
// @Router       /api/v1/assets/presign [post]
func (h *AssetHandler) PresignUpload(c *gin.Context) {
	var input service.PresignUploadInput
	if err := c.ShouldBindJSON(&input); err != nil {
		response.ErrorWithCode(c, http.StatusBadRequest, "VALIDATION_ERROR", err.Error())
		return
	}
	ownerID := c.GetString(middleware.ContextUserIDKey)
	res, err := h.svc.RequestPresignedUpload(c.Request.Context(), ownerID, input)
	if err != nil {
		response.FromError(c, err)
		return
	}
	response.Created(c, res)
}

// CompleteUpload godoc
// @Summary      Confirm upload & trigger async processing
// @Description  Verifies the uploaded object exists in S3 (HeadObject), marks status PROCESSING, and publishes a media.uploaded event to Redpanda/Kafka
// @Tags         Assets
// @Produce      json
// @Security     BearerAuth
// @Param        id   path      string  true  "Asset UUID"
// @Success      202  {object}  response.Envelope{data=service.MediaAssetDTO}
// @Failure      400  {object}  response.Envelope
// @Failure      401  {object}  response.Envelope
// @Failure      403  {object}  response.Envelope
// @Failure      404  {object}  response.Envelope
// @Failure      409  {object}  response.Envelope
// @Router       /api/v1/assets/{id}/complete [post]
func (h *AssetHandler) CompleteUpload(c *gin.Context) {
	ownerID := c.GetString(middleware.ContextUserIDKey)
	res, err := h.svc.CompleteUpload(c.Request.Context(), ownerID, c.Param("id"))
	if err != nil {
		response.FromError(c, err)
		return
	}
	response.Accepted(c, res)
}

// ListMine godoc
// @Summary      List caller's media assets
// @Description  Returns media assets and processed variants belonging to the authenticated user
// @Tags         Assets
// @Produce      json
// @Security     BearerAuth
// @Param        limit   query     int  false  "Page size (default 20, max 100)"
// @Param        offset  query     int  false  "Offset (default 0)"
// @Success      200     {object}  response.Envelope{data=[]service.MediaAssetDTO}
// @Failure      401     {object}  response.Envelope
// @Router       /api/v1/assets [get]
func (h *AssetHandler) ListMine(c *gin.Context) {
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "20"))
	offset, _ := strconv.Atoi(c.DefaultQuery("offset", "0"))
	ownerID := c.GetString(middleware.ContextUserIDKey)

	assets, err := h.svc.ListMyAssets(c.Request.Context(), ownerID, int32(limit), int32(offset))
	if err != nil {
		response.FromError(c, err)
		return
	}
	response.OK(c, assets)
}

// GetByID godoc
// @Summary      Get media asset details
// @Description  Returns a single asset owned by the caller along with its processed variants
// @Tags         Assets
// @Produce      json
// @Security     BearerAuth
// @Param        id   path      string  true  "Asset UUID"
// @Success      200  {object}  response.Envelope{data=service.MediaAssetDTO}
// @Failure      400  {object}  response.Envelope
// @Failure      401  {object}  response.Envelope
// @Failure      403  {object}  response.Envelope
// @Failure      404  {object}  response.Envelope
// @Router       /api/v1/assets/{id} [get]
func (h *AssetHandler) GetByID(c *gin.Context) {
	ownerID := c.GetString(middleware.ContextUserIDKey)
	asset, err := h.svc.GetAsset(c.Request.Context(), ownerID, c.Param("id"))
	if err != nil {
		response.FromError(c, err)
		return
	}
	response.OK(c, asset)
}

// DownloadURL godoc
// @Summary      Generate short-lived Presigned GET download URL
// @Description  Verifies ownership and returns a temporary S3 download link for raw or processed variant (thumbnail/medium)
// @Tags         Assets
// @Produce      json
// @Security     BearerAuth
// @Param        id       path      string  true   "Asset UUID"
// @Param        variant  query     string  false  "Variant name: raw (default), thumbnail, or medium"
// @Success      200      {object}  response.Envelope{data=service.DownloadURLResponse}
// @Failure      400      {object}  response.Envelope
// @Failure      401      {object}  response.Envelope
// @Failure      403      {object}  response.Envelope
// @Failure      404      {object}  response.Envelope
// @Router       /api/v1/assets/{id}/download [get]
func (h *AssetHandler) DownloadURL(c *gin.Context) {
	ownerID := c.GetString(middleware.ContextUserIDKey)
	variant := c.DefaultQuery("variant", "raw")
	res, err := h.svc.GetDownloadURL(c.Request.Context(), ownerID, c.Param("id"), variant)
	if err != nil {
		response.FromError(c, err)
		return
	}
	response.OK(c, res)
}
