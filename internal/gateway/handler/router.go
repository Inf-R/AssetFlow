package handler

import (
	"log/slog"

	"github.com/Inf-R/assetflow/internal/gateway/middleware"
	"github.com/Inf-R/assetflow/pkg/jwt"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	swaggerFiles "github.com/swaggo/files"
	ginSwagger "github.com/swaggo/gin-swagger"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
)

type RouterDeps struct {
	Logger     *slog.Logger
	JWTManager *jwt.Manager
	Health     *HealthHandler
	Auth       *AuthHandler
	Assets     *AssetHandler
}

func NewRouter(deps RouterDeps) *gin.Engine {
	r := gin.New()
	r.Use(
		otelgin.Middleware("api-gateway"),
		middleware.RequestID(),
		middleware.PrometheusMetrics(),
		middleware.StructuredLogger(deps.Logger),
		gin.Recovery(),
	)

	r.GET("/health", deps.Health.Check)
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))
	r.GET("/swagger/*any", ginSwagger.WrapHandler(swaggerFiles.Handler))

	v1 := r.Group("/api/v1")
	{
		authGroup := v1.Group("/auth")
		{
			authGroup.POST("/register", deps.Auth.Register)
			authGroup.POST("/login", deps.Auth.Login)
		}

		assetsGroup := v1.Group("/assets")
		assetsGroup.Use(middleware.Authenticate(deps.JWTManager))
		{
			assetsGroup.POST("/presign", deps.Assets.PresignUpload)
			assetsGroup.POST("/:id/complete", deps.Assets.CompleteUpload)
			assetsGroup.GET("", deps.Assets.ListMine)
			assetsGroup.GET("/:id", deps.Assets.GetByID)
			assetsGroup.GET("/:id/download", deps.Assets.DownloadURL)
		}
	}

	return r
}
