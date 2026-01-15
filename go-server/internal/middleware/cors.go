package middleware

import (
	"os"
	"slices"

	"github.com/gin-gonic/gin"
)

func makeUnique(slice []string) []string {
	uniqueMap := make(map[string]bool)
	uniqueSlice := []string{}

	for _, item := range slice {
		if _, exists := uniqueMap[item]; !exists {
			uniqueMap[item] = true
			uniqueSlice = append(uniqueSlice, item)
		}
	}

	return uniqueSlice
}

func CORSMiddleware() gin.HandlerFunc {
	allowedHeaders := "Content-Type, Content-Length, Accept-Encoding, User-Scope, User-Role, Authorization, accept, origin, Cache-Control, X-Requested-With, content-disposition"
	corsOrigin := os.Getenv("CORS_ORIGIN")
	allowedOrigins := []string{"https://myserv.jenoptik.com", "https://www.myserv.jenoptik.com", corsOrigin}
	uniqueAllowedOrigins := makeUnique(allowedOrigins)
	return func(c *gin.Context) {
		origin := c.Request.Header.Get("Origin")
		if slices.Contains(uniqueAllowedOrigins, origin) {
			c.Writer.Header().Set("Access-Control-Allow-Origin", origin)
			c.Writer.Header().Set("Access-Control-Allow-Credentials", "true")
			c.Writer.Header().Set("Access-Control-Allow-Headers", allowedHeaders)
			c.Writer.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS, GET, PUT, PATCH, DELETE")

			if c.Request.Method == "OPTIONS" {
				c.AbortWithStatus(204)
				return
			}
		}

		c.Next()
	}
}
