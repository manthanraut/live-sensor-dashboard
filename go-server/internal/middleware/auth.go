package middleware

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

func AuthMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		var accessToken string

		if cookie, err := c.Cookie("access_token"); err == nil && cookie != "" {
			accessToken = cookie
		}

		if accessToken == "" {
			tokenHeader := c.Request.Header.Get("Authorization")
			if strings.HasPrefix(tokenHeader, "Bearer ") {
				accessToken = strings.TrimPrefix(tokenHeader, "Bearer ")
			}
		}

		if accessToken == "" {
			accessToken = c.Query("access_token")
		}

		if accessToken == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
				"err": "Authorization token not provided via cookie, header, or query parameter.",
			})
			return
		}

		c.Set("access_token", accessToken)
		c.Next()
	}
}
