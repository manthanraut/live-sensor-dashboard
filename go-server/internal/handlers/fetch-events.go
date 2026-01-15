package handlers

import (
	"database/sql"
	"fmt"
	"jenoptik-backend-interview/internal/models"
	"log"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
)

func FetchEvent(c *gin.Context, db *sql.DB) {
	var results map[string][]models.Event
	var event models.Event
	var err error

	query := models.QueryParams{
		Timezone:      "Europe/Berlin",
		Ctx:           c,
		DetailedQuery: false,
	}

	params := c.Request.URL.Query()
	topics := []string{}
	for key, val := range params {
		if strings.HasPrefix(key, "topic_") {
			topics = append(topics, val[0])
		}
	}

	page_number := c.Query("page")
	name := c.Query("name")

	if len(topics) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{
			"Error":      "a topic must be provided",
			"StatusCode": http.StatusBadRequest,
			"Message":    "MALFORMED_REQUEST_PAYLOAD",
		})
		return
	}

	_start := c.Query("start")
	_stop := c.Query("stop")
	detailed := c.Query("detailed")
	if boolVal, bErr := strconv.ParseBool(detailed); bErr == nil {
		query.DetailedQuery = boolVal
	}
	if _start != "" {
		query.Start = &_start
	}
	if _stop != "" {
		query.Stop = &_stop
	}

	maxRows := 100
	query.MaxRows = &maxRows

	if page_number != "" {
		if val, ok := ExtracInt64Param(page_number, c); ok {
			query.Offset = &val
		} else {
			return
		}
	}

	query.Topics = topics

	tx, err := db.BeginTx(c.Request.Context(), nil)
	if err != nil {
		fmt.Printf("failed to begin transaction: %s\n", err.Error())
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Internal Server Error"})
		return
	}

	defer tx.Rollback()

	if name != "" {
		maxRowsValue := 1
		query.MaxRows = &maxRowsValue
		results, err = event.SingleValueQuery(tx, query)
	} else {
		results, err = event.Query(tx, query)
	}

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"Error":      err.Error(),
			"StatusCode": http.StatusInternalServerError,
			"Message":    "INTERNAL_SERVER_ERROR",
		})
		return
	}

	if err := tx.Commit(); err != nil {
		log.Printf("failed to commit transaction: %v", err)
	}

	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"data": map[string]any{
			"series": results,
		},
	})
}

func ExtracInt64Param(param string, c *gin.Context) (int64, bool) {
	val, err := strconv.ParseInt(param, 10, 64)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"Error":      param + " query string can not be parsedd",
			"StatusCode": http.StatusInternalServerError,
			"Message":    "MALFORMED_REQUEST_PAYLOAD",
		})
		return 0, false
	}
	return val, true
}
