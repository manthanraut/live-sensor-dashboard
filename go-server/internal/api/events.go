package api

import (
	"database/sql"
	"jenoptik-backend-interview/internal/handlers"
	"jenoptik-backend-interview/internal/ws"

	"github.com/gin-gonic/gin"
)

type EventHandler struct {
	PG *sql.DB
}

func NewEventsHandler(db *sql.DB) *EventHandler {
	return &EventHandler{PG: db}
}

func (e *EventHandler) HandleFetchEvents(c *gin.Context) {
	handlers.FetchEvent(c, e.PG)
}

func EventsRoute(engine *gin.Engine, db *sql.DB) {
	grp := engine.Group("/events")
	handler := NewEventsHandler(db)
	grp.GET("/ws", ws.WsHandler)
	grp.GET("/get", handler.HandleFetchEvents)
}
