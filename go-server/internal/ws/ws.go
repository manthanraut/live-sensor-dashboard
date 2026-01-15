package ws

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

var (
	upgrader = websocket.Upgrader{
		ReadBufferSize:  1024 * 1024 * 1024,
		WriteBufferSize: 1024 * 1024 * 1024,
		CheckOrigin: func(r *http.Request) bool {
			return true
		},
	}
)

func WsHandler(c *gin.Context) {
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"Error":      err.Error(),
			"StatusCode": http.StatusInternalServerError,
			"Message":    "WEB_SOCKET_ERROR",
		})
		return
	}
	params := c.Request.URL.Query()
	devices := []string{}
	for key, val := range params {
		if strings.HasPrefix(key, "device_") {
			devices = append(devices, val[0])
		}
	}
	userid := c.Query("userid")

	client := &Client{
		Id:      userid,
		Socket:  conn,
		Send:    make(chan []byte, 256),
		Devices: devices,
	}

	Manager.Register <- client

	go client.Read()
	go client.Write()
}
