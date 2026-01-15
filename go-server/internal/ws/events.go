package ws

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type PGEvent struct {
	Timestamp string      `json:"timestamp"`
	Action    string      `json:"action"`
	Schema    string      `json:"schema"`
	TableName string      `json:"public"`
	Event     SensorEvent `json:"sensor_data"`
}

type SensorEvent struct {
	Name       string `json:"name" gorm:"column:name"`
	Timestamp  string `json:"timestamp" gorm:"index:events_time_idx,sort:desc,type:btree,column:timestamp"`
	SensorID   string `json:"sensor_id" gorm:"index:events_unix_time_idx,sort:desc,type:btree,column:sensor_id"`
	Topic      string `json:"topic" gorm:"column:topic"`
	Value      string `json:"value" gorm:"column:value"`
	Attributes string `json:"attributes" gorm:"column:attributes"`
	MachineID  string `json:"machine_id" gorm:"machine_id"`
}

type ClientManager struct {
	Clients       map[*Client]bool
	Broadcast     chan []byte
	Register      chan *Client
	Unregister    chan *Client
	EventsChannel chan PGEvent
	clientsMu     sync.RWMutex
}

type WebsocketConfig struct {
	numEventWorkers    int
	MaxMessageSize     int64
	PongWait           time.Duration
	PingPeriod         time.Duration
	WriteWait          time.Duration
	ConnectionDuration time.Duration
}

func NewWebsocketConfig() *WebsocketConfig {
	optimalNumWorkers := runtime.NumCPU() * 2
	if optimalNumWorkers == 0 {
		optimalNumWorkers = 2
	}

	log.Println("total number of workers: ", optimalNumWorkers)
	return &WebsocketConfig{
		numEventWorkers:    optimalNumWorkers,
		MaxMessageSize:     16 * 1024,                   // 16 KB
		PongWait:           75 * time.Second,            // 75 seconds
		PingPeriod:         (75 * time.Second * 9) / 10, // 67.5 seconds
		WriteWait:          10 * time.Second,            // 10 seconds
		ConnectionDuration: 10 * time.Minute,
	}
}

func NewClientManager() *ClientManager {
	return &ClientManager{
		Broadcast:     make(chan []byte),
		Register:      make(chan *Client),
		Unregister:    make(chan *Client, 100),
		Clients:       make(map[*Client]bool),
		EventsChannel: make(chan PGEvent, 1000),
		clientsMu:     sync.RWMutex{},
	}
}

var socketConfig = NewWebsocketConfig()
var Manager = NewClientManager()

// Client
type Client struct {
	Id      string
	Socket  *websocket.Conn
	Send    chan []byte
	Devices []string
}

type Message struct {
	Sender    string `json:"sender,omitempty"`
	Recipient string `json:"recipient,omitempty"`
	Content   string `json:"content,omitempty"`
	ServerIP  string `json:"serverIp,omitempty"`
	SenderIP  string `json:"senderIp,omitempty"`
}

func (manager *ClientManager) isClientPresent(newClient *Client) bool {
	fmt.Printf("current client: %+v\n", *newClient)
	for client, status := range manager.Clients {
		if client.Id == newClient.Id {
			log.Printf("Client %s re-registered with different topics. Updating.", newClient.Id)
			close(client.Send)
			delete(manager.Clients, client)
			manager.Unregister <- client
			manager.Clients[newClient] = true
			return status
		}
	}
	return false
}

func (manager *ClientManager) Start() {
	manager.startEventWorkers(socketConfig.numEventWorkers)

	for {
		select {
		case conn := <-manager.Register:
			manager.clientsMu.Lock()
			if ok := manager.isClientPresent(conn); !ok {
				manager.Clients[conn] = true
				log.Printf("A client with id %s and sender_ip %s has successfully connected.", conn.Id, conn.Socket.RemoteAddr().String())
				jsonMessage, _ := json.Marshal(&Message{Content: "A new socket has connected.", ServerIP: LocalIp(), SenderIP: conn.Socket.RemoteAddr().String()})
				select {
				case conn.Send <- jsonMessage:
				default:
					log.Printf("WARNING: Client %s's send channel blocked during registration welcome message. Skipping.", conn.Id)
				}
			}
			manager.clientsMu.Unlock()

		case conn := <-manager.Unregister:
			manager.clientsMu.Lock()
			if _, ok := manager.Clients[conn]; ok {
				close(conn.Send)
				delete(manager.Clients, conn)
				log.Printf("A client with id %s and sender_ip %s has successfully disconnected.", conn.Id, conn.Socket.RemoteAddr().String())
			}
			manager.clientsMu.Unlock()

		case message := <-manager.Broadcast:
			manager.clientsMu.RLock()
			for conn := range manager.Clients {
				select {
				case conn.Send <- message:
					// Message sent successfully
				default:
					log.Printf("WARNING: Client %s's send channel blocked during broadcast. Signaling unregister.", conn.Id)
					select {
					case manager.Unregister <- conn:
						log.Printf("INFO: Client %s sent to unregister due to blocked broadcast channel.", conn.Id)
					default:
						log.Printf("WARNING: Failed to send client %s to unregister channel; channel full or already processing.", conn.Id)
					}
				}
			}
			manager.clientsMu.RUnlock()
		}
	}
}

func (manager *ClientManager) startEventWorkers(numWorkers int) {
	for i := range numWorkers {
		go func(workderID int) {
			for message := range manager.EventsChannel {
				var res []byte
				var err error
				res, err = json.Marshal(message.Event)

				if err != nil {
					log.Printf("ERROR: Failed to marshal event/notification for client delivery: %v", err)
					continue
				}

				manager.clientsMu.RLock()
				for conn := range manager.Clients {
					if slices.Contains(conn.Devices, message.Event.MachineID) {
						select {
						case conn.Send <- res:
						default:
							log.Printf("WARNING: Client %s's send channel blocked for event topic %s. Signaling unregister.", conn.Id, message.Event.MachineID)
							select {
							case manager.Unregister <- conn:
								log.Printf("INFO: Client %s sent to unregister due to blocked event channel.", conn.Id)
							default:
								log.Printf("WARNING: Failed to send client %s to unregister channel; channel full or already processing.", conn.Id)
							}
						}
						break
					}
				}
				manager.clientsMu.RUnlock()
				fmt.Printf("worker with id %+d done\n", workderID)
			}
		}(i)
	}
}

func (manager *ClientManager) Send(message []byte, ignore *Client) {
	manager.clientsMu.RLock()
	defer manager.clientsMu.RUnlock()
	for conn := range manager.Clients {
		if conn != ignore {
			select {
			case conn.Send <- message:
			default:
				log.Printf("WARNING: Client %s's send channel blocked during general broadcast. Skipping delivery.", conn.Id)
				select {
				case manager.Unregister <- conn:
					log.Printf("INFO: Client %s sent to unregister due to blocked broadcast channel.", conn.Id)
				default:
					log.Printf("WARNING: Failed to send client %s to unregister channel; channel full or already processing.", conn.Id)
				}
			}
		}
	}
}

func (c *Client) Read() {
	c.Socket.SetReadLimit(socketConfig.MaxMessageSize)
	c.Socket.SetReadDeadline(time.Now().UTC().Add(socketConfig.PongWait))
	c.Socket.SetPongHandler(func(string) error { c.Socket.SetReadDeadline(time.Now().UTC().Add(socketConfig.PongWait)); return nil })

	defer func() {
		Manager.Unregister <- c
		c.Socket.Close()
	}()

	for {
		_, message, err := c.Socket.ReadMessage()
		fmt.Println(err.Error(), "the frigging error")
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("ERROR: WebSocket read error for client %s: %v", c.Id, err)
			}
			break
		}

		jsonMessage, err := json.Marshal(&Message{Sender: c.Id, Content: string(message), ServerIP: LocalIp(), SenderIP: c.Socket.RemoteAddr().String()})
		if err != nil {
			log.Printf("ERROR: Failed to marshal client message for broadcast: %v", err)
			continue
		}
		Manager.Broadcast <- jsonMessage
	}
}

func (c *Client) Write() {
	ticker := time.NewTicker(socketConfig.PingPeriod)
	connectionLifetimeTimer := time.NewTimer(socketConfig.ConnectionDuration)

	defer func() {
		ticker.Stop()
		connectionLifetimeTimer.Stop()
		_ = c.Socket.Close()
		Manager.Unregister <- c
	}()

	for {
		select {
		case message, ok := <-c.Send:
			if !ok {
				_ = c.Socket.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			_ = c.Socket.SetWriteDeadline(time.Now().UTC().Add(socketConfig.WriteWait))
			if err := c.Socket.WriteMessage(websocket.TextMessage, message); err != nil {
				log.Printf("ERROR: Failed to send text message to client %s: %v", c.Id, err)
				return
			}

		case <-ticker.C:
			_ = c.Socket.SetWriteDeadline(time.Now().UTC().Add(socketConfig.WriteWait))
			if err := c.Socket.WriteMessage(websocket.PingMessage, nil); err != nil {
				log.Printf("ERROR: Failed to send ping to client %s: %v", c.Id, err)
				return
			}

		case <-connectionLifetimeTimer.C:
			log.Printf("INFO: Client %s (IP: %s) disconnected after %v of connection duration.",
				c.Id, c.Socket.RemoteAddr().String(), 30*time.Minute)
			_ = c.Socket.WriteMessage(websocket.CloseMessage, []byte{})
			return

		}
	}
}

func LocalIp() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		log.Printf("ERROR: Could not get network interfaces: %v", err)
		return "localhost"
	}
	for _, address := range addrs {
		if ipNet, ok := address.(*net.IPNet); ok && !ipNet.IP.IsLoopback() {
			if ipNet.IP.To4() != nil {
				return ipNet.IP.String()
			}
		}
	}
	return "localhost"
}
