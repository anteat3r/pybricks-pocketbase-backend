package main

import (
	"log"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/pocketbase/pocketbase"
	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/types"
)

// Message represents a broadcast message for a specific room
type Message struct {
	Room string
	Data []byte
}

// Hub maintains the set of active clients and broadcasts messages to the
// clients.
type Hub struct {
	// Registered clients.
	// map[RoomID]map[*Client]bool
	clients map[string]map[*Client]bool

	// Inbound messages from the clients.
	broadcast chan Message

	// Register requests from the clients.
	register chan *Client

	// Unregister requests from clients.
	unregister chan *Client

	mu sync.RWMutex
}

func newHub() *Hub {
	return &Hub{
		broadcast:  make(chan Message),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		clients:    make(map[string]map[*Client]bool),
	}
}

func (h *Hub) run() {
	for {
		select {
		case client := <-h.register:
			h.mu.Lock()
			if _, ok := h.clients[client.room]; !ok {
				h.clients[client.room] = make(map[*Client]bool)
			}
			h.clients[client.room][client] = true
			h.mu.Unlock()
			
		case client := <-h.unregister:
			h.mu.Lock()
			if clients, ok := h.clients[client.room]; ok {
				if _, ok := clients[client]; ok {
					delete(clients, client)
					close(client.send)
					if len(clients) == 0 {
						delete(h.clients, client.room)
					}
				}
			}
			h.mu.Unlock()
			
		case message := <-h.broadcast:
			h.mu.RLock()
			if clients, ok := h.clients[message.Room]; ok {
				for client := range clients {
					select {
					case client.send <- message.Data:
					default:
						close(client.send)
						delete(clients, client)
					}
				}
			}
			h.mu.RUnlock()
		}
	}
}

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true // Allow all origins for now
	},
}

// Client is a middleman between the websocket connection and the hub.
type Client struct {
	hub *Hub

	// The websocket connection.
	conn *websocket.Conn

	// Buffered channel of outbound messages.
	send chan []byte

	// User info
	id   string
	room string // Robot ID this client is connected to
}

func (c *Client) readPump() {
	defer func() {
		c.hub.unregister <- c
		c.conn.Close()
	}()
	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("error: %v", err)
			}
			break
		}
		// Broadcast message to the specific room
		c.hub.broadcast <- Message{Room: c.room, Data: message}
	}
}

func (c *Client) writePump() {
	defer func() {
		c.conn.Close()
	}()
	for {
		select {
		case message, ok := <-c.send:
			if !ok {
				// The hub closed the channel.
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			w, err := c.conn.NextWriter(websocket.TextMessage)
			if err != nil {
				return
			}
			w.Write(message)

			// Add queued chat messages to the current websocket message.
			n := len(c.send)
			for i := 0; i < n; i++ {
				w.Write(<-c.send)
			}

			if err := w.Close(); err != nil {
				return
			}
		}
	}
}

func main() {
	app := pocketbase.New()

	hub := newHub()
	go hub.run()

	// Create "robots" collection if it doesn't exist
	app.OnServe().BindFunc(func(e *core.ServeEvent) error {
		// Attempt to find the collection
		collection, _ := app.FindCollectionByNameOrId("robots")
		if collection == nil {
			log.Println("Creating 'robots' collection...")
			collection = core.NewAuthCollection("robots")
			
			// Set rules
			collection.ListRule = types.Pointer("")
			collection.ViewRule = types.Pointer("")
			collection.CreateRule = types.Pointer("")
			collection.UpdateRule = types.Pointer("id = @request.auth.id")
			collection.DeleteRule = types.Pointer("id = @request.auth.id")

			// Add fields
			collection.Fields.Add(&core.TextField{
				Name:     "name",
				Required: true,
			})

			if err := app.Save(collection); err != nil {
				log.Printf("Failed to create robots collection: %v", err)
				return err
			}
		}
		
		// Register custom route
		e.Router.GET("/api/robot-stream", func(evt *core.RequestEvent) error {
			// Authenticate
			authRecord := evt.Auth
			
			// If not authenticated via header, check token query parameter
			if authRecord == nil {
				token := evt.Request.URL.Query().Get("token")
				if token != "" {
					// Use the App interface's FindAuthRecordByToken
					record, err := app.FindAuthRecordByToken(token)
					if err == nil && record != nil {
						authRecord = record
					}
				}
			}

			// Strict authentication check
			if authRecord == nil {
				return apis.NewForbiddenError("Authentication required: Invalid or missing token", nil)
			}

			// Strict collection check
			if authRecord.Collection().Name != "robots" {
				return apis.NewForbiddenError("Only robots allowed", nil)
			}

			roomId := authRecord.Id

			conn, err := upgrader.Upgrade(evt.Response, evt.Request, nil)
			if err != nil {
				return err
			}

			client := &Client{hub: hub, conn: conn, send: make(chan []byte, 256), id: roomId, room: roomId}
			client.hub.register <- client

			go client.writePump()
			go client.readPump()

			return nil
		})

		return e.Next()
	})

	if err := app.Start(); err != nil {
		log.Fatal(err)
	}
}
