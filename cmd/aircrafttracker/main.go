// Copyright 2024 The Matrix.org Foundation C.I.C.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/matrix-org/pinecone/cmd/aircrafttracker/tracker"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

type Server struct {
	tracker   *tracker.Tracker
	clients   map[*websocket.Conn]bool
	clientsMu sync.RWMutex
	log       *log.Logger
}

func main() {
	port := flag.Int("port", 8080, "HTTP server port")
	radius := flag.Float64("radius", 100, "Tracking radius in km")
	interval := flag.Duration("interval", 10*time.Second, "Update interval")
	username := flag.String("username", "", "OpenSky Network username (optional)")
	password := flag.String("password", "", "OpenSky Network password (optional)")
	flag.Parse()

	logger := log.New(os.Stdout, "\033[36m[AircraftTracker]\033[0m ", log.LstdFlags)

	// Create OpenSky client
	client := tracker.NewOpenSkyClient(*username, *password)

	// Create tracker config
	config := tracker.DefaultConfig()
	config.TrackingRadiusKm = *radius
	config.UpdateInterval = *interval

	// Create and start tracker
	t := tracker.NewTracker(config, client, logger)
	t.Start()

	// Create server
	server := &Server{
		tracker: t,
		clients: make(map[*websocket.Conn]bool),
		log:     logger,
	}

	// Subscribe to tracker updates
	go server.handleTrackerUpdates()

	// Set up HTTP routes
	http.HandleFunc("/", server.handleIndex)
	http.HandleFunc("/ws", server.handleWebSocket)
	http.HandleFunc("/api/aircraft", server.handleAPIAircraft)
	http.HandleFunc("/api/stats", server.handleAPIStats)
	http.HandleFunc("/api/arrivals", server.handleAPIArrivals)
	http.HandleFunc("/api/departures", server.handleAPIDepartures)
	http.Handle("/static/", http.StripPrefix("/static/", http.FileServer(http.Dir("./cmd/aircrafttracker/ui"))))

	addr := fmt.Sprintf(":%d", *port)
	logger.Printf("Starting web server at http://localhost%s", addr)
	logger.Printf("Tracking aircraft within %.0f km of %s (%s)",
		config.TrackingRadiusKm,
		config.Airport.Name,
		config.Airport.ICAO)

	if err := http.ListenAndServe(addr, nil); err != nil {
		logger.Fatalf("Server error: %v", err)
	}
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	http.ServeFile(w, r, "./cmd/aircrafttracker/ui/index.html")
}

func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		s.log.Printf("WebSocket upgrade error: %v", err)
		return
	}
	defer conn.Close()

	// Register client
	s.clientsMu.Lock()
	s.clients[conn] = true
	s.clientsMu.Unlock()

	s.log.Printf("New WebSocket client connected (%d total)", len(s.clients))

	// Send initial state
	s.sendInitialState(conn)

	// Keep connection alive and handle disconnection
	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			s.clientsMu.Lock()
			delete(s.clients, conn)
			s.clientsMu.Unlock()
			s.log.Printf("WebSocket client disconnected (%d remaining)", len(s.clients))
			break
		}
	}
}

func (s *Server) sendInitialState(conn *websocket.Conn) {
	state := s.tracker.State()

	msg := map[string]interface{}{
		"type":       "initial_state",
		"aircraft":   state.GetAircraft(),
		"arrivals":   state.GetArrivals(),
		"departures": state.GetDepartures(),
		"airport":    s.tracker.Config().Airport,
	}

	if err := conn.WriteJSON(msg); err != nil {
		s.log.Printf("Error sending initial state: %v", err)
	}
}

func (s *Server) handleTrackerUpdates() {
	ch := make(chan tracker.StateUpdate, 100)
	s.tracker.State().Subscribe(ch)

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case update := <-ch:
			s.broadcastUpdate(update)
		case <-ticker.C:
			// Send periodic full state update
			s.broadcastAircraftUpdate()
		}
	}
}

func (s *Server) broadcastUpdate(update tracker.StateUpdate) {
	msg := map[string]interface{}{
		"type":      update.Type,
		"payload":   update.Payload,
		"timestamp": update.Timestamp,
	}

	if update.Type == "arrival" || update.Type == "departure" {
		msg["event"] = update.Payload
	}

	s.broadcast(msg)
}

func (s *Server) broadcastAircraftUpdate() {
	msg := map[string]interface{}{
		"type":     "aircraft_update",
		"aircraft": s.tracker.State().GetAircraft(),
	}
	s.broadcast(msg)
}

func (s *Server) broadcast(msg interface{}) {
	s.clientsMu.RLock()
	defer s.clientsMu.RUnlock()

	for conn := range s.clients {
		if err := conn.WriteJSON(msg); err != nil {
			s.log.Printf("Error broadcasting to client: %v", err)
		}
	}
}

func (s *Server) handleAPIAircraft(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.tracker.State().GetAircraft())
}

func (s *Server) handleAPIStats(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.tracker.GetStats())
}

func (s *Server) handleAPIArrivals(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.tracker.State().GetArrivals())
}

func (s *Server) handleAPIDepartures(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.tracker.State().GetDepartures())
}
