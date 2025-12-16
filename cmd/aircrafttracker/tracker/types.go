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

package tracker

import (
	"sync"
	"time"
)

// Aircraft represents a single aircraft with its current state
type Aircraft struct {
	ICAO24             string  `json:"icao24"`               // Unique ICAO 24-bit address
	Callsign           string  `json:"callsign"`             // Callsign of the aircraft
	OriginCountry      string  `json:"origin_country"`       // Country of origin
	Longitude          float64 `json:"longitude"`            // Longitude in degrees
	Latitude           float64 `json:"latitude"`             // Latitude in degrees
	BaroAltitude       float64 `json:"baro_altitude"`        // Barometric altitude in meters
	GeoAltitude        float64 `json:"geo_altitude"`         // Geometric altitude in meters
	Velocity           float64 `json:"velocity"`             // Ground speed in m/s
	TrueTrack          float64 `json:"true_track"`           // Heading in degrees clockwise from north
	VerticalRate       float64 `json:"vertical_rate"`        // Vertical rate in m/s
	OnGround           bool    `json:"on_ground"`            // Whether aircraft is on the ground
	Squawk             string  `json:"squawk"`               // Transponder squawk code
	LastContact        int64   `json:"last_contact"`         // Unix timestamp of last contact
	LastPositionUpdate int64   `json:"last_position_update"` // Unix timestamp of last position update

	// Tracking metadata
	FlightStatus      FlightStatus `json:"flight_status"`       // Current status relative to airport
	DistanceToAirport float64      `json:"distance_to_airport"` // Distance to airport in km
	FirstSeen         time.Time    `json:"first_seen"`          // When we first saw this aircraft
	LastSeen          time.Time    `json:"last_seen"`           // When we last saw this aircraft
}

// FlightStatus represents the status of a flight relative to the airport
type FlightStatus string

const (
	StatusUnknown     FlightStatus = "unknown"
	StatusApproaching FlightStatus = "approaching"
	StatusDeparting   FlightStatus = "departing"
	StatusOnGround    FlightStatus = "on_ground"
	StatusOverflying  FlightStatus = "overflying"
	StatusArrived     FlightStatus = "arrived"
	StatusDeparted    FlightStatus = "departed"
)

// Airport represents an airport with its location
type Airport struct {
	ICAO      string  `json:"icao"`      // ICAO code (e.g., KSTL)
	IATA      string  `json:"iata"`      // IATA code (e.g., STL)
	Name      string  `json:"name"`      // Full name
	City      string  `json:"city"`      // City
	Country   string  `json:"country"`   // Country
	Latitude  float64 `json:"latitude"`  // Latitude in degrees
	Longitude float64 `json:"longitude"` // Longitude in degrees
	Altitude  float64 `json:"altitude"`  // Altitude in meters
}

// TrackingState holds the current state of all tracked aircraft
type TrackingState struct {
	mu          sync.RWMutex
	Aircraft    map[string]*Aircraft `json:"aircraft"`    // Map of ICAO24 to Aircraft
	Arrivals    []*FlightEvent       `json:"arrivals"`    // Recent arrivals
	Departures  []*FlightEvent       `json:"departures"`  // Recent departures
	LastUpdate  time.Time            `json:"last_update"` // Last state update time
	subscribers []chan StateUpdate
}

// FlightEvent represents an arrival or departure event
type FlightEvent struct {
	Aircraft  *Aircraft `json:"aircraft"`
	EventType string    `json:"event_type"` // "arrival" or "departure"
	Timestamp time.Time `json:"timestamp"`
}

// StateUpdate represents an update to the tracking state
type StateUpdate struct {
	Type      string      `json:"type"`
	Payload   interface{} `json:"payload"`
	Timestamp time.Time   `json:"timestamp"`
}

// TrackerConfig holds configuration for the tracker
type TrackerConfig struct {
	Airport          Airport       `json:"airport"`
	TrackingRadiusKm float64       `json:"tracking_radius_km"` // Radius around airport to track
	UpdateInterval   time.Duration `json:"update_interval"`    // How often to fetch new data
	MaxFlightHistory int           `json:"max_flight_history"` // Max number of arrivals/departures to keep
}

// NewTrackingState creates a new TrackingState
func NewTrackingState() *TrackingState {
	return &TrackingState{
		Aircraft:    make(map[string]*Aircraft),
		Arrivals:    make([]*FlightEvent, 0),
		Departures:  make([]*FlightEvent, 0),
		subscribers: make([]chan StateUpdate, 0),
	}
}

// Subscribe adds a subscriber to state updates
func (s *TrackingState) Subscribe(ch chan StateUpdate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subscribers = append(s.subscribers, ch)
}

// Unsubscribe removes a subscriber
func (s *TrackingState) Unsubscribe(ch chan StateUpdate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, sub := range s.subscribers {
		if sub == ch {
			s.subscribers = append(s.subscribers[:i], s.subscribers[i+1:]...)
			break
		}
	}
}

// Notify sends an update to all subscribers
func (s *TrackingState) Notify(update StateUpdate) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, ch := range s.subscribers {
		select {
		case ch <- update:
		default:
			// Channel full, skip
		}
	}
}

// GetAircraft returns a copy of the current aircraft map
func (s *TrackingState) GetAircraft() map[string]*Aircraft {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make(map[string]*Aircraft, len(s.Aircraft))
	for k, v := range s.Aircraft {
		copy := *v
		result[k] = &copy
	}
	return result
}

// GetArrivals returns a copy of recent arrivals
func (s *TrackingState) GetArrivals() []*FlightEvent {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]*FlightEvent, len(s.Arrivals))
	copy(result, s.Arrivals)
	return result
}

// GetDepartures returns a copy of recent departures
func (s *TrackingState) GetDepartures() []*FlightEvent {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]*FlightEvent, len(s.Departures))
	copy(result, s.Departures)
	return result
}
