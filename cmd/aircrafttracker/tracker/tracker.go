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
	"context"
	"log"
	"math"
	"time"
)

// LambertStLouis is the predefined airport configuration for STL
var LambertStLouis = Airport{
	ICAO:      "KSTL",
	IATA:      "STL",
	Name:      "St. Louis Lambert International Airport",
	City:      "St. Louis",
	Country:   "United States",
	Latitude:  38.7487,
	Longitude: -90.3700,
	Altitude:  188, // meters (618 feet)
}

// DefaultConfig returns the default tracker configuration for STL
func DefaultConfig() TrackerConfig {
	return TrackerConfig{
		Airport:          LambertStLouis,
		TrackingRadiusKm: 100, // Track aircraft within 100km of STL
		UpdateInterval:   10 * time.Second,
		MaxFlightHistory: 100,
	}
}

// Tracker manages aircraft tracking around an airport
type Tracker struct {
	config TrackerConfig
	client *OpenSkyClient
	state  *TrackingState
	log    *log.Logger
	ctx    context.Context
	cancel context.CancelFunc
}

// NewTracker creates a new aircraft tracker
func NewTracker(config TrackerConfig, client *OpenSkyClient, logger *log.Logger) *Tracker {
	ctx, cancel := context.WithCancel(context.Background())
	return &Tracker{
		config: config,
		client: client,
		state:  NewTrackingState(),
		log:    logger,
		ctx:    ctx,
		cancel: cancel,
	}
}

// Start begins the tracking loop
func (t *Tracker) Start() {
	t.log.Printf("Starting aircraft tracker for %s (%s)", t.config.Airport.Name, t.config.Airport.ICAO)
	t.log.Printf("Tracking radius: %.1f km", t.config.TrackingRadiusKm)
	t.log.Printf("Update interval: %v", t.config.UpdateInterval)

	go t.trackingLoop()
}

// Stop stops the tracking loop
func (t *Tracker) Stop() {
	t.cancel()
}

// State returns the current tracking state
func (t *Tracker) State() *TrackingState {
	return t.state
}

// Config returns the tracker configuration
func (t *Tracker) Config() TrackerConfig {
	return t.config
}

// trackingLoop continuously fetches and updates aircraft data
func (t *Tracker) trackingLoop() {
	ticker := time.NewTicker(t.config.UpdateInterval)
	defer ticker.Stop()

	// Initial fetch
	t.fetchAndUpdate()

	for {
		select {
		case <-t.ctx.Done():
			t.log.Println("Tracker stopped")
			return
		case <-ticker.C:
			t.fetchAndUpdate()
		}
	}
}

// fetchAndUpdate fetches aircraft data and updates the state
func (t *Tracker) fetchAndUpdate() {
	aircraft, err := t.client.GetAircraftAroundPoint(
		t.config.Airport.Latitude,
		t.config.Airport.Longitude,
		t.config.TrackingRadiusKm,
	)

	if err != nil {
		t.log.Printf("Error fetching aircraft data: %v", err)
		return
	}

	t.log.Printf("Fetched %d aircraft in tracking area", len(aircraft))
	t.updateState(aircraft)
}

// updateState updates the tracking state with new aircraft data
func (t *Tracker) updateState(aircraft []*Aircraft) {
	t.state.mu.Lock()
	defer t.state.mu.Unlock()

	now := time.Now()
	t.state.LastUpdate = now

	// Track which aircraft are still active
	activeICAO := make(map[string]bool)

	for _, a := range aircraft {
		activeICAO[a.ICAO24] = true

		// Calculate distance to airport
		a.DistanceToAirport = haversineDistance(
			t.config.Airport.Latitude, t.config.Airport.Longitude,
			a.Latitude, a.Longitude,
		)

		// Determine flight status
		a.FlightStatus = t.determineFlightStatus(a)

		// Check if we already have this aircraft
		existing, exists := t.state.Aircraft[a.ICAO24]
		if exists {
			// Update existing aircraft
			a.FirstSeen = existing.FirstSeen
			a.LastSeen = now

			// Check for arrival/departure events
			t.checkFlightEvents(existing, a)
		} else {
			// New aircraft
			a.FirstSeen = now
			a.LastSeen = now

			// Notify subscribers of new aircraft
			t.state.Notify(StateUpdate{
				Type:      "aircraft_added",
				Payload:   a,
				Timestamp: now,
			})
		}

		t.state.Aircraft[a.ICAO24] = a
	}

	// Remove aircraft that are no longer in the tracking area
	for icao, existing := range t.state.Aircraft {
		if !activeICAO[icao] {
			// Aircraft left tracking area
			if existing.FlightStatus == StatusDeparting {
				// Record as departed
				t.recordDeparture(existing)
			}

			t.state.Notify(StateUpdate{
				Type:      "aircraft_removed",
				Payload:   existing,
				Timestamp: now,
			})

			delete(t.state.Aircraft, icao)
		}
	}

	// Notify subscribers of full state update
	t.state.Notify(StateUpdate{
		Type:      "state_update",
		Payload:   len(t.state.Aircraft),
		Timestamp: now,
	})
}

// determineFlightStatus determines the flight status based on aircraft state
func (t *Tracker) determineFlightStatus(a *Aircraft) FlightStatus {
	// On ground at airport
	if a.OnGround && a.DistanceToAirport < 5 {
		return StatusOnGround
	}

	// Very close and descending = approaching
	if a.DistanceToAirport < 30 && a.VerticalRate < -1 {
		return StatusApproaching
	}

	// Close and climbing = departing
	if a.DistanceToAirport < 30 && a.VerticalRate > 1 {
		return StatusDeparting
	}

	// Low altitude nearby = likely approaching or departing
	if a.DistanceToAirport < 50 && a.BaroAltitude < 3000 {
		if a.VerticalRate < 0 {
			return StatusApproaching
		} else if a.VerticalRate > 0 {
			return StatusDeparting
		}
	}

	// High altitude just passing through
	if a.BaroAltitude > 8000 {
		return StatusOverflying
	}

	return StatusUnknown
}

// checkFlightEvents checks for arrival/departure events
func (t *Tracker) checkFlightEvents(old, new *Aircraft) {
	// Check for arrival
	if old.FlightStatus == StatusApproaching && new.OnGround && new.DistanceToAirport < 5 {
		new.FlightStatus = StatusArrived
		t.recordArrival(new)
	}

	// Check for departure (was on ground, now taking off)
	if old.OnGround && old.DistanceToAirport < 5 && !new.OnGround && new.VerticalRate > 2 {
		new.FlightStatus = StatusDeparting
	}
}

// recordArrival records an arrival event
func (t *Tracker) recordArrival(a *Aircraft) {
	event := &FlightEvent{
		Aircraft:  a,
		EventType: "arrival",
		Timestamp: time.Now(),
	}

	t.state.Arrivals = append([]*FlightEvent{event}, t.state.Arrivals...)
	if len(t.state.Arrivals) > t.config.MaxFlightHistory {
		t.state.Arrivals = t.state.Arrivals[:t.config.MaxFlightHistory]
	}

	t.log.Printf("ARRIVAL: %s (%s) from %s", a.Callsign, a.ICAO24, a.OriginCountry)

	t.state.Notify(StateUpdate{
		Type:      "arrival",
		Payload:   event,
		Timestamp: event.Timestamp,
	})
}

// recordDeparture records a departure event
func (t *Tracker) recordDeparture(a *Aircraft) {
	event := &FlightEvent{
		Aircraft:  a,
		EventType: "departure",
		Timestamp: time.Now(),
	}

	t.state.Departures = append([]*FlightEvent{event}, t.state.Departures...)
	if len(t.state.Departures) > t.config.MaxFlightHistory {
		t.state.Departures = t.state.Departures[:t.config.MaxFlightHistory]
	}

	t.log.Printf("DEPARTURE: %s (%s)", a.Callsign, a.ICAO24)

	t.state.Notify(StateUpdate{
		Type:      "departure",
		Payload:   event,
		Timestamp: event.Timestamp,
	})
}

// haversineDistance calculates the distance between two points on Earth in km
func haversineDistance(lat1, lon1, lat2, lon2 float64) float64 {
	const earthRadius = 6371 // km

	lat1Rad := lat1 * math.Pi / 180
	lat2Rad := lat2 * math.Pi / 180
	deltaLat := (lat2 - lat1) * math.Pi / 180
	deltaLon := (lon2 - lon1) * math.Pi / 180

	a := math.Sin(deltaLat/2)*math.Sin(deltaLat/2) +
		math.Cos(lat1Rad)*math.Cos(lat2Rad)*
			math.Sin(deltaLon/2)*math.Sin(deltaLon/2)
	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))

	return earthRadius * c
}

// GetStats returns current statistics
func (t *Tracker) GetStats() map[string]interface{} {
	t.state.mu.RLock()
	defer t.state.mu.RUnlock()

	stats := make(map[string]interface{})
	stats["total_aircraft"] = len(t.state.Aircraft)
	stats["total_arrivals"] = len(t.state.Arrivals)
	stats["total_departures"] = len(t.state.Departures)
	stats["last_update"] = t.state.LastUpdate

	// Count by status
	statusCounts := make(map[FlightStatus]int)
	for _, a := range t.state.Aircraft {
		statusCounts[a.FlightStatus]++
	}
	stats["by_status"] = statusCounts

	return stats
}
