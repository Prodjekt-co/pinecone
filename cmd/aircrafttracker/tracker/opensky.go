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
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	openSkyBaseURL = "https://opensky-network.org/api"
)

// OpenSkyClient is a client for the OpenSky Network API
type OpenSkyClient struct {
	httpClient *http.Client
	username   string
	password   string
}

// OpenSkyResponse represents the response from the OpenSky API
type OpenSkyResponse struct {
	Time   int64           `json:"time"`
	States [][]interface{} `json:"states"`
}

// NewOpenSkyClient creates a new OpenSky API client
// Username and password are optional - without them, rate limits are more restrictive
func NewOpenSkyClient(username, password string) *OpenSkyClient {
	return &OpenSkyClient{
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
		username: username,
		password: password,
	}
}

// GetAircraftInBoundingBox fetches all aircraft within a bounding box
// lamin, lamax: latitude bounds (degrees)
// lomin, lomax: longitude bounds (degrees)
func (c *OpenSkyClient) GetAircraftInBoundingBox(lamin, lamax, lomin, lomax float64) ([]*Aircraft, error) {
	url := fmt.Sprintf("%s/states/all?lamin=%.4f&lamax=%.4f&lomin=%.4f&lomax=%.4f",
		openSkyBaseURL, lamin, lamax, lomin, lomax)

	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	// Add basic auth if credentials provided
	if c.username != "" && c.password != "" {
		req.SetBasicAuth(c.username, c.password)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch aircraft data: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("API returned status %d: %s", resp.StatusCode, string(body))
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}

	var response OpenSkyResponse
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, fmt.Errorf("failed to parse response: %w", err)
	}

	return c.parseStates(response.States), nil
}

// GetAircraftAroundPoint fetches all aircraft within a radius of a point
func (c *OpenSkyClient) GetAircraftAroundPoint(lat, lon, radiusKm float64) ([]*Aircraft, error) {
	// Convert radius to approximate bounding box
	// 1 degree latitude ≈ 111 km
	// 1 degree longitude ≈ 111 km * cos(latitude)
	latDelta := radiusKm / 111.0
	lonDelta := radiusKm / (111.0 * cosine(lat*degToRad))

	return c.GetAircraftInBoundingBox(
		lat-latDelta, lat+latDelta,
		lon-lonDelta, lon+lonDelta,
	)
}

// parseStates converts the OpenSky state vectors to Aircraft structs
func (c *OpenSkyClient) parseStates(states [][]interface{}) []*Aircraft {
	aircraft := make([]*Aircraft, 0, len(states))

	for _, state := range states {
		if len(state) < 17 {
			continue
		}

		a := &Aircraft{
			FirstSeen: time.Now(),
			LastSeen:  time.Now(),
		}

		// Parse ICAO24 (index 0)
		if v, ok := state[0].(string); ok {
			a.ICAO24 = v
		}

		// Parse callsign (index 1)
		if v, ok := state[1].(string); ok {
			a.Callsign = strings.TrimSpace(v)
		}

		// Parse origin country (index 2)
		if v, ok := state[2].(string); ok {
			a.OriginCountry = v
		}

		// Parse last position update (index 3)
		if v, ok := state[3].(float64); ok {
			a.LastPositionUpdate = int64(v)
		}

		// Parse last contact (index 4)
		if v, ok := state[4].(float64); ok {
			a.LastContact = int64(v)
		}

		// Parse longitude (index 5)
		if v, ok := state[5].(float64); ok {
			a.Longitude = v
		}

		// Parse latitude (index 6)
		if v, ok := state[6].(float64); ok {
			a.Latitude = v
		}

		// Parse baro altitude (index 7)
		if v, ok := state[7].(float64); ok {
			a.BaroAltitude = v
		}

		// Parse on ground (index 8)
		if v, ok := state[8].(bool); ok {
			a.OnGround = v
		}

		// Parse velocity (index 9)
		if v, ok := state[9].(float64); ok {
			a.Velocity = v
		}

		// Parse true track (index 10)
		if v, ok := state[10].(float64); ok {
			a.TrueTrack = v
		}

		// Parse vertical rate (index 11)
		if v, ok := state[11].(float64); ok {
			a.VerticalRate = v
		}

		// Parse geo altitude (index 13)
		if len(state) > 13 {
			if v, ok := state[13].(float64); ok {
				a.GeoAltitude = v
			}
		}

		// Parse squawk (index 14)
		if len(state) > 14 {
			if v, ok := state[14].(string); ok {
				a.Squawk = v
			}
		}

		// Only include aircraft with valid position
		if a.Latitude != 0 && a.Longitude != 0 {
			aircraft = append(aircraft, a)
		}
	}

	return aircraft
}

// Math helpers
const (
	degToRad = 0.017453292519943295 // pi / 180
	radToDeg = 57.29577951308232    // 180 / pi
)

func cosine(x float64) float64 {
	// Taylor series approximation for cosine
	x2 := x * x
	return 1 - x2/2 + x2*x2/24 - x2*x2*x2/720
}
