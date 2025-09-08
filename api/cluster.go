package api

import (
    "encoding/json"
    "fmt"
    "io/ioutil"
    "math/rand"
    "net"
    "time"
)

// ClusterConfig holds raft cluster parameters and server addresses.
type ClusterConfig struct {
    Interval   time.Duration
    MinTimeout time.Duration
    MaxTimeout time.Duration
    Quorum     int
    Servers    []*net.UDPAddr
}

// Timeout returns a randomized election timeout within [MinTimeout, MaxTimeout].
func (c ClusterConfig) Timeout() time.Duration {
    if c.MaxTimeout <= c.MinTimeout {
        return c.MinTimeout
    }
    d := c.MaxTimeout - c.MinTimeout
    // Use a local rand source to avoid global races in tests.
    r := rand.New(rand.NewSource(time.Now().UnixNano()))
    return c.MinTimeout + time.Duration(r.Int63n(int64(d)))
}

// ParseClusterConfig reads a JSON config from filename.
func ParseClusterConfig(filename string) (ClusterConfig, error) {
    b, err := ioutil.ReadFile(filename)
    if err != nil {
        return ClusterConfig{}, err
    }
    return ParseClusterConfigJSON(b)
}

// ParseClusterConfigJSON parses a JSON config from bytes.
// Expected JSON format:
// {
//   "Interval": "100ms",
//   "MinTimeout": "200ms",
//   "MaxTimeout": "400ms",
//   "Quorum": 2,
//   "Servers": ["host:port", ...]
// }
func ParseClusterConfigJSON(b []byte) (ClusterConfig, error) {
    var raw struct {
        Interval   string   `json:"Interval"`
        MinTimeout string   `json:"MinTimeout"`
        MaxTimeout string   `json:"MaxTimeout"`
        Quorum     int      `json:"Quorum"`
        Servers    []string `json:"Servers"`
    }
    if err := json.Unmarshal(b, &raw); err != nil {
        return ClusterConfig{}, err
    }

    interval, err := time.ParseDuration(raw.Interval)
    if err != nil {
        return ClusterConfig{}, fmt.Errorf("parse Interval: %w", err)
    }
    minT, err := time.ParseDuration(raw.MinTimeout)
    if err != nil {
        return ClusterConfig{}, fmt.Errorf("parse MinTimeout: %w", err)
    }
    maxT, err := time.ParseDuration(raw.MaxTimeout)
    if err != nil {
        return ClusterConfig{}, fmt.Errorf("parse MaxTimeout: %w", err)
    }

    var servers []*net.UDPAddr
    for _, s := range raw.Servers {
        addr, err := net.ResolveUDPAddr("udp", s)
        if err != nil {
            return ClusterConfig{}, fmt.Errorf("resolve server %q: %w", s, err)
        }
        servers = append(servers, addr)
    }

    return ClusterConfig{
        Interval:   interval,
        MinTimeout: minT,
        MaxTimeout: maxT,
        Quorum:     raw.Quorum,
        Servers:    servers,
    }, nil
}

