// Package config loads, defaults and validates the proxy configuration.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"time"
)

// DefaultDialTimeout applies when a listener leaves dial_timeout unset.
const DefaultDialTimeout = 3 * time.Second

// Config is the top-level configuration file.
type Config struct {
	Listeners []Listener `json:"listeners"`
}

// Listener describes one listening address and where its traffic goes.
type Listener struct {
	// Name labels logs and metrics. Defaults to Listen.
	Name string `json:"name"`
	// Listen is the address clients connect to, e.g. ":4500".
	Listen string `json:"listen"`
	// Primaries serve the client: bytes flow both ways and their replies
	// reach the client. Sessions rotate across them round-robin and fail
	// over to the next one when a dial fails.
	Primaries []string `json:"primaries"`
	// Shadows receive a copy of every byte the client sends. Their replies
	// are discarded, and a slow or dead shadow never affects the client.
	Shadows []string `json:"shadows"`

	// DialTimeout bounds each connection attempt to a primary or shadow.
	DialTimeout Duration `json:"dial_timeout"`
}

// Duration is a time.Duration written in JSON as a string such as "5s".
type Duration time.Duration

// UnmarshalJSON parses strings accepted by time.ParseDuration.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string such as \"5s\", got %s", b)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	if v < 0 {
		return fmt.Errorf("duration %q must not be negative", s)
	}
	*d = Duration(v)
	return nil
}

// MarshalJSON writes the duration in the same string form it is read in.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// Load reads, defaults and validates the config file at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

// Parse decodes a JSON config, applies defaults and validates it. Unknown
// fields are rejected so a typo cannot silently drop a setting.
func Parse(data []byte) (*Config, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()

	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	for i := range cfg.Listeners {
		cfg.Listeners[i] = cfg.Listeners[i].WithDefaults()
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// WithDefaults returns a copy of l with unset fields filled in.
func (l Listener) WithDefaults() Listener {
	if l.Name == "" {
		l.Name = l.Listen
	}
	if l.DialTimeout == 0 {
		l.DialTimeout = Duration(DefaultDialTimeout)
	}
	return l
}

// Validate reports every problem in the config at once.
func (c *Config) Validate() error {
	if len(c.Listeners) == 0 {
		return errors.New("config: at least one listener is required")
	}

	var errs []error
	names := make(map[string]bool)
	listens := make(map[string]bool)
	for i, l := range c.Listeners {
		if err := l.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("listeners[%d]: %w", i, err))
		}
		if names[l.Name] {
			errs = append(errs, fmt.Errorf("listeners[%d]: duplicate name %q", i, l.Name))
		}
		if listens[l.Listen] {
			errs = append(errs, fmt.Errorf("listeners[%d]: duplicate listen address %q", i, l.Listen))
		}
		names[l.Name], listens[l.Listen] = true, true
	}
	return errors.Join(errs...)
}

// Validate checks one listener. Apply WithDefaults first.
func (l Listener) Validate() error {
	var errs []error
	if err := checkAddr(l.Listen, true); err != nil {
		errs = append(errs, fmt.Errorf("listen: %w", err))
	}
	if len(l.Primaries) == 0 {
		errs = append(errs, errors.New("at least one primary is required"))
	}
	for _, addr := range l.Primaries {
		if err := checkAddr(addr, false); err != nil {
			errs = append(errs, fmt.Errorf("primary: %w", err))
		}
	}
	for _, addr := range l.Shadows {
		if err := checkAddr(addr, false); err != nil {
			errs = append(errs, fmt.Errorf("shadow: %w", err))
		}
	}
	return errors.Join(errs...)
}

// checkAddr validates host:port. A listen address may omit the host and use
// port 0; an upstream address needs both a host and a real port.
func checkAddr(addr string, listen bool) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 0 || p > 65535 || (!listen && p == 0) {
		return fmt.Errorf("address %q: invalid port", addr)
	}
	if !listen && host == "" {
		return fmt.Errorf("address %q: missing host", addr)
	}
	return nil
}
