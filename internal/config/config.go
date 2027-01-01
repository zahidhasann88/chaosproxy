// Package config loads and validates the JSON config file.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"

	"github.com/zahidhasann88/chaosproxy/internal/fault"
)

type Config struct {
	// Admin is the loopback address of the admin API, or empty for none.
	Admin  string  `json:"admin,omitempty"`
	Routes []Route `json:"routes"`
}

// Route forwards every connection accepted on Listen to Upstream.
type Route struct {
	Name     string `json:"name"`
	Listen   string `json:"listen"`
	Upstream string `json:"upstream"`

	Faults []fault.Spec `json:"faults,omitempty"`
}

func Load(path string) (Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer f.Close()
	c, err := Parse(f)
	if err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

func Parse(r io.Reader) (Config, error) {
	var c Config
	dec := json.NewDecoder(r)
	// A misspelt key would otherwise silently mean "no fault injected", which
	// looks exactly like an app that copes well.
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return Config{}, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return Config{}, errors.New("unexpected data after the config object")
	}
	return c, c.validate()
}

func (c Config) validate() error {
	if len(c.Routes) == 0 {
		return errors.New("no routes defined")
	}
	seen := make(map[string]bool)
	for i, r := range c.Routes {
		if r.Name == "" {
			return fmt.Errorf("route %d: name is required", i)
		}
		if seen[r.Name] {
			return fmt.Errorf("route %q: duplicate name", r.Name)
		}
		seen[r.Name] = true
		if _, _, err := net.SplitHostPort(r.Listen); err != nil {
			return fmt.Errorf("route %q: listen: %w", r.Name, err)
		}
		if _, port, err := net.SplitHostPort(r.Upstream); err != nil {
			return fmt.Errorf("route %q: upstream: %w", r.Name, err)
		} else if port == "" || port == "0" {
			return fmt.Errorf("route %q: upstream: port is required", r.Name)
		}
		faults := make(map[string]bool)
		for _, f := range r.Faults {
			if err := f.Validate(); err != nil {
				return fmt.Errorf("route %q: %w", r.Name, err)
			}
			if faults[f.Name] {
				return fmt.Errorf("route %q: duplicate fault name %q", r.Name, f.Name)
			}
			faults[f.Name] = true
		}
	}
	return nil
}
