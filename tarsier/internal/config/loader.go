package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"gopkg.in/yaml.v3"
)

// ResolveConfigPath resolves the configuration file path following the precedence:
// 1. Explicit CLI flag (-config)
// 2. TARSIER_CONFIG environment variable
// 3. /config/tarsier.yaml (if file exists)
// 4. ./tarsier.yaml (fallback default)
func ResolveConfigPath(cliFlag string) string {
	if cliFlag != "" {
		return cliFlag
	}

	if envPath := os.Getenv("TARSIER_CONFIG"); envPath != "" {
		return envPath
	}

	containerConfig := "/config/tarsier.yaml"
	if fi, err := os.Stat(containerConfig); err == nil && !fi.IsDir() {
		return containerConfig
	}

	return "./tarsier.yaml"
}

// LoadBytes parses raw YAML configuration bytes with ${VAR} expansion on string
// scalars, strict unknown field checking, defaults, and semantic validation.
func LoadBytes(raw []byte) (*Config, error) {
	// 1. Decode the first YAML document into a node tree so comments are never expanded.
	cfg := NewDefaultConfig()
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		if err == io.EOF {
			// Empty input, defaults are already applied
			return cfg, Validate(cfg)
		}
		return nil, fmt.Errorf("failed to parse yaml configuration: %w", err)
	}

	var extra yaml.Node
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("multiple YAML documents are not supported")
	}

	// 2. Expand environment variables in string scalar values only.
	if err := expandNode(&doc); err != nil {
		return nil, fmt.Errorf("failed to expand environment variables: %w", err)
	}
	if doc.Kind == 0 {
		return cfg, Validate(cfg)
	}

	// 3. Re-encode and decode with strict KnownFields(true) onto the pre-seeded defaults.
	expanded, err := yaml.Marshal(&doc)
	if err != nil {
		return nil, fmt.Errorf("failed to encode expanded yaml configuration: %w", err)
	}
	dec = yaml.NewDecoder(bytes.NewReader(expanded))
	dec.KnownFields(true)
	if err := dec.Decode(cfg); err != nil {
		return nil, fmt.Errorf("failed to parse yaml configuration: %w", err)
	}

	// 4. Validate
	if err := Validate(cfg); err != nil {
		return nil, fmt.Errorf("configuration validation failed: %w", err)
	}

	return cfg, nil
}

// expandNode recursively expands ${VAR} references in string scalar values.
func expandNode(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode && n.Tag == "!!str" && strings.Contains(n.Value, "$") {
		expanded, unset, err := expandEnvString(n.Value)
		if err != nil {
			return err
		}
		for _, name := range unset {
			log.Printf("config: warning: environment variable %q is unset and has no default", name)
		}
		n.Value = expanded
		if n.Style == 0 {
			// Plain scalars re-infer their YAML type, matching textual substitution.
			n.Tag = ""
		}
	}
	for _, child := range n.Content {
		if err := expandNode(child); err != nil {
			return err
		}
	}
	return nil
}

// Load reads a configuration file from the specified path, expands environment variables,
// decodes YAML with strict field checking, applies defaults, and validates the configuration.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file %q: %w", path, err)
	}
	return LoadBytes(data)
}

// ListenSIGHUP starts a goroutine that triggers the reload callback whenever a SIGHUP signal is received.
func ListenSIGHUP(reload func()) chan os.Signal {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGHUP)

	go func() {
		for range sigChan {
			if reload != nil {
				reload()
			}
		}
	}()

	return sigChan
}
