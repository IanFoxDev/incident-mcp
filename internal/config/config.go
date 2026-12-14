// Package config reads the YAML file that says which systems incident-mcp may read
// and how much of them it may return.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"time"

	"go.yaml.in/yaml/v3"
)

// Config is the whole configuration file.
type Config struct {
	Audit  Audit  `yaml:"audit"`
	Limits Limits `yaml:"limits"`
}

// Audit says where the log of tool calls goes.
type Audit struct {
	// File is appended to, one JSON object per line. Empty means stderr, which an
	// MCP client over stdio keeps in its server log.
	File string `yaml:"file"`
}

// Limits bound what one tool call may cost the systems it reads and the agent's
// context.
type Limits struct {
	// Rows is the most rows, messages or log lines one tool returns.
	Rows int `yaml:"rows"`
	// Bytes is the most bytes of JSON one tool returns.
	Bytes int `yaml:"bytes"`
	// Timeout is how long one tool call may take, including its queries.
	Timeout Duration `yaml:"timeout"`
}

// Defaults are used for every limit the file leaves out.
var Defaults = Limits{Rows: 50, Bytes: 32 << 10, Timeout: Duration(10 * time.Second)}

// Duration is a time.Duration written as "10s" or "2m" in YAML.
type Duration time.Duration

// UnmarshalYAML parses a duration such as "10s".
func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	v, err := time.ParseDuration(n.Value)
	if err != nil {
		return fmt.Errorf("line %d: %q is not a duration such as 10s", n.Line, n.Value)
	}
	*d = Duration(v)
	return nil
}

// Load reads and checks the configuration file at path.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c, err := Parse(raw, os.LookupEnv)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

var variable = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// Parse reads a configuration from YAML. ${NAME} is replaced with the environment
// variable NAME, so passwords stay out of the file; an unset variable is an error,
// not an empty string in the middle of a connection URL.
func Parse(raw []byte, lookup func(string) (string, bool)) (*Config, error) {
	var missing []string
	raw = variable.ReplaceAllFunc(raw, func(m []byte) []byte {
		name := string(variable.FindSubmatch(m)[1])
		v, ok := lookup(name)
		if !ok {
			missing = append(missing, name)
		}
		return []byte(v)
	})
	if len(missing) > 0 {
		return nil, fmt.Errorf("environment variables not set: %v", missing)
	}

	c := &Config{}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(c); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if c.Limits.Rows == 0 {
		c.Limits.Rows = Defaults.Rows
	}
	if c.Limits.Bytes == 0 {
		c.Limits.Bytes = Defaults.Bytes
	}
	if c.Limits.Timeout == 0 {
		c.Limits.Timeout = Defaults.Timeout
	}
	if c.Limits.Rows < 0 || c.Limits.Bytes < 0 || c.Limits.Timeout < 0 {
		return nil, errors.New("limits must not be negative")
	}
	return c, nil
}
