// Command incident-mcp is an MCP server that lets an AI agent read production
// systems during an incident, and nothing more.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/audit"
	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/kafka"
	"github.com/ianfoxdev/incident-mcp/internal/loki"
	"github.com/ianfoxdev/incident-mcp/internal/mask"
	"github.com/ianfoxdev/incident-mcp/internal/mongodb"
	"github.com/ianfoxdev/incident-mcp/internal/postgres"
	"github.com/ianfoxdev/incident-mcp/internal/server"
	"github.com/ianfoxdev/incident-mcp/internal/tempo"
)

// version is set at build time with -ldflags "-X main.version=v0.2.0".
var version = "dev"

const usage = `incident-mcp: read-only MCP server for incident triage

Usage:
  incident-mcp serve [-config FILE]   serve MCP over stdio
  incident-mcp serve -http [-config FILE]
                                      serve MCP at http://LISTEN/mcp to clients with a
                                      token from the config, and /healthz
  incident-mcp check [-config FILE]   load the config, run the start checks, print what passed
  incident-mcp healthcheck [-url URL]
                                      exit 0 when URL answers 200, for container health
                                      checks (default http://127.0.0.1:8080/healthz)
  incident-mcp version

FILE defaults to $INCIDENT_MCP_CONFIG. Without a file the server starts with no
sources and the default limits.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	switch args[0] {
	case "version":
		fmt.Fprintln(stdout, version)
		return 0
	case "healthcheck":
		return healthcheck(ctx, args[1:], stderr)
	case "serve", "check":
	default:
		fmt.Fprint(stderr, usage)
		return 2
	}

	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	path := fs.String("config", os.Getenv("INCIDENT_MCP_CONFIG"), "configuration file")
	overHTTP := fs.Bool("http", false, "serve MCP over HTTP with bearer tokens instead of stdio")
	if fs.Parse(args[1:]) != nil || fs.NArg() != 0 {
		return 2
	}
	cfg := &config.Config{Limits: config.Defaults}
	if *path != "" {
		var err error
		if cfg, err = config.Load(*path); err != nil {
			fmt.Fprintln(stderr, "incident-mcp:", err)
			return 1
		}
	}
	masker, err := mask.New(cfg.Masking)
	if err != nil {
		fmt.Fprintln(stderr, "incident-mcp:", err)
		return 1
	}
	// A source that fails its checks stops the start, see
	// docs/adr/0001-read-only-is-checked-not-configured.md.
	var sources []server.Source
	var dbs []*postgres.DB
	var named []*postgres.Named
	defer func() {
		for _, d := range dbs {
			d.Close()
		}
	}()
	for _, p := range cfg.Postgres {
		d, err := postgres.Open(ctx, p.Name, p.URL)
		if err != nil {
			fmt.Fprintln(stderr, "incident-mcp:", err)
			return 1
		}
		dbs = append(dbs, d)
		queries, err := d.Prepare(ctx, p.Queries, p.MaxScanRows)
		if err != nil {
			fmt.Fprintln(stderr, "incident-mcp:", err)
			return 1
		}
		named = append(named, queries...)
		checks, notes := d.Checks(), d.Notes()
		if len(queries) > 0 {
			checks = append(checks, fmt.Sprintf("%d named queries only read and take the declared params; none reads a table over %d rows whole without allow_scan", len(queries), p.MaxScanRows))
		}
		for _, q := range queries {
			if len(q.Scans) > 0 && q.AllowScan != "" {
				notes = append(notes, fmt.Sprintf("%s reads %s whole, allowed: %s", q.Name, strings.Join(q.Scans, ", "), q.AllowScan))
			}
		}
		sources = append(sources, server.Source{Name: d.Name, Kind: "postgres", Checks: checks, Notes: notes})
	}
	var clusters []*kafka.Cluster
	defer func() {
		for _, c := range clusters {
			c.Close()
		}
	}()
	for _, k := range cfg.Kafka {
		c, err := kafka.Open(ctx, k)
		if err != nil {
			fmt.Fprintln(stderr, "incident-mcp:", err)
			return 1
		}
		clusters = append(clusters, c)
		sources = append(sources, server.Source{Name: c.Name, Kind: "kafka", Checks: c.Checks(), Notes: c.Notes()})
	}
	var mongos []*mongodb.Deployment
	var mongoNamed []*mongodb.Named
	defer func() {
		for _, m := range mongos {
			m.Close()
		}
	}()
	for _, m := range cfg.MongoDB {
		d, err := mongodb.Open(ctx, m)
		if err != nil {
			fmt.Fprintln(stderr, "incident-mcp:", err)
			return 1
		}
		mongos = append(mongos, d)
		queries, err := d.Prepare(ctx, m.Queries, m.MaxScanDocs)
		if err != nil {
			fmt.Fprintln(stderr, "incident-mcp:", err)
			return 1
		}
		mongoNamed = append(mongoNamed, queries...)
		checks, notes := d.Checks(), d.Notes()
		if len(queries) > 0 {
			checks = append(checks, fmt.Sprintf("%d named queries use no stage that writes or runs JavaScript; none reads a collection over %d documents whole without allow_scan", len(queries), m.MaxScanDocs))
		}
		for _, q := range queries {
			if len(q.Scans) > 0 && q.AllowScan != "" {
				notes = append(notes, fmt.Sprintf("%s reads %s whole, allowed: %s", q.Name, strings.Join(q.Scans, ", "), q.AllowScan))
			}
		}
		sources = append(sources, server.Source{Name: d.Name, Kind: "mongodb", Checks: checks, Notes: notes})
	}
	var logs []*loki.Store
	for _, l := range cfg.Loki {
		s, err := loki.Open(ctx, l)
		if err != nil {
			fmt.Fprintln(stderr, "incident-mcp:", err)
			return 1
		}
		logs = append(logs, s)
		sources = append(sources, server.Source{Name: s.Name, Kind: "loki", Checks: s.Checks()})
	}
	var traces []*tempo.Store
	for _, h := range cfg.Tempo {
		s, err := tempo.Open(ctx, h)
		if err != nil {
			fmt.Fprintln(stderr, "incident-mcp:", err)
			return 1
		}
		traces = append(traces, s)
		sources = append(sources, server.Source{Name: s.Name, Kind: "tempo", Checks: s.Checks()})
	}

	if total := len(named) + len(mongoNamed); total > config.MaxQueries && len(sources) > 0 {
		sources[0].Notes = append(sources[0].Notes, fmt.Sprintf("%d named queries: past %d an agent picks the right tool less often", total, config.MaxQueries))
	}

	if args[0] == "check" {
		printChecks(stdout, sources)
		return 0
	}

	log, err := audit.Open(cfg.Audit.File)
	if err != nil {
		fmt.Fprintln(stderr, "incident-mcp:", err)
		return 1
	}
	defer func() { _ = log.Close() }()
	s := server.New(version, cfg.Limits, log, masker, sources)
	postgres.Register(s, dbs)
	postgres.RegisterNamed(s, named)
	kafka.Register(s, clusters)
	mongodb.Register(s, mongos)
	mongodb.RegisterNamed(s, mongoNamed)
	loki.Register(s, logs)
	tempo.Register(s, traces)
	if *overHTTP {
		if err := serveHTTP(ctx, s, cfg.HTTPServer, log, stderr); err != nil {
			fmt.Fprintln(stderr, "incident-mcp:", err)
			return 1
		}
		return 0
	}
	// Over stdio, stdout carries the protocol: nothing else may be written to it.
	if err := s.MCP().Run(ctx, &mcp.StdioTransport{}); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(stderr, "incident-mcp:", err)
		return 1
	}
	return 0
}

func printChecks(w io.Writer, sources []server.Source) {
	if len(sources) == 0 {
		fmt.Fprintln(w, "no sources configured")
		return
	}
	for _, s := range sources {
		fmt.Fprintf(w, "%s (%s)\n", s.Name, s.Kind)
		for _, c := range s.Checks {
			fmt.Fprintf(w, "  ok    %s\n", c)
		}
		for _, n := range s.Notes {
			fmt.Fprintf(w, "  note  %s\n", n)
		}
	}
}
