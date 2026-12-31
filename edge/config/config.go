// Package config handles environment-based configuration for the Lark proxy.
//
// # Overview
//
// All configuration is loaded from environment variables. This package provides
// a single Config struct that holds all settings, with sensible defaults where
// appropriate.
//
// # Key Configuration Areas
//
// Database:
//   - DATABASE_URL: Postgres connection string (required)
//
// TLS/Certificates:
//   - TLS_CERT_FILE, TLS_KEY_FILE: Static certificate files (for development)
//   - CERTMAGIC_ENABLED: Use Let's Encrypt for automatic certificates
//   - CERTMAGIC_DOMAINS: Domains to get certificates for (e.g., "*.larkdb.net")
//   - CLOUDFLARE_API_TOKEN: For DNS-01 challenge (required with CertMagic)
//
// Authentication:
//   - SERVER_SECRET: Shared secret for server-to-server auth
//
// Network:
//   - HTTPS_LISTEN_ADDR: Main port for WebSocket/REST (default: :443)
//   - WEBTRANSPORT_LISTEN_ADDR: Base UDP port for QUIC (default: :8444)
//   - WEBTRANSPORT_PORTS: Number of parallel UDP listeners (default: 1)
//
// Domains:
//   - LARKDB_DOMAIN: Client-facing domain (e.g., "larkdb.net")
//
// Timeouts:
//   - HEARTBEAT_TIMEOUT: Seconds before server is unhealthy (default: 30)
//   - DEATH_TIMEOUT: Seconds before server is marked offline (default: 60)
//
// Performance:
//   - BATCH_FLUSH_INTERVAL: Milliseconds between batch flushes (default: 1)
//   - BATCH_MAX_SIZE: Bytes before forced flush (default: 65536)
//
// Client outbox (per-connection buffer between the backend and a slow client):
//   - CLIENT_OUTBOX_MAX_BYTES: Bytes queued for one client before it is dropped (default: 256MB)
//   - CLIENT_PREROUTING_MAX_BYTES: Bytes held from one client until it is routed, before it is dropped (default: 64MB)
//   - CLIENT_OUTBOX_WARN_BYTES: Bytes queued for one client before a WARN is logged (default: 64MB)
//   - CLIENT_WRITE_DEADLINE: Base time allowed for one write to a client (default: 10s)
//   - CLIENT_WRITE_MIN_BYTES_PER_SEC: Drain rate below which a client is considered dead (default: 65536)
//
// # Local Mode
//
// When LOCAL_MODE=true, the proxy runs without TLS (plain HTTP) and uses an
// in-memory database instead of Postgres. This is useful for development.
package config

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	// Database
	DatabaseURL string

	// Server addresses
	HTTPSListenAddr        string // Main HTTPS port for WebSocket, REST API, and admin (default: 443)
	InternalListenAddr     string // Internal HTTP port for server-to-server traffic (default: :8080, empty to disable)
	WebTransportListenAddr string // Base port for WebTransport/QUIC (UDP, default: 8444)
	WebTransportPorts      int    // Number of parallel WebTransport listeners (default: 1)

	// TLS - Static certs (fallback if CertMagic not configured)
	TLSCertFile string
	TLSKeyFile  string

	// CertMagic - Automatic wildcard certs via Let's Encrypt
	CertMagicEnabled     bool     // Use CertMagic for automatic certs
	CertMagicEmail       string   // Email for Let's Encrypt account
	CertMagicDomains     []string // Domains to get certs for (e.g., "*.larkdb.net", "larkdb.net")
	CertMagicStoragePath string   // Where to store certs (default: ./certs)
	CertMagicStaging     bool     // Use Let's Encrypt staging environment (for testing)
	CertMagicResolvers   []string // Custom DNS resolvers for ACME validation (e.g., "8.8.8.8:53")
	CloudflareAPIToken   string   // Cloudflare API token for DNS-01 challenge

	// Authentication
	ServerSecret string // Shared secret for server-to-server auth

	// Backend configuration
	BackendAddrs []string // List of backend server addresses for direct connection

	// Coordinator settings
	CoordinatorAddr   string // Address of coordinator API (for routing lookups if not self)
	IsSelfCoordinator bool   // If true, this proxy handles coordinator duties

	// Domain settings
	LarkDBDomain string // e.g., "larkdb.net" for *.larkdb.net routing

	// Timeouts (in seconds)
	HeartbeatTimeout int // How long before a server is considered unhealthy (default: 30)
	DeathTimeout     int // How long before a server is marked offline (default: 60)

	// Performance
	BatchFlushInterval int // Milliseconds between batch flushes (default: 1)
	BatchMaxSize       int // Max bytes before forced flush (default: 65536)
	BatchMaxMessages   int // Max messages before forced flush (default: 100)

	// Client outbox. Each client connection has a queue between the backend
	// read loop (which serves every client on that backend connection and must
	// never block) and the client's own socket. The queue is bounded by bytes,
	// not messages: a message count says nothing about memory, and the Firebase
	// transport splits large responses into 16KB frames that would exhaust a
	// message cap during an ordinary initial sync.
	ClientOutboxMaxBytes  int64 // Bytes queued for one client before it is dropped (default: 256MB)
	ClientOutboxWarnBytes int64 // Bytes queued for one client before a WARN is logged (default: 64MB)

	// Bytes held from one client until it is connected to its server, before it
	// is dropped (default: 64MB). Nothing has been authorized at that point.
	ClientPreroutingMaxBytes int64

	// Client write deadline. A single write to a client is allowed
	// ClientWriteDeadline plus len(payload)/ClientWriteMinBytesPerSec, so a
	// client that is still draining (however slowly) is never dropped for
	// being slow, while a client that has stopped taking bytes is reaped
	// after the base deadline.
	ClientWriteDeadline       time.Duration // Base time allowed for one write (default: 10s)
	ClientWriteMinBytesPerSec int64         // Drain rate below which a client is considered dead (default: 65536)

	// Metrics aggregation
	MetricsFlushInterval time.Duration // How often the aggregator flushes database_metrics (default: 3m)

	// Backend connection settings
	ConnectionsPerCore int // Number of connections per server core (default: 2)

	// Admin API and dashboard
	AdminAPIEnabled bool // Enables /admin/* endpoints + embedded dashboard SPA

	// DisableTLS skips TLS termination on the main listener, so it serves
	// plain HTTP (and WebSocket as ws://). Required for local dev where
	// browsers exempt localhost from mixed-content rules. WebTransport is
	// disabled when this is on because QUIC requires TLS. LOCAL_MODE
	// implies DISABLE_TLS=true.
	DisableTLS bool

	// Debug
	Debug bool

	// PprofEnabled starts the net/http/pprof debug server (loopback only).
	// Off by default — pprof exposes heap dumps (which can contain secrets and
	// tenant data) and an on-demand CPU profiler, so it must never be public.
	PprofEnabled bool

	// Local development mode (bypasses database)
	LocalMode        bool   // If true, skip database and use local backend
	LocalBackendAddr string // Address of local backend (e.g., "localhost:7779")
	LocalProjectID   string // Project ID to use in local mode (default: "test-project")
	LocalPersistent  bool   // Local mode databases persist on the server instead of staying in memory
	LocalRules       string // Security rules JSON for the local project
}

func Load() (*Config, error) {
	cfg := &Config{
		// Defaults
		HTTPSListenAddr:        getEnv("HTTPS_LISTEN_ADDR", ":443"),
		InternalListenAddr:     getEnv("INTERNAL_LISTEN_ADDR", ":8080"),
		WebTransportListenAddr: getEnv("WT_LISTEN_ADDR", ":8444"),
		WebTransportPorts:      getEnvInt("WT_PORTS", 1),

		TLSCertFile: getEnv("TLS_CERT_FILE", "server.crt"),
		TLSKeyFile:  getEnv("TLS_KEY_FILE", "server.key"),

		// CertMagic
		CertMagicEnabled:     getEnvBool("CERTMAGIC_ENABLED", false),
		CertMagicEmail:       getEnv("CERTMAGIC_EMAIL", ""),
		CertMagicStoragePath: getEnv("CERTMAGIC_STORAGE", "./certs"),
		CertMagicStaging:     getEnvBool("CERTMAGIC_STAGING", false),

		LarkDBDomain: getEnv("LARKDB_DOMAIN", "larkdb.net"),

		HeartbeatTimeout: getEnvInt("HEARTBEAT_TIMEOUT", 30),
		DeathTimeout:     getEnvInt("DEATH_TIMEOUT", 60),

		BatchFlushInterval: getEnvInt("BATCH_FLUSH_INTERVAL", 1),
		BatchMaxSize:       getEnvInt("BATCH_MAX_SIZE", 65536),
		BatchMaxMessages:   getEnvInt("BATCH_MAX_MESSAGES", 100),

		MetricsFlushInterval: getEnvDuration("METRICS_FLUSH_INTERVAL", 3*time.Minute),

		ClientOutboxMaxBytes:      getEnvInt64("CLIENT_OUTBOX_MAX_BYTES", 256*1024*1024),
		ClientOutboxWarnBytes:     getEnvInt64("CLIENT_OUTBOX_WARN_BYTES", 64*1024*1024),
		ClientPreroutingMaxBytes:  getEnvInt64("CLIENT_PREROUTING_MAX_BYTES", 64*1024*1024),
		ClientWriteDeadline:       getEnvDuration("CLIENT_WRITE_DEADLINE", 10*time.Second),
		ClientWriteMinBytesPerSec: getEnvInt64("CLIENT_WRITE_MIN_BYTES_PER_SEC", 64*1024),

		ConnectionsPerCore: getEnvInt("CONNECTIONS_PER_CORE", 2),

		IsSelfCoordinator: getEnvBool("IS_COORDINATOR", true),
		AdminAPIEnabled:   getEnvBool("ADMIN_API_ENABLED", false),
		DisableTLS:        getEnvBool("DISABLE_TLS", false),
		Debug:             getEnvBool("DEBUG", false),
		PprofEnabled:      getEnvBool("PPROF_ENABLED", false),

		// Local development mode
		LocalMode:        getEnvBool("LOCAL_MODE", false),
		LocalBackendAddr: getEnv("LOCAL_BACKEND_ADDR", "localhost:7779"),
		LocalProjectID:   getEnv("LOCAL_PROJECT_ID", "test-project"),
		LocalPersistent:  getEnvBool("LOCAL_PERSISTENT", false),
		LocalRules:       getEnv("LOCAL_RULES", `{"rules":{".read":true,".write":true}}`),
	}

	// Required environment variables (DATABASE_URL optional in local mode)
	cfg.DatabaseURL = os.Getenv("DATABASE_URL")
	if cfg.DatabaseURL == "" && !cfg.LocalMode {
		return nil, fmt.Errorf("DATABASE_URL is required (or set LOCAL_MODE=true)")
	}

	cfg.ServerSecret = os.Getenv("SERVER_SECRET")
	if err := validateServerSecret(cfg.ServerSecret, cfg.LocalMode); err != nil {
		return nil, err
	}

	// LOCAL_MODE implies DISABLE_TLS; nothing in the LOCAL_MODE deploy
	// expects to terminate TLS.
	if cfg.LocalMode {
		cfg.DisableTLS = true

		// LOCAL_MODE bundles plaintext HTTP, hardcoded dev secrets, wide-open
		// rules, and the "owner" admin token — it must never face an untrusted
		// network. Refuse to bind a non-loopback interface unless explicitly
		// acknowledged. See security audit H-2.
		//
		// The ack exists because a container must bind all interfaces (":port")
		// for host port-mapping to work — 127.0.0.1 inside the container is
		// unreachable from the host. Dockerized LOCAL_MODE (e.g. the Firebase
		// SDK test stack) sets LOCAL_MODE_ALLOW_PUBLIC_BIND=true deliberately.
		if !getEnvBool("LOCAL_MODE_ALLOW_PUBLIC_BIND", false) && !isLoopbackListenAddr(cfg.HTTPSListenAddr) {
			return nil, fmt.Errorf("LOCAL_MODE refuses to bind %q: it is not a loopback address, and LOCAL_MODE enables open rules + hardcoded secrets + the \"owner\" admin token (do not expose it). Bind loopback (e.g. HTTPS_LISTEN_ADDR=127.0.0.1:8080), or set LOCAL_MODE_ALLOW_PUBLIC_BIND=true if this is an isolated container/dev host you trust", cfg.HTTPSListenAddr)
		}
	}

	// CertMagic domains, resolvers, and Cloudflare token
	if domains := os.Getenv("CERTMAGIC_DOMAINS"); domains != "" {
		cfg.CertMagicDomains = strings.Split(domains, ",")
	} else if cfg.CertMagicEnabled {
		// Default to wildcard + apex for LarkDB domain
		cfg.CertMagicDomains = []string{"*." + cfg.LarkDBDomain, cfg.LarkDBDomain}
	}
	if resolvers := os.Getenv("CERTMAGIC_RESOLVERS"); resolvers != "" {
		cfg.CertMagicResolvers = strings.Split(resolvers, ",")
	}
	cfg.CloudflareAPIToken = os.Getenv("CLOUDFLARE_API_TOKEN")

	// Backend addresses (comma-separated)
	if backends := os.Getenv("BACKEND_ADDRS"); backends != "" {
		cfg.BackendAddrs = strings.Split(backends, ",")
	}

	// Coordinator address (if not self)
	cfg.CoordinatorAddr = getEnv("COORDINATOR_ADDR", "")

	return cfg, nil
}

// defaultServerSecret is the placeholder shipped in docker-compose.yml and
// .env.example. It is published with the repo, so it must never authenticate a
// real edge↔server channel. See security audit H-1.
const defaultServerSecret = "dev-secret-change-me"

// minServerSecretLen is the minimum SERVER_SECRET length (in bytes) accepted
// outside LOCAL_MODE. `openssl rand -hex 32` produces 64 chars, well above this.
const minServerSecretLen = 32

// validateServerSecret refuses to boot with a missing, publicly-known, or
// too-weak shared secret. LOCAL_MODE (loopback-only dev) is exempt — its
// edge↔server channel isn't a trust boundary worth guarding.
func validateServerSecret(secret string, localMode bool) error {
	if localMode {
		return nil
	}
	switch {
	case secret == "":
		return fmt.Errorf("SERVER_SECRET is required: generate one with `openssl rand -hex 32` (or run `make up`, which does this automatically), or set LOCAL_MODE=true for local dev")
	case secret == defaultServerSecret:
		return fmt.Errorf("SERVER_SECRET is set to the publicly-known default %q: generate a real one with `openssl rand -hex 32` (or run `make up`, which does this automatically)", defaultServerSecret)
	case len(secret) < minServerSecretLen:
		return fmt.Errorf("SERVER_SECRET must be at least %d bytes (got %d): generate one with `openssl rand -hex 32`", minServerSecretLen, len(secret))
	}
	return nil
}

// isLoopbackListenAddr reports whether a "host:port" listen address binds only
// the loopback interface. It fails closed: an empty host (":8080" binds all
// interfaces), an unparseable address, or a non-localhost hostname all return
// false. Only an explicit loopback IP (127.0.0.0/8, ::1) or "localhost" passes.
func isLoopbackListenAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "" {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	if ip == nil {
		// A hostname other than localhost — can't guarantee it's loopback.
		return false
	}
	return ip.IsLoopback()
}

func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	if val := os.Getenv(key); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			return i
		}
	}
	return defaultVal
}

func getEnvInt64(key string, defaultVal int64) int64 {
	if val := os.Getenv(key); val != "" {
		if i, err := strconv.ParseInt(val, 10, 64); err == nil {
			return i
		}
	}
	return defaultVal
}

// getEnvDuration parses a Go duration string (e.g. "3m", "90s"). Falls back to
// defaultVal if unset or unparseable.
func getEnvDuration(key string, defaultVal time.Duration) time.Duration {
	if val := os.Getenv(key); val != "" {
		if d, err := time.ParseDuration(val); err == nil {
			return d
		}
	}
	return defaultVal
}

func getEnvBool(key string, defaultVal bool) bool {
	if val := os.Getenv(key); val != "" {
		return val == "1" || val == "true" || val == "yes"
	}
	return defaultVal
}
