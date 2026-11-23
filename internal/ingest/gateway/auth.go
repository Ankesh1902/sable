// Package gateway is the ingest front end: the only ingest component that faces
// forwarders directly.
//
// Its job is admission, not storage (architecture §11: the gateway must never
// write buckets or make retention decisions). A batch arrives, is authenticated
// against a per-forwarder credential, checked against the tenant's index
// allowlist, rate limited, decompressed, then routed to the indexer that owns
// the target shard. Everything it rejects, it rejects with a code the forwarder
// can act on: permanent errors halt retrying, transient ones provoke a retry
// with backoff, and overload asks for a specific wait.
package gateway

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Auth failures. Each maps to a distinct gRPC status so the forwarder can tell
// "fix your config" from "try again".
var (
	// ErrUnauthenticated means no credential, or one that does not verify.
	ErrUnauthenticated = errors.New("gateway: unauthenticated")
	// ErrPermissionDenied means the credential is valid but not allowed to do
	// this: a foreign index, a revoked forwarder, a tenant mismatch.
	ErrPermissionDenied = errors.New("gateway: permission denied")
	// ErrRateLimited means the tenant or forwarder exhausted its budget.
	ErrRateLimited = errors.New("gateway: rate limited")
	// ErrShuttingDown means the gateway is draining; forwarders should retry
	// another instance.
	ErrShuttingDown = errors.New("gateway: shutting down")
	// ErrNoRoute means no indexer owns the shard for this index.
	ErrNoRoute = errors.New("gateway: no route to shard")
	// ErrTenantBlocked means the cluster is read-only-degraded (etcd quorum
	// loss) and ingestion is deliberately paused.
	ErrTenantBlocked = errors.New("gateway: ingestion paused for tenant")
)

// Principal is an authenticated forwarder as the gateway understands it. It is
// produced by Authenticator and carried through routing.
type Principal struct {
	// ForwarderID is the stable identity of the forwarder (its GUID).
	ForwarderID string
	// TenantID is the tenant the credential is bound to. Every request is
	// scoped by it; a batch can never name a different tenant.
	TenantID string
	// Indexes is the allowlist. An empty list means "no indexes", not "all":
	// fail-closed is the only safe default for an allowlist.
	Indexes []string
	// RateLimit is the per-forwarder events/second budget. Zero falls back to
	// the tenant budget only.
	RateLimit float64
}

// Allows reports whether the principal may write to index.
func (p Principal) Allows(index string) bool {
	for _, i := range p.Indexes {
		if i == index || i == "*" {
			return true
		}
	}
	return false
}

// Authenticator resolves a forwarder token to a Principal.
//
// Tokens are compared by hashing both sides and using a constant-time compare,
// because a byte-by-byte compare over a shared secret leaks its prefix through
// timing. The store holds only hashes (architecture §10: "tokens are hashed at
// rest"), so the Authenticator never sees a stored plaintext token.
type Authenticator interface {
	// Authenticate looks up the token's hash and returns the principal.
	// Implementations must return ErrUnauthenticated for an unknown token and
	// ErrPermissionDenied for a known-but-revoked forwarder.
	Authenticate(ctx context.Context, token string) (Principal, error)
}

// Token is one forwarder credential as the store holds it.
type Token struct {
	// ForwarderID and TenantID identify the credential.
	ForwarderID string
	TenantID    string
	// SHA256Hex is the hash of the token, hex encoded. The plaintext is never
	// stored.
	SHA256Hex string
	// Indexes is the allowlist.
	Indexes []string
	// RateLimit is the per-forwarder budget in events/second.
	RateLimit float64
	// Revoked, when nonzero, is when the credential stopped being valid.
	RevokedAt time.Time
}

// HashToken returns the value stored in Token.SHA256Hex.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// MemoryAuthenticator is an in-memory Authenticator. It is the reference
// implementation and what tests and the single-node demo use; the production
// one reads the same shape from PostgreSQL and watches the etcd revocation list.
type MemoryAuthenticator struct {
	mu     sync.RWMutex
	byHash map[string]Token
	now    func() time.Time
}

// NewMemoryAuthenticator builds an empty authenticator.
func NewMemoryAuthenticator() *MemoryAuthenticator {
	return &MemoryAuthenticator{byHash: make(map[string]Token), now: time.Now}
}

// Add registers a credential. The plaintext token is hashed here so a caller
// cannot accidentally store it.
func (m *MemoryAuthenticator) Add(token string, t Token) error {
	if token == "" {
		return fmt.Errorf("gateway: empty token")
	}
	if t.ForwarderID == "" || t.TenantID == "" {
		return fmt.Errorf("gateway: token needs ForwarderID and TenantID")
	}
	h := HashToken(token)
	t.SHA256Hex = h
	m.mu.Lock()
	defer m.mu.Unlock()
	m.byHash[h] = t
	return nil
}

// Revoke marks a credential invalid as of now.
func (m *MemoryAuthenticator) Revoke(token string) {
	h := HashToken(token)
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.byHash[h]
	if !ok {
		return
	}
	t.RevokedAt = m.now()
	m.byHash[h] = t
}

// Authenticate implements Authenticator.
func (m *MemoryAuthenticator) Authenticate(_ context.Context, token string) (Principal, error) {
	if token == "" {
		return Principal{}, fmt.Errorf("%w: empty token", ErrUnauthenticated)
	}
	// Hash then constant-time compare covers the mismatch case; the map lookup
	// on the hash itself is fine because a hash reveals nothing about the
	// token's prefix.
	h := HashToken(token)
	m.mu.RLock()
	t, ok := m.byHash[h]
	m.mu.RUnlock()
	if !ok {
		// Still spend a comparison so an unknown and a wrong token take the
		// same path.
		var zero [32]byte
		got, _ := hex.DecodeString(h)
		subtle.ConstantTimeCompare(got, zero[:])
		return Principal{}, ErrUnauthenticated
	}
	if !t.RevokedAt.IsZero() && !m.now().Before(t.RevokedAt) {
		return Principal{}, fmt.Errorf("%w: forwarder %s revoked", ErrPermissionDenied, t.ForwarderID)
	}
	return Principal{
		ForwarderID: t.ForwarderID,
		TenantID:    t.TenantID,
		Indexes:     append([]string(nil), t.Indexes...),
		RateLimit:   t.RateLimit,
	}, nil
}

// Authorize checks that p may write index. It is separate from Authenticate so
// the check is impossible to forget: the server calls both, and the index is
// known only after the frame is decoded.
func Authorize(p Principal, index string) error {
	if index == "" {
		return fmt.Errorf("%w: empty index", ErrPermissionDenied)
	}
	if strings.HasPrefix(index, "_") {
		// Internal indexes are never covered by a wildcard. A "*" allowlist is
		// how an operator grants "all customer data", not "all platform
		// telemetry"; letting it reach _internal would let one tenant forge
		// another's ingest and auth events. The check must come before
		// p.Allows, because Allows short-circuits on "*".
		for _, i := range p.Indexes {
			if i == index {
				return nil
			}
		}
		return fmt.Errorf("%w: %s may not write internal index %q without an explicit grant",
			ErrPermissionDenied, p.ForwarderID, index)
	}
	if !p.Allows(index) {
		return fmt.Errorf("%w: %s is not allowed to write index %q", ErrPermissionDenied, p.ForwarderID, index)
	}
	return nil
}
