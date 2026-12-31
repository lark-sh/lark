package auth

import (
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lark-sh/lark/edge/logger"
)

const (
	// How long fetched keys are used before they are fetched again.
	keyRefreshInterval = 1 * time.Hour

	// Least time between the starts of two fetches of the same key set. A key
	// ID that isn't cached waits for a fetch that starts after it was asked
	// for, so made-up key IDs can't cause more fetches than this, and a key
	// Google has just published is still found.
	keyFetchSpacing = 2 * time.Second

	// How long to keep using keys older than keyRefreshInterval after a fetch
	// failed, before trying again.
	keyRetryInterval = 1 * time.Minute

	// Fetches at once, per project, for service accounts whose keys have never
	// been fetched. Accounts that are known to exist don't count.
	maxNewAccountFetches = 8

	// New service accounts waiting for one of those, per project.
	maxNewAccountsWaiting = 1000

	// Service accounts whose keys are cached.
	maxCachedAccounts = 10000
)

var errTooManyNewAccounts = errors.New("too many unknown service accounts")

// keySet is the public keys published at one address, fetched as needed.
type keySet struct {
	fetch func() (map[string]*rsa.PublicKey, error)

	mu        sync.Mutex
	keys      map[string]*rsa.PublicKey // kid -> public key
	fetchedAt time.Time                 // when keys were fetched
	startedAt time.Time                 // when the last fetch started
	failedAt  time.Time                 // when the last fetch failed, or zero if it didn't
	running   *keyFetch                 // the fetch in progress
	next      *keyFetch                 // a fetch that hasn't started, which callers can still join
}

type keyFetch struct {
	done chan struct{} // closed when the fetch has finished
	err  error         // set before done is closed
}

// get returns the key with the given ID, fetching the set if the key isn't
// cached or the set is due for a refresh. A cached key is still used if that
// fetch fails.
func (s *keySet) get(kid string) (*rsa.PublicKey, error) {
	s.mu.Lock()
	key, ok := s.keys[kid]
	if ok && (time.Since(s.fetchedAt) <= keyRefreshInterval || time.Since(s.failedAt) < keyRetryInterval) {
		s.mu.Unlock()
		return key, nil
	}

	// A fetch in progress may bring the key, but it may also have started
	// before the key was published, so it can't show that there is no such key.
	if running := s.running; running != nil {
		s.mu.Unlock()
		<-running.done
		s.mu.Lock()
		if key, ok := s.keys[kid]; ok {
			s.mu.Unlock()
			return key, nil
		}
	}

	f := s.next
	if f == nil {
		f = &keyFetch{done: make(chan struct{})}
		s.next = f
		go s.run(f, s.running)
	}
	s.mu.Unlock()
	<-f.done

	s.mu.Lock()
	defer s.mu.Unlock()
	if key, ok := s.keys[kid]; ok {
		return key, nil
	}
	if f.err != nil {
		return nil, f.err
	}
	return nil, fmt.Errorf("%w: %s", ErrKeyNotFound, kid)
}

// run does one fetch, after the one before it (nil if none is in progress) has
// finished and no sooner than keyFetchSpacing after it started.
func (s *keySet) run(f, previous *keyFetch) {
	if previous != nil {
		<-previous.done
	}
	s.mu.Lock()
	wait := time.Until(s.startedAt.Add(keyFetchSpacing))
	s.mu.Unlock()
	time.Sleep(wait)

	s.mu.Lock()
	s.next = nil
	s.running = f
	s.startedAt = time.Now()
	s.mu.Unlock()

	keys, err := s.fetch()

	s.mu.Lock()
	s.running = nil
	if err != nil {
		f.err = err
		s.failedAt = time.Now()
	} else {
		s.keys = keys
		s.fetchedAt = time.Now()
		s.failedAt = time.Time{}
	}
	s.mu.Unlock()
	close(f.done)
}

// hasKeys reports whether the set has ever been fetched.
func (s *keySet) hasKeys() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.keys) > 0
}

// idle reports whether no fetch is running or waiting to.
func (s *keySet) idle() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.running == nil && s.next == nil
}

// GoogleKeyCache caches Google's public keys for Firebase ID token verification.
type GoogleKeyCache struct {
	set        *keySet
	httpClient *http.Client
}

// NewGoogleKeyCache creates a new cache for Google's public keys.
func NewGoogleKeyCache() *GoogleKeyCache {
	c := &GoogleKeyCache{httpClient: &http.Client{Timeout: 10 * time.Second}}
	c.set = &keySet{fetch: func() (map[string]*rsa.PublicKey, error) {
		return fetchKeys(c.httpClient, googleCertsURL)
	}}
	return c
}

// GetKey returns the public key for the given key ID.
// Automatically refreshes the cache if needed.
func (c *GoogleKeyCache) GetKey(kid string) (*rsa.PublicKey, error) {
	key, err := c.set.get(kid)
	if err != nil {
		return nil, fmt.Errorf("Google keys: %w", err)
	}
	return key, nil
}

// ServiceAccountKeyCache caches public keys for Firebase service accounts.
// Keys are fetched per-service-account from Google's metadata endpoint.
//
// The account name comes from a token that isn't verified yet, so it may be
// made up. Fetches for accounts not seen before are limited per project; ones
// for an account whose keys were fetched before are not, so made-up names
// don't get in the way of accounts already in use.
type ServiceAccountKeyCache struct {
	mu         sync.Mutex
	accounts   map[string]*keySet       // email -> keys
	limiters   map[string]*fetchLimiter // email domain (one per project) -> limiter
	httpClient *http.Client
}

// NewServiceAccountKeyCache creates a new cache for service account public keys.
func NewServiceAccountKeyCache() *ServiceAccountKeyCache {
	return &ServiceAccountKeyCache{
		accounts:   make(map[string]*keySet),
		limiters:   make(map[string]*fetchLimiter),
		httpClient: &http.Client{Timeout: 10 * time.Second},
	}
}

// GetKey returns the public key for the given service account and key ID.
// Automatically fetches and caches keys if needed.
func (c *ServiceAccountKeyCache) GetKey(serviceAccountEmail, kid string) (*rsa.PublicKey, error) {
	key, err := c.account(serviceAccountEmail).get(kid)
	if err != nil {
		return nil, fmt.Errorf("service account keys: %w", err)
	}
	return key, nil
}

// account returns the key set for a service account, adding it if it's new.
func (c *ServiceAccountKeyCache) account(email string) *keySet {
	c.mu.Lock()
	defer c.mu.Unlock()
	if set, ok := c.accounts[email]; ok {
		return set
	}
	if len(c.accounts) >= maxCachedAccounts {
		c.evict()
	}

	_, domain, _ := strings.Cut(email, "@")
	limiter, ok := c.limiters[domain]
	if !ok {
		limiter = &fetchLimiter{free: maxNewAccountFetches}
		c.limiters[domain] = limiter
	}

	set := &keySet{}
	set.fetch = func() (map[string]*rsa.PublicKey, error) {
		if !set.hasKeys() {
			if !limiter.acquire() {
				// Not one line per refusal, or a flood of them floods the log.
				if n := limiter.refused.Add(1); n == 1 || n%1000 == 0 {
					logger.Warn("Refused a sign-in: too many unknown service accounts",
						"service_account", email, "refused_total", n, "max_waiting", maxNewAccountsWaiting)
				}
				return nil, errTooManyNewAccounts
			}
			defer limiter.release()
		}
		return fetchKeys(c.httpClient, googleServiceAccountCertsBase+url.PathEscape(email))
	}
	c.accounts[email] = set
	return set
}

// evict makes room for another account: every account without keys goes, or
// one that has them if there are none. Accounts being fetched stay. Caller
// holds c.mu.
func (c *ServiceAccountKeyCache) evict() {
	evictable := ""
	removed := false
	for email, set := range c.accounts {
		if !set.idle() {
			continue
		}
		if set.hasKeys() {
			evictable = email
			continue
		}
		delete(c.accounts, email)
		removed = true
	}
	if !removed {
		delete(c.accounts, evictable)
	}
}

// fetchLimiter hands out a fixed number of slots. The newest caller waiting is
// served first, and if too many wait the oldest is refused. A flood of made-up
// accounts then can't build a queue that a real one has to sit through.
type fetchLimiter struct {
	refused atomic.Int64

	mu      sync.Mutex
	free    int
	waiting []chan bool // oldest first; receives true for a slot, false if refused
}

// acquire waits for a slot. It returns false if refused.
func (l *fetchLimiter) acquire() bool {
	l.mu.Lock()
	if l.free > 0 {
		l.free--
		l.mu.Unlock()
		return true
	}
	if len(l.waiting) >= maxNewAccountsWaiting {
		l.waiting[0] <- false
		l.waiting = l.waiting[1:]
	}
	slot := make(chan bool, 1)
	l.waiting = append(l.waiting, slot)
	l.mu.Unlock()
	return <-slot
}

// release gives up a slot.
func (l *fetchLimiter) release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if n := len(l.waiting); n > 0 {
		l.waiting[n-1] <- true
		l.waiting = l.waiting[:n-1]
		return
	}
	l.free++
}

// fetchKeys fetches a set of public keys from Google.
func fetchKeys(client *http.Client, certsURL string) (map[string]*rsa.PublicKey, error) {
	resp, err := client.Get(certsURL)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	// Parse the JSON response (map of kid -> PEM certificate)
	var certs map[string]string
	if err := json.Unmarshal(body, &certs); err != nil {
		return nil, fmt.Errorf("failed to parse certificates: %w", err)
	}

	// Parse certificates into public keys
	keys := make(map[string]*rsa.PublicKey)
	for kid, certPEM := range certs {
		key, err := parsePublicKeyFromPEM(certPEM)
		if err != nil {
			// Some keys might be in different formats
			continue
		}
		keys[kid] = key
	}

	if len(keys) == 0 {
		return nil, errors.New("no valid keys found in response")
	}
	return keys, nil
}
