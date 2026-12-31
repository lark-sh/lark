package auth

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"path"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

var testCert = sync.OnceValue(func() string {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		panic(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
})

// fakeGoogle publishes key IDs under account names. Each fetch takes 100ms.
type fakeGoogle struct {
	mu      sync.Mutex
	keys    map[string][]string // last part of the URL -> key IDs
	down    bool
	fetches int
	current int
	most    int // most fetches at once
}

func (g *fakeGoogle) client() *http.Client {
	return &http.Client{Transport: roundTripFunc(g.serve)}
}

func (g *fakeGoogle) serve(r *http.Request) (*http.Response, error) {
	g.mu.Lock()
	g.fetches++
	g.current++
	g.most = max(g.most, g.current)
	status, body := http.StatusNotFound, []byte("{}")
	if kids, ok := g.keys[path.Base(r.URL.Path)]; ok && !g.down {
		certs := map[string]string{}
		for _, kid := range kids {
			certs[kid] = testCert()
		}
		status = http.StatusOK
		body, _ = json.Marshal(certs)
	}
	g.mu.Unlock()
	time.Sleep(100 * time.Millisecond)
	g.mu.Lock()
	g.current--
	g.mu.Unlock()
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(body)), Request: r}, nil
}

func (g *fakeGoogle) publish(account string, kids ...string) {
	g.mu.Lock()
	g.keys[account] = kids
	g.mu.Unlock()
}

func (g *fakeGoogle) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.fetches
}

const (
	idTokenAccount = "securetoken@system.gserviceaccount.com"
	projectDomain  = "@my-project.iam.gserviceaccount.com"
)

// flood keeps n callers asking for made-up things until stop is called.
func flood(n int, ask func(name string)) (stop func()) {
	done := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; ; j++ {
				select {
				case <-done:
					return
				default:
					ask(fmt.Sprintf("made-up-%d-%d", i, j))
				}
			}
		}()
	}
	return func() { close(done); wg.Wait() }
}

func TestUnknownKeyIDsShareFetches(t *testing.T) {
	testCert()
	synctest.Test(t, func(t *testing.T) {
		google := &fakeGoogle{keys: map[string][]string{idTokenAccount: {"old"}}}
		cache := NewGoogleKeyCache()
		cache.httpClient = google.client()
		if _, err := cache.GetKey("old"); err != nil {
			t.Fatal(err)
		}

		start := time.Now()
		stop := flood(50, func(kid string) {
			if _, err := cache.GetKey(kid); !errors.Is(err, ErrKeyNotFound) {
				t.Errorf("made-up key ID: got %v, want ErrKeyNotFound", err)
			}
		})
		time.Sleep(20 * time.Second)

		// Cached keys don't wait for any of this.
		before := time.Now()
		if _, err := cache.GetKey("old"); err != nil || time.Since(before) != 0 {
			t.Errorf("cached key: err %v after %v, want it at once", err, time.Since(before))
		}

		// A key that Google starts using now is found within one round.
		google.publish(idTokenAccount, "old", "rotated")
		before = time.Now()
		if _, err := cache.GetKey("rotated"); err != nil {
			t.Errorf("rotated key: %v", err)
		}
		if waited := time.Since(before); waited > 2*keyFetchSpacing {
			t.Errorf("rotated key took %v", waited)
		}
		stop()

		if limit := int(time.Since(start)/keyFetchSpacing) + 2; google.count() > limit {
			t.Errorf("%d fetches in %v, want at most %d", google.count(), time.Since(start), limit)
		}
	})
}

// When Google can't be reached, keys fetched earlier keep working, and don't
// wait for a failing fetch every time.
func TestStaleKeysAreUsedWhileGoogleIsDown(t *testing.T) {
	testCert()
	synctest.Test(t, func(t *testing.T) {
		google := &fakeGoogle{keys: map[string][]string{idTokenAccount: {"k"}}}
		cache := NewGoogleKeyCache()
		cache.httpClient = google.client()
		cache.GetKey("k")
		time.Sleep(keyRefreshInterval + time.Second)

		google.mu.Lock()
		google.down = true
		google.mu.Unlock()
		for i := 0; i < 20; i++ {
			if _, err := cache.GetKey("k"); err != nil {
				t.Fatalf("stale key: %v", err)
			}
		}
		if got := google.count(); got != 2 {
			t.Errorf("%d fetches, want the first and one failed refresh", got)
		}

		// Once it is back, a key that was withdrawn stops working.
		google.mu.Lock()
		google.down = false
		google.mu.Unlock()
		google.publish(idTokenAccount, "other")
		time.Sleep(keyRetryInterval)
		if _, err := cache.GetKey("k"); !errors.Is(err, ErrKeyNotFound) {
			t.Errorf("withdrawn key: got %v, want ErrKeyNotFound", err)
		}
	})
}

func TestMadeUpServiceAccountsDontBlockRealOnes(t *testing.T) {
	testCert()
	synctest.Test(t, func(t *testing.T) {
		google := &fakeGoogle{keys: map[string][]string{"known" + projectDomain: {"k1"}, "new" + projectDomain: {"k1"}}}
		cache := NewServiceAccountKeyCache()
		cache.httpClient = google.client()
		if _, err := cache.GetKey("known"+projectDomain, "k1"); err != nil {
			t.Fatal(err)
		}

		stop := flood(500, func(name string) { cache.GetKey(name+projectDomain, "k1") })
		time.Sleep(time.Minute)

		before := time.Now()
		if _, err := cache.GetKey("known"+projectDomain, "k1"); err != nil || time.Since(before) != 0 {
			t.Errorf("known account: err %v after %v, want its key at once", err, time.Since(before))
		}
		google.publish("known"+projectDomain, "k1", "k2")
		if _, err := cache.GetKey("known"+projectDomain, "k2"); err != nil {
			t.Errorf("rotated key of a known account: %v", err)
		}
		if waited := time.Since(before); waited > keyFetchSpacing {
			t.Errorf("rotated key of a known account took %v", waited)
		}

		before = time.Now()
		if _, err := cache.GetKey("new"+projectDomain, "k1"); err != nil {
			t.Errorf("first sign-in with a real account: %v", err)
		}
		if waited := time.Since(before); waited > 5*time.Second {
			t.Errorf("first sign-in with a real account took %v", waited)
		}

		// One more than the limit is the known account's own fetch.
		stop()
		google.mu.Lock()
		defer google.mu.Unlock()
		if google.most > maxNewAccountFetches+1 {
			t.Errorf("%d fetches at once, want at most %d", google.most, maxNewAccountFetches+1)
		}
	})
}

func TestTooManyNewAccountsRefusesTheOldest(t *testing.T) {
	testCert()
	synctest.Test(t, func(t *testing.T) {
		google := &fakeGoogle{keys: map[string][]string{}}
		cache := NewServiceAccountKeyCache()
		cache.httpClient = google.client()

		extra := 5
		refused := make(chan string, 10000)
		var wg sync.WaitGroup
		for i := 0; i < maxNewAccountFetches+maxNewAccountsWaiting+extra; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := cache.GetKey(fmt.Sprintf("a%d%s", i, projectDomain), "k"); errors.Is(err, errTooManyNewAccounts) {
					refused <- fmt.Sprint(i)
				}
			}()
		}
		wg.Wait()
		if len(refused) != extra {
			t.Errorf("%d refused, want %d", len(refused), extra)
		}
	})
}

func TestServiceAccountCacheIsBounded(t *testing.T) {
	cache := NewServiceAccountKeyCache()
	real := cache.account("real" + projectDomain)
	real.keys = map[string]*rsa.PublicKey{"k": {}}
	for i := 0; i < 2*maxCachedAccounts; i++ {
		cache.account(fmt.Sprintf("made-up-%d%s", i, projectDomain))
	}
	if n := len(cache.accounts); n > maxCachedAccounts {
		t.Errorf("%d accounts cached, want at most %d", n, maxCachedAccounts)
	}
	if cache.accounts["real"+projectDomain] != real {
		t.Error("an account with keys was evicted while there were made-up ones")
	}

	// With nothing but real accounts, one of them makes room.
	for _, set := range cache.accounts {
		set.keys = real.keys
	}
	for i := 0; len(cache.accounts) < maxCachedAccounts; i++ {
		cache.account(fmt.Sprintf("more-%d%s", i, projectDomain)).keys = real.keys
	}
	cache.account("another" + projectDomain)
	if n := len(cache.accounts); n != maxCachedAccounts {
		t.Errorf("%d accounts cached, want %d", n, maxCachedAccounts)
	}
}

// Fetches for an account already in use don't wait behind made-up ones.
func TestKnownAccountsSkipTheLimit(t *testing.T) {
	testCert()
	synctest.Test(t, func(t *testing.T) {
		google := &fakeGoogle{keys: map[string][]string{"known" + projectDomain: {"k1"}}}
		cache := NewServiceAccountKeyCache()
		cache.httpClient = google.client()
		if _, err := cache.GetKey("known"+projectDomain, "k1"); err != nil {
			t.Fatal(err)
		}
		cache.limiters[projectDomain[1:]].free = 0 // As if every slot were taken

		google.publish("known"+projectDomain, "k2")
		if _, err := cache.GetKey("known"+projectDomain, "k2"); err != nil {
			t.Errorf("rotated key: %v", err)
		}
	})
}
