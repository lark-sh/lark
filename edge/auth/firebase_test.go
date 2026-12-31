package auth

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net/http"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// customTokenFixture signs custom tokens with one key, and stands in for
// Google's certificate endpoint by returning that key for every account.
type customTokenFixture struct {
	key       *rsa.PrivateKey
	validator *MultiValidator
	fetched   []string
}

func newCustomTokenFixture(t *testing.T) *customTokenFixture {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certs, err := json.Marshal(map[string]string{
		"key-1": string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
	})
	if err != nil {
		t.Fatal(err)
	}

	f := &customTokenFixture{key: key, validator: NewMultiValidator(nil)}
	f.validator.firebaseValidator.customTokenKeyCache.httpClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			f.fetched = append(f.fetched, r.URL.String())
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{},
				Body:       io.NopCloser(bytes.NewReader(certs)),
				Request:    r,
			}, nil
		}),
	}
	return f
}

func (f *customTokenFixture) validate(t *testing.T, issuer string) (*Info, error) {
	t.Helper()
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss": issuer,
		"sub": issuer,
		"aud": firebaseCustomTokenAudience,
		"uid": "user-1",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	token.Header["kid"] = "key-1"
	signed, err := token.SignedString(f.key)
	if err != nil {
		t.Fatal(err)
	}
	return f.validator.ValidateForProject(signed, "secret", "admin-secret", "my-project")
}

func TestCustomTokenFromProjectServiceAccount(t *testing.T) {
	f := newCustomTokenFixture(t)
	info, err := f.validate(t, "firebase-adminsdk-x1y2z@my-project.iam.gserviceaccount.com")
	if err != nil {
		t.Fatalf("a token from the project's own service account should be accepted: %v", err)
	}
	if info.UID != "user-1" {
		t.Errorf("UID: got %q, want %q", info.UID, "user-1")
	}
	want := googleServiceAccountCertsBase + "firebase-adminsdk-x1y2z@my-project.iam.gserviceaccount.com"
	if len(f.fetched) != 1 || f.fetched[0] != want {
		t.Errorf("fetched %v, want only %q", f.fetched, want)
	}
}

// The issuer picks which keys verify the token, so one that isn't exactly a
// service account in the project has to be refused before any keys are fetched.
func TestCustomTokenIssuerMustBeProjectServiceAccount(t *testing.T) {
	const suffix = "@my-project.iam.gserviceaccount.com"
	for _, issuer := range []string{
		"me@other.iam.gserviceaccount.com",
		"me@other.iam.gserviceaccount.com#" + suffix,
		"me@other.iam.gserviceaccount.com?x=" + suffix,
		"me@other.iam.gserviceaccount.com/" + suffix,
		"me@other.iam.gserviceaccount.com%23" + suffix,
		"me@other.iam.gserviceaccount.com" + suffix,
		"../../other" + suffix,
		"me\n" + suffix,
		"Me" + suffix,
		suffix,
		"me" + suffix + ".example.com",
		"me@x-my-project.iam.gserviceaccount.com",
		"",
	} {
		f := newCustomTokenFixture(t)
		info, err := f.validate(t, issuer)
		if !errors.Is(err, ErrInvalidServiceAccount) {
			t.Errorf("issuer %q: got info %+v, err %v; want ErrInvalidServiceAccount", issuer, info, err)
		}
		if len(f.fetched) != 0 {
			t.Errorf("issuer %q: fetched keys from %v", issuer, f.fetched)
		}
	}
}

// Rules read an ID token's claims at auth.token, so all of them have to get
// there. A rule like auth.token.firebase.sign_in_provider != 'anonymous' passes
// for everyone when the claim is missing.
func TestIDTokenClaimsReachRules(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	validator := NewMultiValidator(nil)
	cache := validator.firebaseValidator.idTokenKeyCache.set
	cache.keys = map[string]*rsa.PublicKey{"key-1": &key.PublicKey}
	cache.fetchedAt = time.Now()

	token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss":            "https://securetoken.google.com/my-project",
		"aud":            "my-project",
		"sub":            "guest-1",
		"user_id":        "guest-1",
		"exp":            time.Now().Add(time.Hour).Unix(),
		"email":          "a@example.com",
		"email_verified": false,
		"phone_number":   "+15555550100",
		"role":           "gm",
		"firebase": map[string]any{
			"sign_in_provider": "anonymous",
			"identities":       map[string]any{},
			"tenant":           "tenant-1",
		},
	})
	token.Header["kid"] = "key-1"
	signed, err := token.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}

	info, err := validator.ValidateForProject(signed, "secret", "admin-secret", "my-project")
	if err != nil {
		t.Fatal(err)
	}
	if info.UID != "guest-1" || info.Provider != "anonymous" {
		t.Errorf("got uid %q, provider %q; want guest-1, anonymous", info.UID, info.Provider)
	}
	firebase, _ := info.Token["firebase"].(map[string]any)
	if firebase["sign_in_provider"] != "anonymous" || firebase["tenant"] != "tenant-1" {
		t.Errorf("token.firebase: got %v", info.Token["firebase"])
	}
	for claim, want := range map[string]any{
		"sub":              "guest-1",
		"email":            "a@example.com",
		"email_verified":   false,
		"phone_number":     "+15555550100",
		"role":             "gm",
		"sign_in_provider": "anonymous",
		"tenant":           "tenant-1",
	} {
		if got, ok := info.Token[claim]; !ok || got != want {
			t.Errorf("token.%s: got %v (present: %v), want %v", claim, got, ok, want)
		}
	}
}
