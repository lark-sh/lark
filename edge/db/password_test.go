package db

import (
	"context"
	"errors"
	"testing"
)

func TestSqlite_UpdateAccountPassword_DeletesSessions(t *testing.T) {
	testUpdateAccountPasswordDeletesSessions(t, openMemorySqlite(t))
}

func TestPostgres_UpdateAccountPassword_DeletesSessions(t *testing.T) {
	database := setupTestDB(t)
	cleanTestDB(t, database)
	t.Cleanup(func() { cleanTestDB(t, database) })
	testUpdateAccountPasswordDeletesSessions(t, database)
}

func testUpdateAccountPasswordDeletesSessions(t *testing.T, store Store) {
	ctx := context.Background()
	for _, id := range []string{"alice", "bob"} {
		if err := store.CreateAccount(ctx, &Account{ID: id, Email: id + "@local", PasswordHash: "old"}); err != nil {
			t.Fatalf("CreateAccount(%s): %v", id, err)
		}
	}
	for id, account := range map[string]string{"a1": "alice", "a2": "alice", "a3": "alice", "b1": "bob"} {
		if err := store.CreateSession(ctx, &Session{
			ID: id, PublicID: "pub-" + id, AccountID: account, ExpiresAt: NowMS() + 60_000,
		}); err != nil {
			t.Fatalf("CreateSession(%s): %v", id, err)
		}
	}

	check := func(step, wantHash string, wantMustChange bool, wantSessions map[string]bool) {
		t.Helper()
		a, err := store.GetAccountByID(ctx, "alice")
		if err != nil {
			t.Fatalf("%s: GetAccountByID: %v", step, err)
		}
		if a.PasswordHash != wantHash || a.MustChangePassword != wantMustChange {
			t.Errorf("%s: hash %q mustChange %v, want %q %v", step, a.PasswordHash, a.MustChangePassword, wantHash, wantMustChange)
		}
		for id, want := range wantSessions {
			_, err := store.GetSessionByID(ctx, id)
			if err != nil && !errors.Is(err, ErrNotFound) {
				t.Fatalf("%s: GetSessionByID(%s): %v", step, id, err)
			}
			if got := err == nil; got != want {
				t.Errorf("%s: session %s exists = %v, want %v", step, id, got, want)
			}
		}
	}

	if err := store.UpdateAccountPassword(ctx, "alice", "new", false, "a2"); err != nil {
		t.Fatalf("keep one: %v", err)
	}
	check("keep one", "new", false, map[string]bool{"a1": false, "a2": true, "a3": false, "b1": true})

	if err := store.UpdateAccountPassword(ctx, "alice", "temp", true, ""); err != nil {
		t.Fatalf("keep none: %v", err)
	}
	check("keep none", "temp", true, map[string]bool{"a2": false, "b1": true})
}
