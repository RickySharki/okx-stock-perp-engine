package store

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func TestSchemaVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	for range 2 {
		db, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		var version int
		if err = db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 1 {
			t.Fatal(version, err)
		}
		if err = db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if _, err = raw.Exec("PRAGMA user_version=999"); err != nil {
		t.Fatal(err)
	}
	if db, err := Open(path); err == nil {
		db.Close()
		t.Fatal("accepted newer database")
	}
	var version int
	if err = raw.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 999 {
		t.Fatal("changed unsupported database", version, err)
	}
}
