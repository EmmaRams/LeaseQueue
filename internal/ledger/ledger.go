// Package ledger is a mock payment provider. Its only monetary effect is an
// append to debits. No card numbers, external APIs or real money.
package ledger

import (
	"database/sql"
	"fmt"
	_ "github.com/mattn/go-sqlite3"
	"leasequeue/internal/protocol"
)

type Store struct {
	db       *sql.DB
	key      []byte
	testHook func(string)
}

func (s *Store) boundary(name string) {
	if s.testHook != nil {
		s.testHook(name)
	}
}

func Open(path string, key []byte) (*Store, error) {
	db, err := sql.Open("sqlite3", path+"?_journal_mode=WAL&_synchronous=FULL&_busy_timeout=5000&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS charges(
        id TEXT PRIMARY KEY NOT NULL, cents INTEGER NOT NULL CHECK(cents>0),
        first_token INTEGER NOT NULL, max_token INTEGER NOT NULL CHECK(max_token>=first_token)
    ) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS debits(
        seq INTEGER PRIMARY KEY, id TEXT NOT NULL, cents INTEGER NOT NULL,
        token INTEGER NOT NULL
    );`)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db, key: key}, nil
}
func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Pay(c protocol.Command) (protocol.Reply, error) {
	if !protocol.Valid(c.ID) || c.Cents <= 0 || c.Token == 0 ||
		!protocol.Verify(s.key, "ticket", c.ID, c.Cents, c.Token, c.Proof) {
		return protocol.Reply{Code: "invalid"}, nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return protocol.Reply{}, err
	}
	defer tx.Rollback()
	// ID stays fixed across lease renewals. Token alone cannot deduplicate.
	res, err := tx.Exec("INSERT INTO charges VALUES(?,?,?,?) ON CONFLICT(id) DO NOTHING", c.ID, c.Cents, c.Token, c.Token)
	if err != nil {
		return protocol.Reply{}, err
	}
	inserted, err := res.RowsAffected()
	if err != nil {
		return protocol.Reply{}, err
	}
	code := "charged"
	if inserted == 1 {
		s.boundary("reserved")
		// Deliberately NO unique index on debits.id. Every real effect
		// would be visible even if our idempotency logic were defective.
		if _, err = tx.Exec("INSERT INTO debits(id,cents,token) VALUES(?,?,?)", c.ID, c.Cents, c.Token); err != nil {
			return protocol.Reply{}, err
		}
		s.boundary("debited")
	} else {
		var cents int64
		var high uint64
		err = tx.QueryRow("SELECT cents,max_token FROM charges WHERE id=?", c.ID).Scan(&cents, &high)
		if err != nil {
			return protocol.Reply{}, err
		}
		if cents != c.Cents {
			return protocol.Reply{Code: "conflict"}, nil
		}
		if c.Token < high {
			return protocol.Reply{Code: "stale"}, nil
		}
		if c.Token > high {
			if _, err = tx.Exec("UPDATE charges SET max_token=? WHERE id=?", c.Token, c.ID); err != nil {
				return protocol.Reply{}, err
			}
		}
		code = "replayed"
	}
	if err = tx.Commit(); err != nil {
		return protocol.Reply{}, fmt.Errorf("uncertain payment: %w", err)
	}
	s.boundary("committed")
	return protocol.Reply{Code: code, Token: c.Token, Cents: c.Cents,
		Proof: protocol.Sign(s.key, "paid", c.ID, c.Cents, c.Token)}, nil
}
