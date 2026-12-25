package postgres_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/jainprakhar845/tomato/internal/platform/postgres"
)

func TestRunInTx_CommitsOnSuccess(t *testing.T) {
	pool := newScopedPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := pool.Exec(ctx, "CREATE TABLE tx_t (id INT PRIMARY KEY)"); err != nil {
		t.Fatalf("create tx_t: %v", err)
	}

	err := postgres.RunInTx(ctx, pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO tx_t (id) VALUES (1)")
		return err
	})
	if err != nil {
		t.Fatalf("RunInTx() error = %v", err)
	}
	if got := countRows(t, pool, "SELECT count(*) FROM tx_t"); got != 1 {
		t.Fatalf("row count after commit = %d, want 1", got)
	}
}

func TestRunInTx_RollsBackOnError(t *testing.T) {
	pool := newScopedPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := pool.Exec(ctx, "CREATE TABLE tx_t (id INT PRIMARY KEY)"); err != nil {
		t.Fatalf("create tx_t: %v", err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO tx_t (id) VALUES (1)"); err != nil {
		t.Fatalf("seed tx_t: %v", err)
	}

	sentinel := errors.New("stop here")
	err := postgres.RunInTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO tx_t (id) VALUES (2)"); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("RunInTx() error = %v, want sentinel", err)
	}
	if got := countRows(t, pool, "SELECT count(*) FROM tx_t"); got != 1 {
		t.Fatalf("row count after rollback = %d, want 1", got)
	}
	if got := countRows(t, pool, "SELECT count(*) FROM tx_t WHERE id = 2"); got != 0 {
		t.Fatalf("row inserted inside rolled-back tx is still visible")
	}
}

func TestRunInTx_CommitFailureRollsBack(t *testing.T) {
	pool := newScopedPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := pool.Exec(ctx, "CREATE TABLE tx_t (id INT PRIMARY KEY)"); err != nil {
		t.Fatalf("create tx_t: %v", err)
	}

	txCtx, txCancel := context.WithCancel(context.Background())
	err := postgres.RunInTx(txCtx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(txCtx, "INSERT INTO tx_t (id) VALUES (3)"); err != nil {
			return err
		}
		txCancel() // force Commit to fail; rollback must still run
		return nil
	})
	if err == nil {
		t.Fatal("RunInTx() error = nil, want commit error")
	}
	if !strings.Contains(err.Error(), "commit tx") {
		t.Fatalf("error = %q, want it to mention commit tx", err.Error())
	}
	if got := countRows(t, pool, "SELECT count(*) FROM tx_t"); got != 0 {
		t.Fatalf("row count after failed commit = %d, want 0", got)
	}
}

type failingBeginner struct {
	err error
}

func (f failingBeginner) Begin(ctx context.Context) (pgx.Tx, error) {
	return nil, f.err
}

func TestRunInTx_BeginErrorIsWrapped(t *testing.T) {
	sentinel := errors.New("begin failed")
	err := postgres.RunInTx(context.Background(), failingBeginner{err: sentinel}, func(pgx.Tx) error {
		t.Fatal("fn must not run when Begin fails")
		return nil
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("RunInTx() error = %v, want wrapped sentinel", err)
	}
	if !strings.Contains(err.Error(), "begin tx") {
		t.Fatalf("error = %q, want it to mention begin tx", err.Error())
	}
}
