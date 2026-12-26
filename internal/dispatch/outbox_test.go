package dispatch

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	migrations "github.com/jainprakhar845/tomato/db/migrations"
	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/testutil"
)

var outboxSchemaSeq atomic.Uint64

func newOutboxTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	base := testutil.DB(t)
	schema := fmt.Sprintf("dispatch_outbox_test_%d_%d", 1, outboxSchemaSeq.Add(1))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := base.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
		t.Fatalf("create schema %s: %v", schema, err)
	}
	t.Cleanup(func() {
		dropCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = base.Exec(dropCtx, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
	})

	cfg := base.Config().Copy()
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("open scoped pool: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := postgres.Migrate(ctx, pool, migrations.FS); err != nil {
		t.Fatalf("migrate schema %s: %v", schema, err)
	}
	return pool
}

type recordingSender struct {
	mu   sync.Mutex
	msgs []OutboxMessage
	err  error
}

func (r *recordingSender) Send(_ context.Context, msg OutboxMessage) error {
	if r.err != nil {
		return r.err
	}
	r.mu.Lock()
	r.msgs = append(r.msgs, msg)
	r.mu.Unlock()
	return nil
}

func TestOutboxSweeper_MarksSentAndSkipsAlreadySent(t *testing.T) {
	pool := newOutboxTestPool(t)
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		if _, err := pool.Exec(ctx, `
INSERT INTO notifications_outbox (recipient_type, recipient_id, type, payload)
VALUES ('restaurant', '11111111-1111-4111-8111-111111111111', 'RESTAURANT_ORDER_RECEIVED', '{"seq":1}')`); err != nil {
			t.Fatalf("insert outbox row %d: %v", i, err)
		}
	}

	sender := &recordingSender{}
	sweeper := NewOutboxSweeper(pool, sender)
	n, err := sweeper.SweepOnce(ctx)
	if err != nil {
		t.Fatalf("SweepOnce error: %v", err)
	}
	if n != 3 || len(sender.msgs) != 3 {
		t.Fatalf("delivered = (%d, %d msgs), want (3, 3)", n, len(sender.msgs))
	}

	// Second sweep is a no-op because sent_at is already populated.
	n, err = sweeper.SweepOnce(ctx)
	if err != nil {
		t.Fatalf("second SweepOnce error: %v", err)
	}
	if n != 0 || len(sender.msgs) != 3 {
		t.Fatalf("second sweep delivered = (%d, %d msgs), want (0, 3)", n, len(sender.msgs))
	}
}

func TestOutboxSweeper_SenderErrorRollsBack(t *testing.T) {
	pool := newOutboxTestPool(t)
	ctx := context.Background()

	if _, err := pool.Exec(ctx, `
INSERT INTO notifications_outbox (recipient_type, recipient_id, type, payload)
VALUES ('restaurant', '11111111-1111-4111-8111-111111111111', 'RESTAURANT_ORDER_RECEIVED', '{}')`); err != nil {
		t.Fatalf("insert outbox row: %v", err)
	}

	wantErr := errors.New("send boom")
	sweeper := NewOutboxSweeper(pool, &recordingSender{err: wantErr})
	if _, err := sweeper.SweepOnce(ctx); !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}

	var unsent int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notifications_outbox WHERE sent_at IS NULL`).Scan(&unsent); err != nil {
		t.Fatalf("count unsent: %v", err)
	}
	if unsent != 1 {
		t.Fatalf("unsent rows after sender error = %d, want 1", unsent)
	}
}

func TestOutboxSweeper_ConcurrentSweepersNoDoubleDelivery(t *testing.T) {
	pool := newOutboxTestPool(t)
	ctx := context.Background()

	const total = 10
	for i := 0; i < total; i++ {
		if _, err := pool.Exec(ctx, `
INSERT INTO notifications_outbox (recipient_type, recipient_id, type, payload)
VALUES ('restaurant', '11111111-1111-4111-8111-111111111111', 'RESTAURANT_ORDER_RECEIVED', '{}')`); err != nil {
			t.Fatalf("insert outbox row %d: %v", i, err)
		}
	}

	sender := &recordingSender{}
	s1 := NewOutboxSweeper(pool, sender)
	s2 := NewOutboxSweeper(pool, sender)

	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, sw := range []*OutboxSweeper{s1, s2} {
		wg.Add(1)
		go func(s *OutboxSweeper) {
			defer wg.Done()
			<-start
			_, err := s.SweepOnce(ctx)
			errs <- err
		}(sw)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent SweepOnce error: %v", err)
		}
	}

	seen := make(map[int64]bool, len(sender.msgs))
	for _, msg := range sender.msgs {
		if seen[msg.ID] {
			t.Fatalf("outbox row %d delivered more than once", msg.ID)
		}
		seen[msg.ID] = true
	}
	if len(seen) != total {
		t.Fatalf("unique delivered rows = %d, want %d", len(seen), total)
	}
}
