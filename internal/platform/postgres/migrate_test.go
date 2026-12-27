package postgres_test

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	migrations "github.com/jainprakhar845/tomato/db/migrations"
	"github.com/jainprakhar845/tomato/internal/platform/postgres"
)

func TestLoadMigrations_OrdersAndParses(t *testing.T) {
	fsys := fstest.MapFS{
		"0002_second.sql": &fstest.MapFile{Data: []byte("SELECT 2;")},
		"0001_first.sql":  &fstest.MapFile{Data: []byte("SELECT 1;")},
		"notes.txt":       &fstest.MapFile{Data: []byte("ignored")},
	}
	got, err := postgres.LoadMigrations(fsys)
	if err != nil {
		t.Fatalf("LoadMigrations() error = %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("len(migrations) = %d, want 2", len(got))
	}
	if got[0].Version != 1 || got[0].Name != "0001_first.sql" || got[0].SQL != "SELECT 1;" {
		t.Errorf("migration[0] = %+v", got[0])
	}
	if got[1].Version != 2 || got[1].Name != "0002_second.sql" || got[1].SQL != "SELECT 2;" {
		t.Errorf("migration[1] = %+v", got[1])
	}
}

func TestLoadMigrations_Errors(t *testing.T) {
	tests := []struct {
		name    string
		fsys    fstest.MapFS
		wantSub string
	}{
		{
			name: "duplicate version",
			fsys: fstest.MapFS{
				"0001_a.sql": &fstest.MapFile{Data: []byte("SELECT 1;")},
				"0001_b.sql": &fstest.MapFile{Data: []byte("SELECT 2;")},
			},
			wantSub: "duplicate migration version 1",
		},
		{
			name: "missing underscore",
			fsys: fstest.MapFS{
				"0001.sql": &fstest.MapFile{Data: []byte("SELECT 1;")},
			},
			wantSub: "NNNN_name.sql",
		},
		{
			name: "non numeric version",
			fsys: fstest.MapFS{
				"abc_name.sql": &fstest.MapFile{Data: []byte("SELECT 1;")},
			},
			wantSub: "invalid version",
		},
		{
			name: "zero version",
			fsys: fstest.MapFS{
				"0000_name.sql": &fstest.MapFile{Data: []byte("SELECT 1;")},
			},
			wantSub: "invalid version",
		},
		{
			name: "non four digit version",
			fsys: fstest.MapFS{
				"1_name.sql": &fstest.MapFile{Data: []byte("SELECT 1;")},
			},
			wantSub: "NNNN_name.sql",
		},
		{
			name: "empty name",
			fsys: fstest.MapFS{
				"0001_.sql": &fstest.MapFile{Data: []byte("SELECT 1;")},
			},
			wantSub: "NNNN_name.sql",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := postgres.LoadMigrations(tc.fsys)
			if err == nil {
				t.Fatalf("LoadMigrations() = %+v, want error containing %q", got, tc.wantSub)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantSub)
			}
		})
	}
}

func TestMigrate_FirstRunAppliesSecondIsNoOp(t *testing.T) {
	pool := newScopedPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := postgres.Migrate(ctx, pool, migrations.FS); err != nil {
		t.Fatalf("first Migrate() error = %v", err)
	}
	if got := countRows(t, pool, "SELECT count(*) FROM schema_migrations"); got != 5 {
		t.Fatalf("schema_migrations rows after first run = %d, want 5", got)
	}
	if got := snapshotMigrations(t, pool); !strings.Contains(got, "1|0001_core.sql") ||
		!strings.Contains(got, "2|0002_offers_assignments.sql") ||
		!strings.Contains(got, "3|0003_payments.sql") ||
		!strings.Contains(got, "4|0004_outbox.sql") {
		t.Fatalf("schema_migrations snapshot = %q", got)
	}

	// Every table from PLAN §5 exists in the scoped schema.
	wantTables := []string{
		"schema_migrations", "cities", "customers", "restaurants", "riders",
		"orders", "order_items", "dispatch_state", "offers", "assignments",
		"webhook_events", "payments", "notifications_outbox",
	}
	tables := queryStrings(t, pool, `SELECT table_name FROM information_schema.tables
		WHERE table_schema = current_schema() ORDER BY table_name`)
	tableSet := make(map[string]bool, len(tables))
	for _, name := range tables {
		tableSet[name] = true
	}
	for _, want := range wantTables {
		if !tableSet[want] {
			t.Errorf("missing table %q; have %v", want, tables)
		}
	}

	wantIndexes := []string{
		"one_active_offer_per_order", "one_active_assignment_per_order",
		"offers_sweep_idx", "assignments_rider_active_idx", "outbox_unsent_idx",
	}
	indexes := queryStrings(t, pool, `SELECT indexname FROM pg_indexes
		WHERE schemaname = current_schema()`)
	indexSet := make(map[string]bool, len(indexes))
	for _, name := range indexes {
		indexSet[name] = true
	}
	for _, want := range wantIndexes {
		if !indexSet[want] {
			t.Errorf("missing index %q; have %v", want, indexes)
		}
	}

	if got := countRows(t, pool,
		`SELECT count(*) FROM pg_constraint
		 WHERE conname = 'orders_active_assignment_fk' AND connamespace = current_schema()::regnamespace`); got != 1 {
		t.Errorf("orders_active_assignment_fk count = %d, want 1", got)
	}

	before := snapshotMigrations(t, pool)
	if err := postgres.Migrate(ctx, pool, migrations.FS); err != nil {
		t.Fatalf("second Migrate() error = %v", err)
	}
	if after := snapshotMigrations(t, pool); after != before {
		t.Fatalf("second Migrate() changed schema_migrations:\nbefore=%q\nafter=%q", before, after)
	}
	if got := countRows(t, pool, "SELECT count(*) FROM schema_migrations"); got != 5 {
		t.Fatalf("schema_migrations rows after second run = %d, want 5", got)
	}
}

func TestMigrate_ConcurrentStartersBothSucceed(t *testing.T) {
	schema, dsn := newTestSchema(t)
	poolA := openScopedPool(t, schema, dsn)
	poolB := openScopedPool(t, schema, dsn)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	start := make(chan struct{})
	errs := make(chan error, 2)
	for _, pool := range []*pgxpool.Pool{poolA, poolB} {
		go func(p *pgxpool.Pool) {
			<-start
			errs <- postgres.Migrate(ctx, p, migrations.FS)
		}(pool)
	}
	close(start)

	for i := 0; i < 2; i++ {
		if err := <-errs; err != nil {
			t.Errorf("concurrent Migrate() error = %v", err)
		}
	}
	if got := countRows(t, poolA, "SELECT count(*) FROM schema_migrations"); got != 5 {
		t.Fatalf("schema_migrations rows = %d, want 5", got)
	}
	if got := countRows(t, poolB, "SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = 'orders'"); got != 1 {
		t.Fatalf("orders table count = %d, want 1", got)
	}
}

func TestMigrate_AdvisoryLockSerializesSlowMigration(t *testing.T) {
	schema, dsn := newTestSchema(t)
	poolA := openScopedPool(t, schema, dsn)
	poolB := openScopedPool(t, schema, dsn)

	fsys := fstest.MapFS{
		"0001_slow.sql": &fstest.MapFile{Data: []byte(
			"CREATE TABLE slow_t (id INT);\nSELECT pg_sleep(0.4);\n")},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	start := make(chan struct{})
	errs := make(chan error, 2)
	started := time.Now()
	for _, pool := range []*pgxpool.Pool{poolA, poolB} {
		go func(p *pgxpool.Pool) {
			<-start
			errs <- postgres.Migrate(ctx, p, fsys)
		}(pool)
	}
	close(start)
	for i := 0; i < 2; i++ {
		if err := <-errs; err != nil {
			t.Errorf("concurrent Migrate() error = %v", err)
		}
	}
	if elapsed := time.Since(started); elapsed < 350*time.Millisecond {
		t.Errorf("migrations finished in %v; expected the slow migration to overlap the second starter", elapsed)
	}
	if got := countRows(t, poolA, "SELECT count(*) FROM schema_migrations"); got != 1 {
		t.Fatalf("schema_migrations rows = %d, want 1 (second starter must observe the first)", got)
	}
	if got := countRows(t, poolA, "SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = 'slow_t'"); got != 1 {
		t.Fatalf("slow_t table count = %d, want 1", got)
	}
}

func TestMigrate_BadMigrationRollsBack(t *testing.T) {
	pool := newScopedPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	fsys := fstest.MapFS{
		"0001_good.sql": &fstest.MapFile{Data: []byte("CREATE TABLE good_t (id INT);")},
		"0002_bad.sql": &fstest.MapFile{Data: []byte(
			"CREATE TABLE bad_partial (id INT);\nSELECT * FROM missing_table;\n")},
	}
	err := postgres.Migrate(ctx, pool, fsys)
	if err == nil {
		t.Fatal("Migrate() error = nil, want failure for bad migration")
	}
	if !strings.Contains(err.Error(), "0002_bad.sql") {
		t.Fatalf("error = %q, want it to name 0002_bad.sql", err.Error())
	}
	if got := countRows(t, pool, "SELECT count(*) FROM schema_migrations"); got != 1 {
		t.Fatalf("schema_migrations rows = %d, want 1 (0002 must not be recorded)", got)
	}
	if got := countRows(t, pool, "SELECT count(*) FROM schema_migrations WHERE version = 2"); got != 0 {
		t.Fatalf("version 2 recorded after failed migration")
	}
	if got := countRows(t, pool, "SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = 'good_t'"); got != 1 {
		t.Errorf("good_t was not applied before the failure")
	}
	if got := countRows(t, pool, "SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = 'bad_partial'"); got != 0 {
		t.Errorf("bad_partial exists; the failed migration was not rolled back")
	}

	// A corrected 0002 applies on the next run.
	fixed := fstest.MapFS{
		"0001_good.sql":  &fstest.MapFile{Data: []byte("CREATE TABLE good_t (id INT);")},
		"0002_fixed.sql": &fstest.MapFile{Data: []byte("CREATE TABLE fixed_t (id INT);")},
	}
	if err := postgres.Migrate(ctx, pool, fixed); err != nil {
		t.Fatalf("Migrate() with corrected migration error = %v", err)
	}
	if got := countRows(t, pool, "SELECT count(*) FROM schema_migrations"); got != 2 {
		t.Fatalf("schema_migrations rows after retry = %d, want 2", got)
	}
}

func TestMigrate_RejectsDuplicateVersionsBeforeTouchingDB(t *testing.T) {
	pool := newScopedPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	fsys := fstest.MapFS{
		"0001_a.sql": &fstest.MapFile{Data: []byte("CREATE TABLE a_t (id INT);")},
		"0001_b.sql": &fstest.MapFile{Data: []byte("CREATE TABLE b_t (id INT);")},
	}
	err := postgres.Migrate(ctx, pool, fsys)
	if err == nil || !strings.Contains(err.Error(), "duplicate migration version") {
		t.Fatalf("Migrate() error = %v, want duplicate version error", err)
	}
	if got := countRows(t, pool, `SELECT count(*) FROM information_schema.tables
		WHERE table_schema = current_schema() AND table_name IN ('a_t', 'b_t', 'schema_migrations')`); got != 0 {
		t.Fatalf("tables created despite invalid migration set: count = %d", got)
	}
}

func TestSchema_EnforcesCoreInvariants(t *testing.T) {
	pool := newScopedPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := postgres.Migrate(ctx, pool, migrations.FS); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, query, args...); err != nil {
			t.Fatalf("exec %q: %v", query, err)
		}
	}
	returningID := func(query string, args ...any) string {
		t.Helper()
		var id string
		if err := pool.QueryRow(ctx, query, args...).Scan(&id); err != nil {
			t.Fatalf("query %q: %v", query, err)
		}
		return id
	}

	cityID := returningID(`INSERT INTO cities (name) VALUES ('test-city') RETURNING id::text`)
	customerID := returningID(`INSERT INTO customers (city_id, name) VALUES ($1, 'cust') RETURNING id::text`, cityID)
	restaurantID := returningID(`INSERT INTO restaurants (city_id, name, lat, lng) VALUES ($1, 'rest', 0, 0) RETURNING id::text`, cityID)
	riderID := returningID(`INSERT INTO riders (city_id, capacity) VALUES ($1, 1) RETURNING id::text`, cityID)

	// capacity > 0
	if _, err := pool.Exec(ctx, `INSERT INTO riders (city_id, capacity) VALUES ($1, 0)`, cityID); !isPgErr(err, "23514") {
		t.Errorf("capacity 0 insert error = %v, want check violation 23514", err)
	}

	newOrder := func(key string) string {
		return returningID(`INSERT INTO orders
			(city_id, restaurant_id, customer_id, idempotency_key, request_hash, status, total,
			 delivery_lat, delivery_lng, payment_due_at)
			VALUES ($1, $2, $3, $4, 'hash', 'READY', 10, 0, 0, now() + interval '15 minutes')
			RETURNING id::text`, cityID, restaurantID, customerID, key)
	}
	order1 := newOrder("key-1")
	order2 := newOrder("key-2")

	// UNIQUE (customer_id, idempotency_key)
	if _, err := pool.Exec(ctx, `INSERT INTO orders
		(city_id, restaurant_id, customer_id, idempotency_key, request_hash, status, total,
		 delivery_lat, delivery_lng, payment_due_at)
		VALUES ($1, $2, $3, 'key-1', 'other', 'PLACED', 5, 0, 0, now())`,
		cityID, restaurantID, customerID); !isPgErr(err, "23505") {
		t.Errorf("duplicate idempotency key error = %v, want unique violation 23505", err)
	}

	// One active offer per order.
	exec(`INSERT INTO offers (order_id, rider_id, status, expires_at)
		VALUES ($1, $2, 'OFFERED', now() + interval '30 seconds')`, order1, riderID)
	if _, err := pool.Exec(ctx, `INSERT INTO offers (order_id, rider_id, status, expires_at)
		VALUES ($1, $2, 'OFFERED', now() + interval '30 seconds')`, order1, riderID); !isPgErr(err, "23505") {
		t.Errorf("second OFFERED offer error = %v, want unique violation 23505", err)
	}

	// One active assignment per order.
	assignment1 := returningID(`INSERT INTO assignments
		(order_id, rider_id, fencing_token, status, lease_expires_at)
		VALUES ($1, $2, 1, 'ACTIVE', now() + interval '15 minutes') RETURNING id::text`, order1, riderID)
	if _, err := pool.Exec(ctx, `INSERT INTO assignments
		(order_id, rider_id, fencing_token, status, lease_expires_at)
		VALUES ($1, $2, 2, 'ACTIVE', now() + interval '15 minutes')`, order1, riderID); !isPgErr(err, "23505") {
		t.Errorf("second ACTIVE assignment error = %v, want unique violation 23505", err)
	}

	// active_assignment_id can only point at an assignment of the same order.
	if _, err := pool.Exec(ctx, `UPDATE orders SET active_assignment_id = $1 WHERE id = $2`, assignment1, order2); !isPgErr(err, "23503") {
		t.Errorf("cross-order active_assignment_id error = %v, want foreign key violation 23503", err)
	}
	exec(`UPDATE orders SET active_assignment_id = $1 WHERE id = $2`, assignment1, order1)
}

func snapshotMigrations(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, err := pool.Query(ctx, `SELECT version, name, applied_at::text
		FROM schema_migrations ORDER BY version`)
	if err != nil {
		t.Fatalf("snapshot schema_migrations: %v", err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var version int
		var name, appliedAt string
		if err := rows.Scan(&version, &name, &appliedAt); err != nil {
			t.Fatalf("scan schema_migrations: %v", err)
		}
		b.WriteString(strings.Join([]string{strconv.Itoa(version), name, appliedAt}, "|"))
		b.WriteString("\n")
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate schema_migrations: %v", err)
	}
	return b.String()
}

func queryStrings(t *testing.T, pool *pgxpool.Pool, query string) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, err := pool.Query(ctx, query)
	if err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatalf("scan %q: %v", query, err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate %q: %v", query, err)
	}
	return out
}
