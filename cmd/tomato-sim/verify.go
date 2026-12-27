package main

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type invariantCheck struct {
	Name       string
	Violations int
	Detail     string
}

type runCounts struct {
	OrdersDelivered   int
	TotalOffers       int
	OffersAccepted    int
	OffersExpired     int
	OffersRevoked     int
	TotalAssignments  int
	AssignCompleted   int
	AssignRevoked     int
	WebhookApplied    int
	PaymentsApplied   int
	OutboxReceived    int
	OutboxRiderRevoke int
}

type verificationReport struct {
	Checks         []invariantCheck
	GlobalStatuses map[string]int
	Run            runCounts
}

func (r verificationReport) failedChecks() []invariantCheck {
	var failed []invariantCheck
	for _, c := range r.Checks {
		if c.Violations > 0 {
			failed = append(failed, c)
		}
	}
	return failed
}

// verifyInvariants runs every global PLAN §5 invariant and every per-run
// completeness check inside a single RepeatableRead, ReadOnly Postgres
// transaction so all assertions inspect one consistent snapshot and can never
// modify database state.
func verifyInvariants(ctx context.Context, pool *pgxpool.Pool, res simResult) (verificationReport, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return verificationReport{}, fmt.Errorf("begin read-only snapshot tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	report := verificationReport{
		GlobalStatuses: make(map[string]int),
	}

	// Collect global status breakdown first for exact reporting.
	rows, err := tx.Query(ctx, `SELECT status, count(*) FROM orders GROUP BY status ORDER BY status`)
	if err != nil {
		return report, fmt.Errorf("query orders by status: %w", err)
	}
	for rows.Next() {
		var status string
		var cnt int
		if err := rows.Scan(&status, &cnt); err != nil {
			rows.Close()
			return report, fmt.Errorf("scan orders by status: %w", err)
		}
		report.GlobalStatuses[status] = cnt
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return report, fmt.Errorf("iterate orders by status: %w", err)
	}
	rows.Close()

	// 1. Verify PLAN §5 DDL constraints and partial unique indexes exist.
	constraintCheck, err := checkSchemaConstraints(ctx, tx)
	if err != nil {
		return report, err
	}
	report.Checks = append(report.Checks, constraintCheck)

	// 2. Global PLAN §5 data invariants across the entire database.
	globalQueries := []struct {
		name  string
		query string
	}{
		{
			name:  "no_orders_left_ready_global",
			query: `SELECT count(*) FROM orders WHERE status = 'READY'`,
		},
		{
			name: "one_active_assignment_per_order",
			query: `
SELECT count(*) FROM (
  SELECT order_id FROM assignments WHERE status = 'ACTIVE' GROUP BY order_id HAVING count(*) > 1
) s`,
		},
		{
			name: "one_active_offer_per_order",
			query: `
SELECT count(*) FROM (
  SELECT order_id FROM offers WHERE status = 'OFFERED' GROUP BY order_id HAVING count(*) > 1
) s`,
		},
		{
			name: "orders_active_assignment_consistency",
			query: `
SELECT (
  (SELECT count(*) FROM orders WHERE status IN ('PLACED','ACCEPTED','CANCELLED') AND active_assignment_id IS NOT NULL) +
  (SELECT count(*) FROM orders o WHERE o.active_assignment_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM assignments a WHERE a.id = o.active_assignment_id AND a.order_id = o.id
  )) +
  (SELECT count(*) FROM orders o WHERE o.status = 'DELIVERED' AND NOT EXISTS (
    SELECT 1 FROM assignments a WHERE a.id = o.active_assignment_id AND a.order_id = o.id AND a.status = 'COMPLETED'
  )) +
  (SELECT count(*) FROM orders o WHERE o.status = 'PICKED_UP' AND NOT EXISTS (
    SELECT 1 FROM assignments a WHERE a.id = o.active_assignment_id AND a.order_id = o.id AND a.status = 'ACTIVE'
  )) +
  (SELECT count(*) FROM orders o WHERE o.status = 'READY' AND o.active_assignment_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM assignments a WHERE a.id = o.active_assignment_id AND a.order_id = o.id AND a.status = 'ACTIVE'
  )) +
  (SELECT count(*) FROM assignments a JOIN orders o ON o.id = a.order_id
    WHERE a.status = 'ACTIVE' AND o.active_assignment_id IS DISTINCT FROM a.id) +
  (SELECT count(*) FROM orders o
    WHERE EXISTS (SELECT 1 FROM assignments a WHERE a.order_id = o.id AND a.status = 'ACTIVE')
      AND EXISTS (SELECT 1 FROM offers f WHERE f.order_id = o.id AND f.status = 'OFFERED')) +
  (SELECT count(*) FROM orders o JOIN assignments a ON a.id = o.active_assignment_id AND a.order_id = o.id
    WHERE o.fencing_token < 1 OR o.fencing_token <> a.fencing_token) +
  (SELECT count(*) FROM (
    SELECT order_id, fencing_token FROM assignments GROUP BY order_id, fencing_token HAVING count(*) > 1
  ) dup_tok) +
  (SELECT count(*) FROM (
    SELECT order_id FROM assignments WHERE status = 'COMPLETED' GROUP BY order_id HAVING count(*) > 1
  ) dup_comp)
)`,
		},
		{
			name: "terminal_orders_no_active_work",
			query: `
SELECT (
  (SELECT count(*) FROM offers f JOIN orders o ON o.id = f.order_id
    WHERE o.status IN ('DELIVERED','CANCELLED') AND f.status = 'OFFERED') +
  (SELECT count(*) FROM assignments a JOIN orders o ON o.id = a.order_id
    WHERE o.status IN ('DELIVERED','CANCELLED') AND a.status = 'ACTIVE')
)`,
		},
		{
			name: "rider_capacity_not_exceeded",
			query: `
SELECT count(*) FROM riders r
WHERE (SELECT count(*) FROM assignments a WHERE a.rider_id = r.id AND a.status = 'ACTIVE') > r.capacity
   OR (
     (SELECT count(*) FROM assignments a WHERE a.rider_id = r.id AND a.status = 'ACTIVE') +
     (SELECT count(*) FROM offers f WHERE f.rider_id = r.id AND f.status = 'OFFERED')
   ) > r.capacity`,
		},
		{
			name: "cross_city_isolation",
			query: `
SELECT (
  (SELECT count(*) FROM orders o JOIN restaurants r ON r.id = o.restaurant_id WHERE o.city_id <> r.city_id) +
  (SELECT count(*) FROM orders o JOIN customers c ON c.id = o.customer_id WHERE o.city_id <> c.city_id) +
  (SELECT count(*) FROM offers f JOIN orders o ON o.id = f.order_id JOIN riders rd ON rd.id = f.rider_id WHERE o.city_id <> rd.city_id) +
  (SELECT count(*) FROM assignments a JOIN orders o ON o.id = a.order_id JOIN riders rd ON rd.id = a.rider_id WHERE o.city_id <> rd.city_id)
)`,
		},
		{
			name: "offer_lifecycle_integrity",
			query: `
SELECT count(*) FROM offers
WHERE (status = 'OFFERED' AND (accepted_at IS NOT NULL OR ended_at IS NOT NULL OR revoke_reason IS NOT NULL))
   OR (status = 'ACCEPTED' AND (accepted_at IS NULL OR ended_at IS NULL OR revoke_reason IS NOT NULL))
   OR (status = 'EXPIRED' AND (accepted_at IS NOT NULL OR ended_at IS NULL OR revoke_reason IS NOT NULL))
   OR (status = 'REVOKED' AND (accepted_at IS NOT NULL OR ended_at IS NULL OR revoke_reason IS NULL))`,
		},
		{
			name: "assignment_lifecycle_integrity",
			query: `
SELECT count(*) FROM assignments
WHERE (status = 'ACTIVE' AND ended_at IS NOT NULL)
   OR (status IN ('COMPLETED','REVOKED') AND ended_at IS NULL)`,
		},
		{
			name: "order_timestamp_integrity",
			query: `
SELECT count(*) FROM orders
WHERE (status = 'PLACED' AND (accepted_at IS NOT NULL OR ready_at IS NOT NULL OR picked_up_at IS NOT NULL OR delivered_at IS NOT NULL OR cancelled_at IS NOT NULL OR cancel_reason IS NOT NULL))
   OR (status = 'ACCEPTED' AND (accepted_at IS NULL OR ready_at IS NOT NULL OR picked_up_at IS NOT NULL OR delivered_at IS NOT NULL OR cancelled_at IS NOT NULL OR cancel_reason IS NOT NULL))
   OR (status = 'READY' AND (accepted_at IS NULL OR ready_at IS NULL OR picked_up_at IS NOT NULL OR delivered_at IS NOT NULL OR cancelled_at IS NOT NULL OR cancel_reason IS NOT NULL))
   OR (status = 'PICKED_UP' AND (accepted_at IS NULL OR ready_at IS NULL OR picked_up_at IS NULL OR delivered_at IS NOT NULL OR cancelled_at IS NOT NULL OR cancel_reason IS NOT NULL))
   OR (status = 'DELIVERED' AND (accepted_at IS NULL OR ready_at IS NULL OR picked_up_at IS NULL OR delivered_at IS NULL OR cancelled_at IS NOT NULL OR cancel_reason IS NOT NULL))
   OR (status = 'CANCELLED' AND (cancelled_at IS NULL OR cancel_reason IS NULL OR delivered_at IS NOT NULL))
   OR (accepted_at IS NOT NULL AND accepted_at < placed_at)
   OR (ready_at IS NOT NULL AND accepted_at IS NOT NULL AND ready_at < accepted_at)
   OR (picked_up_at IS NOT NULL AND ready_at IS NOT NULL AND picked_up_at < ready_at)
   OR (delivered_at IS NOT NULL AND picked_up_at IS NOT NULL AND delivered_at < picked_up_at)`,
		},
		{
			name: "payment_webhook_integrity",
			query: `
SELECT (
  (SELECT count(*) FROM webhook_events WHERE duplicate_count < 0) +
  (SELECT count(*) FROM webhook_events we WHERE we.outcome = 'APPLIED' AND NOT EXISTS (
    SELECT 1 FROM payments p WHERE p.event_id = we.event_id
  )) +
  (SELECT count(*) FROM payments p LEFT JOIN webhook_events we ON we.event_id = p.event_id
    WHERE we.event_id IS NULL OR we.outcome <> 'APPLIED' OR (we.order_id IS NOT NULL AND we.order_id <> p.order_id::text)) +
  (SELECT count(*) FROM payments p JOIN orders o ON o.id = p.order_id
    WHERE p.amount_matches IS DISTINCT FROM (p.amount = o.total))
)`,
		},
		{
			name: "idempotency_uniqueness",
			query: `
SELECT count(*) FROM (
  SELECT customer_id, idempotency_key FROM orders GROUP BY customer_id, idempotency_key HAVING count(*) > 1
) dup`,
		},
	}

	for _, gq := range globalQueries {
		var violations int
		if err := tx.QueryRow(ctx, gq.query).Scan(&violations); err != nil {
			return report, fmt.Errorf("run invariant %s: %w", gq.name, err)
		}
		report.Checks = append(report.Checks, invariantCheck{Name: gq.name, Violations: violations})
	}

	// 3. Per-run strict checks against every expected rider and order created
	// during this run (so an empty DB or unrelated rows can never side-pass).
	ridersCheck, err := checkRunRiders(ctx, tx, res)
	if err != nil {
		return report, err
	}
	report.Checks = append(report.Checks, ridersCheck)

	ordersCheck, counts, err := checkRunOrders(ctx, tx, res)
	if err != nil {
		return report, err
	}
	report.Checks = append(report.Checks, ordersCheck)
	report.Run = counts

	if err := tx.Commit(ctx); err != nil {
		return report, fmt.Errorf("commit read-only snapshot tx: %w", err)
	}

	if failed := report.failedChecks(); len(failed) > 0 {
		names := make([]string, 0, len(failed))
		for _, f := range failed {
			names = append(names, fmt.Sprintf("%s=%d", f.Name, f.Violations))
		}
		return report, fmt.Errorf("invariant check(s) failed: %s", strings.Join(names, ", "))
	}
	return report, nil
}

func checkSchemaConstraints(ctx context.Context, tx pgx.Tx) (invariantCheck, error) {
	var missing []string
	// Query pg_class/pg_index directly instead of the pg_indexes view so
	// pg_get_indexdef is never evaluated on unrelated schemas that may be
	// dropped concurrently by parallel tests.
	for _, idx := range []struct {
		table    string
		name     string
		wantPred string
		wantCol  string
	}{
		{
			table:    "assignments",
			name:     "one_active_assignment_per_order",
			wantPred: "(status = 'ACTIVE'::text)",
			wantCol:  "order_id",
		},
		{
			table:    "offers",
			name:     "one_active_offer_per_order",
			wantPred: "(status = 'OFFERED'::text)",
			wantCol:  "order_id",
		},
	} {
		var (
			indexOID  uint32
			indUnique bool
			indValid  bool
			indReady  bool
			cols      []string
		)
		err := tx.QueryRow(ctx, `
SELECT
  idx.oid,
  i.indisunique,
  i.indisvalid,
  i.indisready,
  COALESCE((
    SELECT array_agg(a.attname::text ORDER BY k.ord)
    FROM unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
    JOIN pg_attribute a ON a.attrelid = tbl.oid AND a.attnum = k.attnum
  ), ARRAY[]::text[])
FROM pg_class idx
JOIN pg_namespace n ON n.oid = idx.relnamespace
JOIN pg_index i ON i.indexrelid = idx.oid
JOIN pg_class tbl ON tbl.oid = i.indrelid
WHERE n.nspname = current_schema()
  AND tbl.relname = $1
  AND idx.relname = $2`, idx.table, idx.name).Scan(&indexOID, &indUnique, &indValid, &indReady, &cols)
		if err != nil {
			if err == pgx.ErrNoRows {
				missing = append(missing, "index:"+idx.name)
				continue
			}
			return invariantCheck{}, fmt.Errorf("check unique index %s: %w", idx.name, err)
		}
		var pred *string
		if err := tx.QueryRow(ctx, `SELECT pg_get_expr(indpred, indrelid) FROM pg_index WHERE indexrelid = $1`, indexOID).Scan(&pred); err != nil {
			return invariantCheck{}, fmt.Errorf("check unique index %s predicate: %w", idx.name, err)
		}
		if !indUnique || !indValid || !indReady || len(cols) != 1 || cols[0] != idx.wantCol || pred == nil || *pred != idx.wantPred {
			missing = append(missing, "index:"+idx.name)
		}
	}
	for _, con := range []struct {
		table string
		name  string
		ctype string
	}{
		{table: "assignments", name: "assignments_id_order_uk", ctype: "u"},
		{table: "orders", name: "orders_active_assignment_fk", ctype: "f"},
		{table: "webhook_events", name: "webhook_events_pkey", ctype: "p"},
	} {
		var ok bool
		if err := tx.QueryRow(ctx, `
SELECT EXISTS (
  SELECT 1
  FROM pg_constraint c
  JOIN pg_class t ON t.oid = c.conrelid
  JOIN pg_namespace n ON n.oid = t.relnamespace
  WHERE n.nspname = current_schema()
    AND t.relname = $1
    AND c.conname = $2
    AND c.contype = $3::"char"
)`, con.table, con.name, con.ctype).Scan(&ok); err != nil {
			return invariantCheck{}, fmt.Errorf("check constraint %s.%s: %w", con.table, con.name, err)
		}
		if !ok {
			missing = append(missing, "constraint:"+con.table+"."+con.name)
		}
	}
	var hasIdemUnique bool
	if err := tx.QueryRow(ctx, `
SELECT EXISTS (
  SELECT 1
  FROM pg_constraint c
  JOIN pg_class t ON t.oid = c.conrelid
  JOIN pg_namespace n ON n.oid = t.relnamespace
  WHERE n.nspname = current_schema()
    AND t.relname = 'orders'
    AND c.contype = 'u'
    AND (
      SELECT array_agg(a.attname::text ORDER BY a.attname::text)
      FROM unnest(c.conkey) AS k(attnum)
      JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
    ) = ARRAY['customer_id','idempotency_key']
)`).Scan(&hasIdemUnique); err != nil {
		return invariantCheck{}, fmt.Errorf("check orders(customer_id, idempotency_key) unique constraint: %w", err)
	}
	if !hasIdemUnique {
		missing = append(missing, "constraint:orders(customer_id,idempotency_key)")
	}
	return invariantCheck{
		Name:       "schema_constraints_present",
		Violations: len(missing),
		Detail:     strings.Join(missing, ","),
	}, nil
}

func checkRunRiders(ctx context.Context, tx pgx.Tx, res simResult) (invariantCheck, error) {
	ids := make([]string, len(res.Riders))
	for i, r := range res.Riders {
		ids[i] = r.ID
	}
	var bad int
	if err := tx.QueryRow(ctx, `
SELECT count(*)
FROM unnest($1::uuid[]) AS expected(id)
LEFT JOIN riders r ON r.id = expected.id
WHERE r.id IS NULL
   OR r.city_id::text <> $2
   OR r.capacity <> $3`, ids, res.CityID, res.RiderCapacity).Scan(&bad); err != nil {
		return invariantCheck{}, fmt.Errorf("verify run riders: %w", err)
	}
	return invariantCheck{
		Name:       "run_riders_exact",
		Violations: bad,
		Detail:     fmt.Sprintf("checked=%d", len(ids)),
	}, nil
}

func checkRunOrders(ctx context.Context, tx pgx.Tx, res simResult) (invariantCheck, runCounts, error) {
	var counts runCounts
	if len(res.Orders) == 0 {
		return invariantCheck{Name: "run_orders_exact", Violations: 1, Detail: "no orders recorded in run"}, counts, nil
	}

	expByID := make(map[string]*expectedOrder, len(res.Orders))
	orderIDs := make([]string, len(res.Orders))
	for i, ord := range res.Orders {
		orderIDs[i] = ord.OrderID
		expByID[ord.OrderID] = ord
	}

	type dbOrderRow struct {
		id                 string
		cityID             string
		restaurantID       string
		customerID         string
		idemKey            string
		status             string
		cancelReason       *string
		totalText          string
		fencingToken       int64
		activeAssignmentID *string
		placedAt           time.Time
		acceptedAt         *time.Time
		readyAt            *time.Time
		pickedUpAt         *time.Time
		deliveredAt        *time.Time
		cancelledAt        *time.Time
		hasDispatchState   bool
		itemCount          int
		itemTotalText      string
	}
	dbOrders := make(map[string]dbOrderRow, len(orderIDs))
	rows, err := tx.Query(ctx, `
SELECT
  o.id,
  o.city_id,
  o.restaurant_id,
  o.customer_id,
  o.idempotency_key,
  o.status,
  o.cancel_reason,
  o.total::text,
  o.fencing_token,
  o.active_assignment_id,
  o.placed_at,
  o.accepted_at,
  o.ready_at,
  o.picked_up_at,
  o.delivered_at,
  o.cancelled_at,
  EXISTS (SELECT 1 FROM dispatch_state ds WHERE ds.order_id = o.id),
  (SELECT count(*) FROM order_items oi WHERE oi.order_id = o.id),
  COALESCE((SELECT sum(oi.qty * oi.unit_price)::text FROM order_items oi WHERE oi.order_id = o.id), '0.00')
FROM orders o
WHERE o.id = ANY($1::uuid[])`, orderIDs)
	if err != nil {
		return invariantCheck{}, counts, fmt.Errorf("query run orders: %w", err)
	}
	for rows.Next() {
		var r dbOrderRow
		if err := rows.Scan(
			&r.id, &r.cityID, &r.restaurantID, &r.customerID, &r.idemKey,
			&r.status, &r.cancelReason, &r.totalText, &r.fencingToken, &r.activeAssignmentID,
			&r.placedAt, &r.acceptedAt, &r.readyAt, &r.pickedUpAt, &r.deliveredAt, &r.cancelledAt,
			&r.hasDispatchState, &r.itemCount, &r.itemTotalText,
		); err != nil {
			rows.Close()
			return invariantCheck{}, counts, fmt.Errorf("scan run order: %w", err)
		}
		dbOrders[r.id] = r
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return invariantCheck{}, counts, fmt.Errorf("iterate run orders: %w", err)
	}
	rows.Close()

	// Bulk-load offers, assignments, webhook events, payments, and outbox rows for all run orders.
	type offerAgg struct {
		total, offered, accepted, expired, revoked int
		acceptedRider                              *string
	}
	offersByOrder := make(map[string]offerAgg, len(orderIDs))
	orows, err := tx.Query(ctx, `
SELECT
  order_id,
  count(*),
  count(*) FILTER (WHERE status = 'OFFERED'),
  count(*) FILTER (WHERE status = 'ACCEPTED'),
  count(*) FILTER (WHERE status = 'EXPIRED'),
  count(*) FILTER (WHERE status = 'REVOKED'),
  max(rider_id::text) FILTER (WHERE status = 'ACCEPTED')
FROM offers
WHERE order_id = ANY($1::uuid[])
GROUP BY order_id`, orderIDs)
	if err != nil {
		return invariantCheck{}, counts, fmt.Errorf("query run offers: %w", err)
	}
	for orows.Next() {
		var oid string
		var a offerAgg
		if err := orows.Scan(&oid, &a.total, &a.offered, &a.accepted, &a.expired, &a.revoked, &a.acceptedRider); err != nil {
			orows.Close()
			return invariantCheck{}, counts, fmt.Errorf("scan run offers: %w", err)
		}
		offersByOrder[oid] = a
		counts.TotalOffers += a.total
		counts.OffersAccepted += a.accepted
		counts.OffersExpired += a.expired
		counts.OffersRevoked += a.revoked
	}
	if err := orows.Err(); err != nil {
		orows.Close()
		return invariantCheck{}, counts, fmt.Errorf("iterate run offers: %w", err)
	}
	orows.Close()

	type assignAgg struct {
		total, active, completed, revoked int
		completedID                       *string
		completedRider                    *string
		completedToken                    *int64
	}
	assignsByOrder := make(map[string]assignAgg, len(orderIDs))
	arows, err := tx.Query(ctx, `
SELECT
  order_id,
  count(*),
  count(*) FILTER (WHERE status = 'ACTIVE'),
  count(*) FILTER (WHERE status = 'COMPLETED'),
  count(*) FILTER (WHERE status = 'REVOKED'),
  max(id::text) FILTER (WHERE status = 'COMPLETED'),
  max(rider_id::text) FILTER (WHERE status = 'COMPLETED'),
  max(fencing_token) FILTER (WHERE status = 'COMPLETED')
FROM assignments
WHERE order_id = ANY($1::uuid[])
GROUP BY order_id`, orderIDs)
	if err != nil {
		return invariantCheck{}, counts, fmt.Errorf("query run assignments: %w", err)
	}
	for arows.Next() {
		var oid string
		var a assignAgg
		if err := arows.Scan(&oid, &a.total, &a.active, &a.completed, &a.revoked, &a.completedID, &a.completedRider, &a.completedToken); err != nil {
			arows.Close()
			return invariantCheck{}, counts, fmt.Errorf("scan run assignments: %w", err)
		}
		assignsByOrder[oid] = a
		counts.TotalAssignments += a.total
		counts.AssignCompleted += a.completed
		counts.AssignRevoked += a.revoked
	}
	if err := arows.Err(); err != nil {
		arows.Close()
		return invariantCheck{}, counts, fmt.Errorf("iterate run assignments: %w", err)
	}
	arows.Close()

	eventIDs := make([]string, len(res.Orders))
	for i, ord := range res.Orders {
		eventIDs[i] = ord.EventID
	}
	type webhookRow struct {
		eventType string
		orderID   *string
		outcome   string
		dupCount  int
	}
	webhooksByID := make(map[string]webhookRow, len(eventIDs))
	wrows, err := tx.Query(ctx, `
SELECT event_id, type, order_id, outcome, duplicate_count
FROM webhook_events
WHERE event_id = ANY($1::text[])`, eventIDs)
	if err != nil {
		return invariantCheck{}, counts, fmt.Errorf("query run webhook_events: %w", err)
	}
	for wrows.Next() {
		var eid string
		var w webhookRow
		if err := wrows.Scan(&eid, &w.eventType, &w.orderID, &w.outcome, &w.dupCount); err != nil {
			wrows.Close()
			return invariantCheck{}, counts, fmt.Errorf("scan run webhook_event: %w", err)
		}
		webhooksByID[eid] = w
		if w.outcome == "APPLIED" {
			counts.WebhookApplied++
		}
	}
	if err := wrows.Err(); err != nil {
		wrows.Close()
		return invariantCheck{}, counts, fmt.Errorf("iterate run webhook_events: %w", err)
	}
	wrows.Close()

	type paymentRow struct {
		eventID       string
		orderID       string
		amountText    string
		amountMatches bool
	}
	paymentsByOrder := make(map[string][]paymentRow, len(orderIDs))
	prows, err := tx.Query(ctx, `
SELECT event_id, order_id, amount::text, amount_matches
FROM payments
WHERE order_id = ANY($1::uuid[])`, orderIDs)
	if err != nil {
		return invariantCheck{}, counts, fmt.Errorf("query run payments: %w", err)
	}
	for prows.Next() {
		var p paymentRow
		if err := prows.Scan(&p.eventID, &p.orderID, &p.amountText, &p.amountMatches); err != nil {
			prows.Close()
			return invariantCheck{}, counts, fmt.Errorf("scan run payment: %w", err)
		}
		paymentsByOrder[p.orderID] = append(paymentsByOrder[p.orderID], p)
		counts.PaymentsApplied++
	}
	if err := prows.Err(); err != nil {
		prows.Close()
		return invariantCheck{}, counts, fmt.Errorf("iterate run payments: %w", err)
	}
	prows.Close()

	type outboxAgg struct {
		received, receivedMatchRest, cancelled, refund, riderRevoked int
	}
	outboxByOrder := make(map[string]outboxAgg, len(orderIDs))
	bxrows, err := tx.Query(ctx, `
SELECT
  o.id,
  count(*) FILTER (WHERE n.type = 'RESTAURANT_ORDER_RECEIVED'),
  count(*) FILTER (WHERE n.type = 'RESTAURANT_ORDER_RECEIVED' AND n.recipient_type = 'restaurant' AND n.recipient_id = o.restaurant_id),
  count(*) FILTER (WHERE n.type = 'RESTAURANT_ORDER_CANCELLED'),
  count(*) FILTER (WHERE n.type = 'CUSTOMER_REFUND_REQUESTED'),
  count(*) FILTER (WHERE n.type = 'RIDER_ORDER_REVOKED')
FROM orders o
LEFT JOIN notifications_outbox n ON n.payload->>'order_id' = o.id::text
WHERE o.id = ANY($1::uuid[])
GROUP BY o.id`, orderIDs)
	if err != nil {
		return invariantCheck{}, counts, fmt.Errorf("query run outbox: %w", err)
	}
	for bxrows.Next() {
		var oid string
		var a outboxAgg
		if err := bxrows.Scan(&oid, &a.received, &a.receivedMatchRest, &a.cancelled, &a.refund, &a.riderRevoked); err != nil {
			bxrows.Close()
			return invariantCheck{}, counts, fmt.Errorf("scan run outbox: %w", err)
		}
		outboxByOrder[oid] = a
		counts.OutboxReceived += a.received
		counts.OutboxRiderRevoke += a.riderRevoked
	}
	if err := bxrows.Err(); err != nil {
		bxrows.Close()
		return invariantCheck{}, counts, fmt.Errorf("iterate run outbox: %w", err)
	}
	bxrows.Close()

	var (
		violations int
		samples    []string
	)
	record := func(msg string) {
		violations++
		if len(samples) < 5 {
			samples = append(samples, msg)
		}
	}

	for _, exp := range res.Orders {
		o, ok := dbOrders[exp.OrderID]
		if !ok {
			record(fmt.Sprintf("order %s missing", exp.OrderID))
			continue
		}
		if o.status == "DELIVERED" {
			counts.OrdersDelivered++
		} else {
			record(fmt.Sprintf("order %s status=%s want DELIVERED", exp.OrderID, o.status))
		}
		totalCents, err := parseCentsText(o.totalText)
		if err != nil || totalCents != exp.TotalCents {
			record(fmt.Sprintf("order %s total=%s want %s", exp.OrderID, o.totalText, formatCents(exp.TotalCents)))
		}
		itemTotalCents, err := parseCentsText(o.itemTotalText)
		if err != nil || o.itemCount != exp.ItemCount || itemTotalCents != exp.TotalCents {
			record(fmt.Sprintf("order %s items=(%d,%s) want (%d,%s)", exp.OrderID, o.itemCount, o.itemTotalText, exp.ItemCount, formatCents(exp.TotalCents)))
		}
		if o.cityID != exp.CityID || o.restaurantID != exp.RestaurantID || o.customerID != exp.CustomerID || o.idemKey != exp.IdempotencyKey {
			record(fmt.Sprintf("order %s metadata mismatch", exp.OrderID))
		}
		if o.cancelReason != nil || o.cancelledAt != nil {
			record(fmt.Sprintf("order %s unexpectedly cancelled", exp.OrderID))
		}
		if o.acceptedAt == nil || o.readyAt == nil || o.pickedUpAt == nil || o.deliveredAt == nil ||
			o.acceptedAt.Before(o.placedAt) || o.readyAt.Before(*o.acceptedAt) ||
			o.pickedUpAt.Before(*o.readyAt) || o.deliveredAt.Before(*o.pickedUpAt) {
			record(fmt.Sprintf("order %s invalid timestamps", exp.OrderID))
		}
		if !o.hasDispatchState {
			record(fmt.Sprintf("order %s missing dispatch_state", exp.OrderID))
		}

		oa := offersByOrder[exp.OrderID]
		if oa.total < 1 || oa.offered != 0 || oa.accepted != 1 || oa.acceptedRider == nil || *oa.acceptedRider != exp.RiderID {
			record(fmt.Sprintf("order %s offers=%+v want acceptedRider=%s", exp.OrderID, oa, exp.RiderID))
		}

		aa := assignsByOrder[exp.OrderID]
		if aa.total < 1 || aa.active != 0 || aa.completed != 1 ||
			aa.completedID == nil || o.activeAssignmentID == nil || *o.activeAssignmentID != *aa.completedID ||
			aa.completedRider == nil || *aa.completedRider != exp.RiderID ||
			aa.completedToken == nil || o.fencingToken < 1 || *aa.completedToken != o.fencingToken || int64(aa.total) != o.fencingToken {
			record(fmt.Sprintf("order %s assignments=%+v fencing=%d activeID=%v want rider=%s",
				exp.OrderID, aa, o.fencingToken, o.activeAssignmentID, exp.RiderID))
		}

		wh, hasWH := webhooksByID[exp.EventID]
		if !hasWH || wh.eventType != "payment.succeeded" || wh.outcome != "APPLIED" || wh.dupCount != 0 || wh.orderID == nil || *wh.orderID != exp.OrderID {
			record(fmt.Sprintf("order %s webhook=%+v present=%v want APPLIED event=%s", exp.OrderID, wh, hasWH, exp.EventID))
		}

		pays := paymentsByOrder[exp.OrderID]
		if len(pays) != 1 {
			record(fmt.Sprintf("order %s payments count=%d want 1", exp.OrderID, len(pays)))
		} else {
			payCents, perr := parseCentsText(pays[0].amountText)
			if perr != nil || pays[0].eventID != exp.EventID || payCents != exp.TotalCents || !pays[0].amountMatches {
				record(fmt.Sprintf("order %s payment=%+v want event=%s amount=%s matches=true",
					exp.OrderID, pays[0], exp.EventID, formatCents(exp.TotalCents)))
			}
		}

		bx := outboxByOrder[exp.OrderID]
		if bx.received != 1 || bx.receivedMatchRest != 1 || bx.cancelled != 0 || bx.refund != 0 {
			record(fmt.Sprintf("order %s outbox=%+v want 1 RESTAURANT_ORDER_RECEIVED", exp.OrderID, bx))
		}
	}

	return invariantCheck{
		Name:       "run_orders_exact",
		Violations: violations,
		Detail:     strings.Join(samples, "; "),
	}, counts, nil
}

func printReport(w io.Writer, res simResult, rep verificationReport) {
	avgPings := 0.0
	if len(res.Riders) > 0 {
		avgPings = float64(res.TotalPings) / float64(len(res.Riders))
	}
	fmt.Fprintf(w, "tomato-sim: simulation run_id=%s duration=%s orders=%d riders=%d capacity=%d max_rider_concurrency=%d accept_expired_retries=%d\n",
		res.RunID, res.Duration.Round(time.Millisecond), len(res.Orders), len(res.Riders), res.RiderCapacity, res.MaxConcurrentRider, res.AcceptExpiredRetries)
	fmt.Fprintf(w, "tomato-sim: motion total_pings=%d min=%d avg=%.2f max=%d min_distinct_positions=%d total_walked_km=%.3f\n",
		res.TotalPings, res.MinPingsPerRider, avgPings, res.MaxPingsPerRider, res.MinDistinctPositions, res.TotalWalkedKm)
	fmt.Fprintf(w, "tomato-sim: run_db delivered=%d offers(total=%d,accepted=%d,expired=%d,revoked=%d) assignments(total=%d,completed=%d,revoked=%d) webhooks_applied=%d payments=%d outbox(received=%d,rider_revoked=%d)\n",
		rep.Run.OrdersDelivered,
		rep.Run.TotalOffers, rep.Run.OffersAccepted, rep.Run.OffersExpired, rep.Run.OffersRevoked,
		rep.Run.TotalAssignments, rep.Run.AssignCompleted, rep.Run.AssignRevoked,
		rep.Run.WebhookApplied, rep.Run.PaymentsApplied,
		rep.Run.OutboxReceived, rep.Run.OutboxRiderRevoke)

	statuses := make([]string, 0, len(rep.GlobalStatuses))
	for st := range rep.GlobalStatuses {
		statuses = append(statuses, st)
	}
	sort.Strings(statuses)
	parts := make([]string, 0, len(statuses))
	for _, st := range statuses {
		parts = append(parts, fmt.Sprintf("%s=%d", st, rep.GlobalStatuses[st]))
	}
	fmt.Fprintf(w, "tomato-sim: global_orders_by_status %s\n", strings.Join(parts, " "))

	for _, c := range rep.Checks {
		status := "PASS"
		if c.Violations > 0 {
			status = "FAIL"
		}
		if c.Detail != "" {
			fmt.Fprintf(w, "tomato-sim: check %-36s %s violations=%d (%s)\n", c.Name, status, c.Violations, c.Detail)
		} else {
			fmt.Fprintf(w, "tomato-sim: check %-36s %s violations=%d\n", c.Name, status, c.Violations)
		}
	}
}
