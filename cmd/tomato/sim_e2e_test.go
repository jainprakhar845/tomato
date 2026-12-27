package main

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/redis"
)

func buildTomatoSimBinary(t *testing.T) string {
	t.Helper()
	name := "tomato-sim"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	binPath := filepath.Join(t.TempDir(), name)
	args := []string{"build"}
	if buildSimWithRace {
		args = append(args, "-race")
	}
	args = append(args, "-o", binPath, "../tomato-sim")
	cmd := exec.Command("go", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go %v failed: %v\n%s", args, err, out)
	}
	return binPath
}

// TestSimulator_Full200Orders100Riders exercises T28 (G2) end-to-end by
// compiling and running the real cmd/tomato-sim binary against a live role=all
// cmd/tomato server (isolated Postgres schema + real Redis). It lives in
// package cmd/tomato so Go runs it sequentially with E2E tests and avoids
// cross-package contention on Redis dispatch:ready during `go test -race ./...`.
func TestSimulator_Full200Orders100Riders(t *testing.T) {
	binPath := buildTomatoSimBinary(t)

	for _, tc := range []struct {
		name     string
		capacity string
	}{
		{name: "capacity_2_default", capacity: "2"},
		{name: "capacity_1_contention", capacity: "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newE2EStack(t, serveOptions{role: roleAll, workers: 4})
			streamStart := env.streamTail(t)

			// Ensure Redis keys created by tomato-sim (eval city riders, orders,
			// and dispatch stream jobs) are cleaned up after the run even on failure.
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				var cityID string
				if err := env.pool.QueryRow(ctx, `SELECT id FROM cities LIMIT 1`).Scan(&cityID); err != nil {
					return
				}
				rrows, err := env.pool.Query(ctx, `SELECT id FROM riders WHERE city_id = $1`, cityID)
				if err == nil {
					var rids []string
					for rrows.Next() {
						var id string
						if err := rrows.Scan(&id); err == nil {
							rids = append(rids, id)
						}
					}
					rrows.Close()
					env.tracker.trackRiders(cityID, rids...)
				}
				orows, err := env.pool.Query(ctx, `SELECT id FROM orders WHERE city_id = $1`, cityID)
				if err == nil {
					oidSet := make(map[string]struct{})
					var oids []string
					for orows.Next() {
						var id string
						if err := orows.Scan(&id); err == nil {
							oids = append(oids, id)
							oidSet[id] = struct{}{}
						}
					}
					orows.Close()
					env.tracker.trackOrders(oids...)
					if len(oidSet) > 0 {
						msgs, err := env.rdb.XRange(ctx, redis.DispatchReadyStream, streamStart, "+").Result()
						if err == nil {
							var msgIDs []string
							for _, m := range msgs {
								if m.ID == streamStart {
									continue
								}
								if oid, ok := m.Values["order_id"].(string); ok {
									if _, match := oidSet[oid]; match {
										msgIDs = append(msgIDs, m.ID)
									}
								}
							}
							env.tracker.trackMessages(msgIDs...)
						}
					}
				}
			})

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()

			args := []string{
				"--base-url", env.baseURL,
				"--database-url", env.dsn,
				"--webhook-secret", testWebhookSecret,
				"--orders", "200",
				"--riders", "100",
				"--restaurants", "10",
				"--customers", "50",
				"--rider-capacity", tc.capacity,
				"--ping-interval", "400ms",
				"--poll-interval", "100ms",
				"--order-concurrency", "20",
				"--pickup-delay", "15ms",
				"--delivery-delay", "15ms",
				"--max-walk-km", "6.0",
				"--seed", "28",
				"--timeout", "2m30s",
			}
			cmd := exec.CommandContext(ctx, binPath, args...)
			var stdout, stderr bytes.Buffer
			cmd.Stdout = &stdout
			cmd.Stderr = &stderr
			err := cmd.Run()
			t.Logf("tomato-sim stdout:\n%s", stdout.String())
			if stderr.Len() > 0 {
				t.Logf("tomato-sim stderr:\n%s", stderr.String())
			}
			if err != nil {
				t.Fatalf("tomato-sim failed: %v", err)
			}

			out := stdout.String()
			for _, want := range []string{
				"orders=200 riders=100",
				"delivered=200",
				"check no_orders_left_ready_global          PASS violations=0",
				"check run_orders_exact                     PASS violations=0",
				"check rider_capacity_not_exceeded          PASS violations=0",
				"tomato-sim: PASS (all invariants satisfied)",
			} {
				if !strings.Contains(out, want) {
					t.Fatalf("stdout missing %q", want)
				}
			}
			minPings := parseMetricInt(t, out, "min=")
			minDistinct := parseMetricInt(t, out, "min_distinct_positions=")
			if minPings < 2 || minDistinct < 2 {
				t.Fatalf("riders did not move enough during run: min_pings=%d min_distinct_positions=%d (want both >= 2)", minPings, minDistinct)
			}

			// Independent database verification (do not trust simulator stdout alone).
			var (
				deliveredCount int
				readyCount     int
				riderCount     int
				payMatchCount  int
				outboxCount    int
				activeAssigns  int
				activeOffers   int
			)
			dbCtx, dbCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer dbCancel()
			if err := env.pool.QueryRow(dbCtx, `
SELECT
  (SELECT count(*) FROM orders WHERE status = 'DELIVERED'),
  (SELECT count(*) FROM orders WHERE status = 'READY'),
  (SELECT count(*) FROM riders),
  (SELECT count(*) FROM payments WHERE amount_matches = true),
  (SELECT count(*) FROM notifications_outbox WHERE type = 'RESTAURANT_ORDER_RECEIVED'),
  (SELECT count(*) FROM assignments WHERE status = 'ACTIVE'),
  (SELECT count(*) FROM offers WHERE status = 'OFFERED')`).Scan(
				&deliveredCount, &readyCount, &riderCount, &payMatchCount, &outboxCount, &activeAssigns, &activeOffers,
			); err != nil {
				t.Fatalf("independent DB query: %v", err)
			}
			if deliveredCount != 200 || readyCount != 0 || riderCount != 100 || payMatchCount != 200 || outboxCount != 200 || activeAssigns != 0 || activeOffers != 0 {
				t.Fatalf("independent DB counts: delivered=%d ready=%d riders=%d payMatch=%d outbox=%d activeAssigns=%d activeOffers=%d, want 200/0/100/200/200/0/0",
					deliveredCount, readyCount, riderCount, payMatchCount, outboxCount, activeAssigns, activeOffers)
			}
		})
	}
}

func parseMetricInt(t *testing.T, output, prefix string) int {
	t.Helper()
	for _, line := range strings.Split(output, "\n") {
		if !strings.Contains(line, "tomato-sim: motion ") {
			continue
		}
		for _, tok := range strings.Fields(line) {
			if strings.HasPrefix(tok, prefix) {
				v, err := strconv.Atoi(strings.TrimPrefix(tok, prefix))
				if err != nil {
					t.Fatalf("parse metric %q from %q: %v", prefix, tok, err)
				}
				return v
			}
		}
	}
	t.Fatalf("metric %q not found in motion line of output:\n%s", fmt.Sprint(prefix), output)
	return 0
}
