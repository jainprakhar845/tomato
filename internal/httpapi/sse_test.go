package httpapi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/orders"
	"github.com/jainprakhar845/tomato/internal/platform/clock"
	"github.com/jainprakhar845/tomato/internal/tracking"
	"github.com/jainprakhar845/tomato/internal/types"
)

const (
	sseTestOrderID = "11111111-1111-4111-8111-111111111111"
	sseTestCityID  = "22222222-2222-4222-8222-222222222222"
	sseTestCustID  = "33333333-3333-4333-8333-333333333333"
	sseTestOtherID = "44444444-4444-4444-8444-444444444444"
	sseTestRestID  = "55555555-5555-4555-8555-555555555555"
	sseTestRiderID = "66666666-6666-4666-8666-666666666666"
	sseTestAsgnID  = "77777777-7777-4777-8777-777777777777"
)

type fakeTrackingOrderReader struct {
	mu      sync.Mutex
	order   types.Order
	err     error
	getHook func(ctx context.Context, call int)
	calls   int
}

func (f *fakeTrackingOrderReader) GetOrder(ctx context.Context, orderID string, actor orders.ActorKind, actorID string) (types.Order, error) {
	f.mu.Lock()
	f.calls++
	call := f.calls
	hook := f.getHook
	ord := f.order
	err := f.err
	f.mu.Unlock()

	if hook != nil {
		hook(ctx, call)
	}
	if err != nil {
		return types.Order{}, err
	}
	if orderID != ord.ID {
		return types.Order{}, orders.ErrOrderNotFound
	}
	switch actor {
	case orders.ActorAdmin:
		return ord, nil
	case orders.ActorCustomer:
		if ord.CustomerID == actorID {
			return ord, nil
		}
	case orders.ActorRestaurant:
		if ord.RestaurantID == actorID {
			return ord, nil
		}
	case orders.ActorRider:
		if ord.AssignedRiderID != nil && *ord.AssignedRiderID == actorID {
			return ord, nil
		}
	}
	return types.Order{}, orders.ErrForbidden
}

type fakeTrackingRedisReader struct {
	mu       sync.Mutex
	pos      tracking.RiderPos
	posFound bool
	posErr   error
	geo      tracking.OrderGeo
	geoFound bool
	geoErr   error
}

func (f *fakeTrackingRedisReader) GetRiderPos(_ context.Context, _ string) (tracking.RiderPos, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pos, f.posFound, f.posErr
}

func (f *fakeTrackingRedisReader) GetOrderGeo(_ context.Context, _ string) (tracking.OrderGeo, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.geo, f.geoFound, f.geoErr
}

type sseFrame struct {
	event string
	data  string
}

func readSSEFrame(t *testing.T, br *bufio.Reader) sseFrame {
	t.Helper()
	var frame sseFrame
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read SSE line: %v", err)
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if frame.event != "" || frame.data != "" {
				return frame
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			return sseFrame{event: "comment", data: line}
		}
		if strings.HasPrefix(line, "event: ") {
			frame.event = strings.TrimPrefix(line, "event: ")
		} else if strings.HasPrefix(line, "data: ") {
			frame.data = strings.TrimPrefix(line, "data: ")
		}
	}
}

func newSSETestSetup(t *testing.T, ord types.Order, redisReader TrackingRedisReader, keepalive time.Duration) (*httptest.Server, *auth.Service, *tracking.Hub, *fakeTrackingOrderReader) {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC))
	authn := auth.NewService("sse-test-secret", clk)
	hub := tracking.NewHub(16)
	orderReader := &fakeTrackingOrderReader{order: ord}
	router := NewRouter(authn)
	router.RegisterTracking(TrackingConfig{
		Orders:       orderReader,
		Tracking:     redisReader,
		Hub:          hub,
		Keepalive:    keepalive,
		ETASpeedKmph: 20,
	})
	srv := httptest.NewServer(router)
	t.Cleanup(func() {
		hub.Close()
		srv.Close()
	})
	return srv, authn, hub, orderReader
}

func issueSSETestToken(t *testing.T, authn *auth.Service, sub string, role auth.Role, city string) string {
	t.Helper()
	tok, err := authn.Issue(sub, role, city, time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("Issue token: %v", err)
	}
	return tok
}

func openSSEStream(t *testing.T, ctx context.Context, url, token string) (*http.Response, *bufio.Reader) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return resp, bufio.NewReader(resp.Body)
}

func sampleOrder(status types.OrderStatus, assignedRiderID *string) types.Order {
	asgnID := sseTestAsgnID
	return types.Order{
		ID:                 sseTestOrderID,
		CityID:             sseTestCityID,
		RestaurantID:       sseTestRestID,
		CustomerID:         sseTestCustID,
		Status:             status,
		DeliveryLat:        12.98,
		DeliveryLng:        77.61,
		FencingToken:       1,
		ActiveAssignmentID: &asgnID,
		AssignedRiderID:    assignedRiderID,
		UpdatedAt:          time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC),
	}
}

func TestSSE_AuthAndValidationErrors(t *testing.T) {
	riderID := sseTestRiderID
	srv, authn, _, orderReader := newSSETestSetup(t, sampleOrder(types.StatusReady, &riderID), nil, time.Second)
	custTok := issueSSETestToken(t, authn, sseTestCustID, auth.RoleCustomer, sseTestCityID)
	otherCustTok := issueSSETestToken(t, authn, sseTestOtherID, auth.RoleCustomer, sseTestCityID)
	otherRestTok := issueSSETestToken(t, authn, sseTestOtherID, auth.RoleRestaurant, sseTestCityID)
	unassignedRiderTok := issueSSETestToken(t, authn, sseTestOtherID, auth.RoleRider, sseTestCityID)

	cases := []struct {
		name       string
		path       string
		token      string
		wantStatus int
		wantCode   string
	}{
		{"missing token", "/api/orders/" + sseTestOrderID + "/track", "", http.StatusUnauthorized, CodeUnauthorized},
		{"bad token", "/api/orders/" + sseTestOrderID + "/track", "not-a-jwt", http.StatusUnauthorized, CodeUnauthorized},
		{"invalid uuid", "/api/orders/not-a-uuid/track", custTok, http.StatusBadRequest, CodeValidationError},
		{"unknown order", "/api/orders/99999999-9999-4999-8999-999999999999/track", custTok, http.StatusNotFound, CodeNotFound},
		{"other customer forbidden", "/api/orders/" + sseTestOrderID + "/track", otherCustTok, http.StatusForbidden, CodeForbidden},
		{"other restaurant forbidden", "/api/orders/" + sseTestOrderID + "/track", otherRestTok, http.StatusForbidden, CodeForbidden},
		{"unassigned rider forbidden", "/api/orders/" + sseTestOrderID + "/track", unassignedRiderTok, http.StatusForbidden, CodeForbidden},
	}
	for _, tc := range cases {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, _ := openSSEStream(t, ctx, srv.URL+tc.path, tc.token)
		var env struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
			t.Errorf("%s: decode JSON error: %v", tc.name, err)
		}
		_ = resp.Body.Close()
		cancel()
		if resp.StatusCode != tc.wantStatus || env.Error.Code != tc.wantCode {
			t.Errorf("%s: got (%d, %q), want (%d, %q)", tc.name, resp.StatusCode, env.Error.Code, tc.wantStatus, tc.wantCode)
		}
	}

	// Post-DELIVERED rider has AssignedRiderID == nil (T14 rule) -> 403.
	orderReader.mu.Lock()
	orderReader.order = sampleOrder(types.StatusDelivered, nil)
	orderReader.mu.Unlock()
	riderTok := issueSSETestToken(t, authn, sseTestRiderID, auth.RoleRider, sseTestCityID)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, _ := openSSEStream(t, ctx, srv.URL+"/api/orders/"+sseTestOrderID+"/track", riderTok)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("post-DELIVERED rider status = %d, want 403", resp.StatusCode)
	}

	// Snapshot backend failure must return JSON 500 before SSE headers.
	orderReader.mu.Lock()
	orderReader.err = errors.New("db down")
	orderReader.mu.Unlock()
	resp2, _ := openSSEStream(t, ctx, srv.URL+"/api/orders/"+sseTestOrderID+"/track", custTok)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusInternalServerError {
		t.Fatalf("snapshot DB error status = %d, want 500", resp2.StatusCode)
	}
	if ct := resp2.Header.Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("snapshot DB error Content-Type = %q, want application/json", ct)
	}
}

func TestSSE_AuthorizedRolesAndKeepalive(t *testing.T) {
	riderID := sseTestRiderID
	srv, authn, _, _ := newSSETestSetup(t, sampleOrder(types.StatusReady, &riderID), nil, 40*time.Millisecond)
	tokens := map[string]string{
		"customer":   issueSSETestToken(t, authn, sseTestCustID, auth.RoleCustomer, sseTestCityID),
		"restaurant": issueSSETestToken(t, authn, sseTestRestID, auth.RoleRestaurant, sseTestCityID),
		"rider":      issueSSETestToken(t, authn, sseTestRiderID, auth.RoleRider, sseTestCityID),
		"admin":      issueSSETestToken(t, authn, auth.AdminSubjectID, auth.RoleAdmin, ""),
	}
	for role, tok := range tokens {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, br := openSSEStream(t, ctx, srv.URL+"/api/orders/"+sseTestOrderID+"/track", tok)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: status = %d, want 200", role, resp.StatusCode)
		}
		if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
			t.Fatalf("%s: Content-Type = %q, want text/event-stream", role, ct)
		}
		f1 := readSSEFrame(t, br)
		f2 := readSSEFrame(t, br)
		if f1.event != tracking.EventStatus || f2.event != tracking.EventAssignment {
			t.Fatalf("%s: initial frames = (%s, %s), want (status, assignment)", role, f1.event, f2.event)
		}
		if role == "customer" {
			f3 := readSSEFrame(t, br)
			if f3.event != "comment" || !strings.HasPrefix(f3.data, ":") {
				t.Fatalf("expected keepalive comment, got %+v", f3)
			}
		}
		_ = resp.Body.Close()
		cancel()
	}
}

// TestSSE_RegisterBeforeSnapshot implements R33 (docs/PLAN.md §11): a status
// change published while the connection's snapshot is being read must still be
// delivered to the connection.
func TestSSE_RegisterBeforeSnapshot(t *testing.T) {
	srv, authn, hub, orderReader := newSSETestSetup(t, sampleOrder(types.StatusAccepted, nil), nil, 5*time.Second)
	custTok := issueSSETestToken(t, authn, sseTestCustID, auth.RoleCustomer, sseTestCityID)

	inSnapshot := make(chan struct{})
	releaseSnapshot := make(chan struct{})
	orderReader.getHook = func(_ context.Context, call int) {
		if call == 1 {
			close(inSnapshot)
			<-releaseSnapshot
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	respCh := make(chan *http.Response, 1)
	go func() {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/orders/"+sseTestOrderID+"/track", nil)
		req.Header.Set("Authorization", "Bearer "+custTok)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Errorf("SSE connect: %v", err)
			return
		}
		respCh <- resp
	}()

	select {
	case <-inSnapshot:
	case <-time.After(2 * time.Second):
		t.Fatal("handler never entered snapshot read")
	}

	// Publish READY while the snapshot read is in flight.
	ev, err := tracking.NewStatusEvent(tracking.StatusPayload{
		OrderID: sseTestOrderID,
		Status:  "READY",
		At:      time.Date(2026, 12, 27, 12, 0, 1, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("NewStatusEvent: %v", err)
	}
	hub.Publish(sseTestOrderID, ev)
	close(releaseSnapshot)

	var resp *http.Response
	select {
	case resp = <-respCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SSE response")
	}
	defer resp.Body.Close()

	br := bufio.NewReader(resp.Body)
	snap := readSSEFrame(t, br)
	live := readSSEFrame(t, br)
	if snap.event != tracking.EventStatus || !strings.Contains(snap.data, `"ACCEPTED"`) {
		t.Fatalf("snapshot frame = %+v, want ACCEPTED status", snap)
	}
	if live.event != tracking.EventStatus || !strings.Contains(live.data, `"READY"`) {
		t.Fatalf("live frame = %+v, want READY status published during snapshot read", live)
	}
}

// TestTrack_NoLocationWithoutPing implements R34 (docs/PLAN.md §11): an order
// with an assigned rider who has not pinged must emit no location or eta event.
func TestTrack_NoLocationWithoutPing(t *testing.T) {
	riderID := sseTestRiderID
	redisReader := &fakeTrackingRedisReader{posFound: false}
	srv, authn, _, _ := newSSETestSetup(t, sampleOrder(types.StatusReady, &riderID), redisReader, 50*time.Millisecond)
	custTok := issueSSETestToken(t, authn, sseTestCustID, auth.RoleCustomer, sseTestCityID)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, br := openSSEStream(t, ctx, srv.URL+"/api/orders/"+sseTestOrderID+"/track", custTok)
	defer resp.Body.Close()

	f1 := readSSEFrame(t, br)
	f2 := readSSEFrame(t, br)
	f3 := readSSEFrame(t, br) // keepalive means no location/eta followed snapshot
	if f1.event != tracking.EventStatus || f2.event != tracking.EventAssignment {
		t.Fatalf("got (%s, %s), want (status, assignment)", f1.event, f2.event)
	}
	if f3.event != "comment" {
		t.Fatalf("expected keepalive with no location/eta event, got %+v", f3)
	}
}

func TestSSE_SnapshotWithPosWithoutAndWithOrderGeo(t *testing.T) {
	riderID := sseTestRiderID
	redisReader := &fakeTrackingRedisReader{
		pos:      tracking.RiderPos{Lat: 12.972, Lng: 77.595, TS: 1700000000555},
		posFound: true,
		geoFound: false,
	}
	srv, authn, hub, orderReader := newSSETestSetup(t, sampleOrder(types.StatusReady, &riderID), redisReader, 60*time.Millisecond)
	custTok := issueSSETestToken(t, authn, sseTestCustID, auth.RoleCustomer, sseTestCityID)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, br := openSSEStream(t, ctx, srv.URL+"/api/orders/"+sseTestOrderID+"/track", custTok)
	defer resp.Body.Close()

	if f := readSSEFrame(t, br); f.event != tracking.EventStatus {
		t.Fatalf("frame 1 = %+v, want status", f)
	}
	if f := readSSEFrame(t, br); f.event != tracking.EventAssignment {
		t.Fatalf("frame 2 = %+v, want assignment", f)
	}
	loc := readSSEFrame(t, br)
	if loc.event != tracking.EventLocation || !strings.Contains(loc.data, "1700000000555") {
		t.Fatalf("frame 3 = %+v, want location carrying ts", loc)
	}
	if f := readSSEFrame(t, br); f.event != "comment" {
		t.Fatalf("expected no eta when ordergeo is missing, got %+v", f)
	}

	// Now populate ordergeo and update order status to PICKED_UP; trigger resnapshot.
	redisReader.mu.Lock()
	redisReader.geo = tracking.OrderGeo{RestLat: 12.9716, RestLng: 77.5946, DestLat: 12.98, DestLng: 77.61, Status: "READY"}
	redisReader.geoFound = true
	redisReader.mu.Unlock()
	orderReader.mu.Lock()
	orderReader.order = sampleOrder(types.StatusPickedUp, &riderID)
	orderReader.mu.Unlock()

	hub.RequestResnapshot()
	if f := readSSEFrame(t, br); f.event != tracking.EventStatus || !strings.Contains(f.data, `"PICKED_UP"`) {
		t.Fatalf("resnapshot status = %+v, want PICKED_UP", f)
	}
	if f := readSSEFrame(t, br); f.event != tracking.EventAssignment {
		t.Fatalf("resnapshot assignment = %+v", f)
	}
	if f := readSSEFrame(t, br); f.event != tracking.EventLocation {
		t.Fatalf("resnapshot location = %+v", f)
	}
	etaFrame := readSSEFrame(t, br)
	if etaFrame.event != tracking.EventETA || !strings.Contains(etaFrame.data, "1700000000555") {
		t.Fatalf("resnapshot eta = %+v, want eta carrying ts", etaFrame)
	}
}

func TestSSE_ResnapshotClosesStreamWhenAccessRevoked(t *testing.T) {
	riderID := sseTestRiderID
	srv, authn, hub, orderReader := newSSETestSetup(t, sampleOrder(types.StatusReady, &riderID), nil, 5*time.Second)
	riderTok := issueSSETestToken(t, authn, sseTestRiderID, auth.RoleRider, sseTestCityID)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, br := openSSEStream(t, ctx, srv.URL+"/api/orders/"+sseTestOrderID+"/track", riderTok)
	defer resp.Body.Close()

	_ = readSSEFrame(t, br) // status
	_ = readSSEFrame(t, br) // assignment

	// Simulate revocation / delivery removing rider access during Redis outage.
	orderReader.mu.Lock()
	orderReader.order = sampleOrder(types.StatusCancelled, nil)
	orderReader.mu.Unlock()

	hub.RequestResnapshot()
	_, err := br.ReadString('\n')
	if err == nil {
		t.Fatal("expected SSE stream to close after resnapshot returned ErrForbidden")
	}
}
