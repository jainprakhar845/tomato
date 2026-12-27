package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jainprakhar845/tomato/internal/payments"
)

const (
	earthRadiusMeters  = 6371000.0
	metersPerDegreeLat = 111320.0
	httpRequestTimeout = 15 * time.Second
)

var menuCatalog = []struct {
	itemID     string
	name       string
	priceCents int64
}{
	{itemID: "item-dosa", name: "Masala Dosa", priceCents: 12550},
	{itemID: "item-idli", name: "Idli Sambar", priceCents: 7500},
	{itemID: "item-biryani", name: "Veg Biryani", priceCents: 24975},
	{itemID: "item-pizza", name: "Tomato Pizza", priceCents: 39900},
	{itemID: "item-paneer", name: "Paneer Bowl", priceCents: 19950},
	{itemID: "item-chai", name: "Masala Chai", priceCents: 4500},
}

type coords struct {
	Lat float64
	Lng float64
}

type evalRider struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity"`
}

type evalActor struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

type evalActorsResponse struct {
	Riders      []evalRider `json:"riders"`
	Restaurants []evalActor `json:"restaurants"`
	Customers   []evalActor `json:"customers"`
}

type orderResponse struct {
	ID             string     `json:"id"`
	CityID         string     `json:"city_id"`
	RestaurantID   string     `json:"restaurant_id"`
	CustomerID     string     `json:"customer_id"`
	IdempotencyKey string     `json:"idempotency_key"`
	Status         string     `json:"status"`
	CancelReason   *string    `json:"cancel_reason,omitempty"`
	Total          float64    `json:"total"`
	RiderID        *string    `json:"rider_id,omitempty"`
	DeliveryLat    float64    `json:"delivery_lat"`
	DeliveryLng    float64    `json:"delivery_lng"`
	PlacedAt       time.Time  `json:"placed_at"`
	AcceptedAt     *time.Time `json:"accepted_at,omitempty"`
	ReadyAt        *time.Time `json:"ready_at,omitempty"`
	PickedUpAt     *time.Time `json:"picked_up_at,omitempty"`
	DeliveredAt    *time.Time `json:"delivered_at,omitempty"`
	CancelledAt    *time.Time `json:"cancelled_at,omitempty"`
}

type offerDTO struct {
	OfferID string `json:"offer_id"`
	OrderID string `json:"order_id"`
}

type apiErrorEnvelope struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

type expectedOrder struct {
	OrderID        string
	CityID         string
	RestaurantID   string
	CustomerID     string
	CustomerToken  string
	IdempotencyKey string
	EventID        string
	TotalCents     int64
	ItemCount      int
	DeliveryLat    float64
	DeliveryLng    float64
	RiderID        string
	deliveredCh    chan struct{}
}

type riderStats struct {
	RiderID           string
	Pings             int
	DistinctPositions int
	WalkedMeters      float64
	MaxConcurrent     int
}

type simResult struct {
	RunID                string
	CityID               string
	Seed                 int64
	RiderCapacity        int
	Orders               []*expectedOrder
	Riders               []evalRider
	RiderStats           []riderStats
	Duration             time.Duration
	TotalPings           int
	MinPingsPerRider     int
	MaxPingsPerRider     int
	MinDistinctPositions int
	TotalWalkedKm        float64
	MaxConcurrentRider   int
	AcceptExpiredRetries int64
}

type simulator struct {
	cfg    simConfig
	runID  string
	client *http.Client

	mu        sync.Mutex
	ordersBy  map[string]*expectedOrder
	orderList []*expectedOrder
	cityID    string
	acceptExp atomic.Int64
}

func newHTTPClient() *http.Client {
	return &http.Client{
		Timeout: httpRequestTimeout,
		Transport: &http.Transport{
			MaxIdleConns:        256,
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     30 * time.Second,
		},
	}
}

func newSimulator(cfg simConfig, runID string, client *http.Client) *simulator {
	return &simulator{
		cfg:      cfg,
		runID:    runID,
		client:   client,
		ordersBy: make(map[string]*expectedOrder, cfg.orders),
	}
}

func checkHealthz(ctx context.Context, client *http.Client, baseURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/healthz", nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK || len(body) != 0 {
		return fmt.Errorf("GET %s/healthz returned status=%d body=%q, want 200 empty body", baseURL, resp.StatusCode, body)
	}
	return nil
}

func (s *simulator) Run(ctx context.Context) (simResult, error) {
	started := time.Now()
	actors, err := s.seedActors(ctx)
	if err != nil {
		return simResult{}, err
	}

	simCtx, cancelSim := context.WithCancel(ctx)
	defer cancelSim()

	errCh := make(chan error, s.cfg.riders+s.cfg.orders+1)
	reportErr := func(err error) {
		if err == nil {
			return
		}
		select {
		case errCh <- err:
		default:
		}
		cancelSim()
	}

	// Each rider owns its initial random-walk position deterministically
	// derived from cfg.seed so runs are reproducible across goroutine schedules.
	stats := make([]riderStats, len(actors.Riders))
	var firstMoveWG sync.WaitGroup
	var riderWG sync.WaitGroup
	walkStopCtx, cancelWalk := context.WithCancel(simCtx)
	defer cancelWalk()

	for i, r := range actors.Riders {
		riderSeed := s.cfg.seed + int64(i+1)*7919
		firstMoveWG.Add(1)
		riderWG.Add(1)
		go func(idx int, rider evalRider, seed int64) {
			defer riderWG.Done()
			st, err := s.runRider(walkStopCtx, simCtx, idx, rider, seed, firstMoveWG.Done, reportErr)
			stats[idx] = st
			if err != nil && simCtx.Err() == nil {
				reportErr(err)
			}
		}(i, r, riderSeed)
	}

	// Ensure every rider has performed at least one real HTTP random-walk
	// location ping away from the eval seed point before orders are dispatched.
	firstMoved := make(chan struct{})
	go func() {
		firstMoveWG.Wait()
		close(firstMoved)
	}()
	select {
	case <-firstMoved:
	case <-simCtx.Done():
		cancelWalk()
		riderWG.Wait()
		return simResult{}, firstErr(errCh, ctx.Err(), simCtx.Err())
	}

	// Drive all orders through create -> signed payment.succeeded -> READY ->
	// wait for rider delivery -> customer GET read-back.
	sem := make(chan struct{}, s.cfg.orderConcurrency)
	var orderWG sync.WaitGroup
	for i := 0; i < s.cfg.orders; i++ {
		orderWG.Add(1)
		go func(idx int) {
			defer orderWG.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-simCtx.Done():
				return
			}
			if err := s.runOrder(simCtx, idx, actors); err != nil {
				reportErr(err)
			}
		}(i)
	}

	orderWG.Wait()
	// Stop riders cleanly only after every order pipeline finished (or failed).
	cancelWalk()
	riderWG.Wait()

	if err := firstErr(errCh, nil, nil); err != nil {
		return simResult{}, err
	}
	if ctx.Err() != nil {
		return simResult{}, ctx.Err()
	}

	s.mu.Lock()
	if len(s.orderList) != s.cfg.orders {
		n := len(s.orderList)
		s.mu.Unlock()
		return simResult{}, fmt.Errorf("completed %d orders, want %d", n, s.cfg.orders)
	}
	ordersCopy := append([]*expectedOrder(nil), s.orderList...)
	cityID := s.cityID
	s.mu.Unlock()

	for _, ord := range ordersCopy {
		if ord.RiderID == "" {
			return simResult{}, fmt.Errorf("order %s finished without recorded rider id", ord.OrderID)
		}
	}

	res := simResult{
		RunID:                s.runID,
		CityID:               cityID,
		Seed:                 s.cfg.seed,
		RiderCapacity:        s.cfg.riderCapacity,
		Orders:               ordersCopy,
		Riders:               actors.Riders,
		RiderStats:           stats,
		Duration:             time.Since(started),
		AcceptExpiredRetries: s.acceptExp.Load(),
	}
	for i, st := range stats {
		if st.Pings < 1 || st.DistinctPositions < 1 {
			return simResult{}, fmt.Errorf("rider %s did not perform any location move (pings=%d distinct=%d)", st.RiderID, st.Pings, st.DistinctPositions)
		}
		res.TotalPings += st.Pings
		res.TotalWalkedKm += st.WalkedMeters / 1000.0
		if i == 0 || st.Pings < res.MinPingsPerRider {
			res.MinPingsPerRider = st.Pings
		}
		if st.Pings > res.MaxPingsPerRider {
			res.MaxPingsPerRider = st.Pings
		}
		if i == 0 || st.DistinctPositions < res.MinDistinctPositions {
			res.MinDistinctPositions = st.DistinctPositions
		}
		if st.MaxConcurrent > res.MaxConcurrentRider {
			res.MaxConcurrentRider = st.MaxConcurrent
		}
	}
	if res.MaxConcurrentRider > s.cfg.riderCapacity {
		return simResult{}, fmt.Errorf("observed rider concurrency %d exceeded capacity %d", res.MaxConcurrentRider, s.cfg.riderCapacity)
	}
	return res, nil
}

func firstErr(errCh <-chan error, parentErr, simErr error) error {
	select {
	case err := <-errCh:
		return err
	default:
	}
	if parentErr != nil {
		return parentErr
	}
	if simErr != nil {
		return simErr
	}
	return nil
}

func (s *simulator) seedActors(ctx context.Context) (evalActorsResponse, error) {
	body, err := json.Marshal(map[string]any{
		"riders":         s.cfg.riders,
		"restaurants":    s.cfg.restaurants,
		"customers":      s.cfg.customers,
		"near":           map[string]float64{"lat": s.cfg.centerLat, "lng": s.cfg.centerLng},
		"rider_capacity": s.cfg.riderCapacity,
	})
	if err != nil {
		return evalActorsResponse{}, fmt.Errorf("marshal eval actors body: %w", err)
	}
	status, respBody, err := s.doRequest(ctx, http.MethodPost, "/api/eval/actors", "", nil, body)
	if err != nil {
		return evalActorsResponse{}, fmt.Errorf("POST /api/eval/actors: %w", err)
	}
	if status != http.StatusOK {
		return evalActorsResponse{}, fmt.Errorf("POST /api/eval/actors returned %d: %s", status, respBody)
	}
	var actors evalActorsResponse
	if err := json.Unmarshal(respBody, &actors); err != nil {
		return evalActorsResponse{}, fmt.Errorf("decode /api/eval/actors response: %w; body=%s", err, respBody)
	}
	if len(actors.Riders) != s.cfg.riders || len(actors.Restaurants) != s.cfg.restaurants || len(actors.Customers) != s.cfg.customers {
		return evalActorsResponse{}, fmt.Errorf("eval actor counts = (%d,%d,%d), want (%d,%d,%d)",
			len(actors.Riders), len(actors.Restaurants), len(actors.Customers),
			s.cfg.riders, s.cfg.restaurants, s.cfg.customers)
	}
	for _, r := range actors.Riders {
		if r.ID == "" || r.Token == "" || r.Capacity != s.cfg.riderCapacity {
			return evalActorsResponse{}, fmt.Errorf("invalid seeded rider %+v (want capacity %d)", r, s.cfg.riderCapacity)
		}
	}
	return actors, nil
}

func (s *simulator) runRider(walkCtx, simCtx context.Context, idx int, rider evalRider, seed int64, markFirstMoved func(), onFatal func(error)) (riderStats, error) {
	rng := rand.New(rand.NewSource(seed))
	center := coords{Lat: s.cfg.centerLat, Lng: s.cfg.centerLng}
	// Start from a small offset near center (matching eval/actors scatter),
	// then step on every ping so each rider genuinely walks the city.
	pos := nextWalkStep(center, center, math.Min(0.4, s.cfg.maxWalkKm), 50, math.Min(350, math.Max(50, s.cfg.maxWalkKm*1000)), rng)
	seenPos := make(map[string]struct{})
	st := riderStats{RiderID: rider.ID}

	sendPing := func() error {
		nextPos := nextWalkStep(pos, center, s.cfg.maxWalkKm, s.cfg.stepMinMeters, s.cfg.stepMaxMeters, rng)
		dist := haversineMeters(pos, nextPos)
		payload, err := json.Marshal(map[string]float64{"lat": nextPos.Lat, "lng": nextPos.Lng})
		if err != nil {
			return err
		}
		status, body, err := s.doRequest(walkCtx, http.MethodPost, "/api/riders/"+rider.ID+"/location", rider.Token, nil, payload)
		if err != nil {
			return fmt.Errorf("rider %d (%s) ping: %w", idx, rider.ID, err)
		}
		if status != http.StatusNoContent {
			return fmt.Errorf("rider %d (%s) ping returned %d: %s", idx, rider.ID, status, body)
		}
		pos = nextPos
		st.Pings++
		st.WalkedMeters += dist
		key := fmt.Sprintf("%.6f,%.6f", pos.Lat, pos.Lng)
		if _, ok := seenPos[key]; !ok {
			seenPos[key] = struct{}{}
			st.DistinctPositions++
		}
		return nil
	}

	var firstOnce sync.Once
	markDone := func() { firstOnce.Do(markFirstMoved) }
	defer markDone()

	if err := sendPing(); err != nil {
		if walkCtx.Err() != nil {
			return st, nil
		}
		return st, err
	}
	markDone()

	pingTicker := time.NewTicker(s.cfg.pingInterval)
	defer pingTicker.Stop()
	pollTicker := time.NewTicker(s.cfg.pollInterval)
	defer pollTicker.Stop()

	var (
		mu         sync.Mutex
		inFlight   = make(map[string]struct{})
		activeCnt  int
		maxCnt     int
		deliveryWG sync.WaitGroup
		deliveryEr = make(chan error, s.cfg.orders)
	)
	finishWait := func() {
		deliveryWG.Wait()
		st.MaxConcurrent = maxCnt
	}

	for {
		select {
		case <-walkCtx.Done():
			finishWait()
			select {
			case err := <-deliveryEr:
				return st, err
			default:
				return st, nil
			}
		case err := <-deliveryEr:
			finishWait()
			return st, err
		case <-pingTicker.C:
			if err := sendPing(); err != nil {
				if walkCtx.Err() != nil {
					finishWait()
					return st, nil
				}
				finishWait()
				return st, err
			}
		case <-pollTicker.C:
			offers, err := s.listOffers(walkCtx, rider)
			if err != nil {
				if walkCtx.Err() != nil {
					finishWait()
					return st, nil
				}
				finishWait()
				return st, err
			}
			for _, off := range offers {
				mu.Lock()
				if _, busy := inFlight[off.OrderID]; busy {
					mu.Unlock()
					continue
				}
				inFlight[off.OrderID] = struct{}{}
				mu.Unlock()

				accepted, err := s.acceptOffer(walkCtx, rider, off)
				if err != nil {
					mu.Lock()
					delete(inFlight, off.OrderID)
					mu.Unlock()
					if walkCtx.Err() != nil {
						finishWait()
						return st, nil
					}
					finishWait()
					return st, err
				}
				if !accepted {
					mu.Lock()
					delete(inFlight, off.OrderID)
					mu.Unlock()
					continue
				}

				mu.Lock()
				activeCnt++
				if activeCnt > maxCnt {
					maxCnt = activeCnt
				}
				mu.Unlock()

				deliveryWG.Add(1)
				go func(orderID string) {
					defer deliveryWG.Done()
					defer func() {
						mu.Lock()
						activeCnt--
						delete(inFlight, orderID)
						mu.Unlock()
					}()
					if err := s.completeDelivery(simCtx, rider, orderID); err != nil && simCtx.Err() == nil {
						select {
						case deliveryEr <- err:
						default:
						}
						onFatal(err)
					}
				}(off.OrderID)
			}
		}
	}
}

func (s *simulator) listOffers(ctx context.Context, rider evalRider) ([]offerDTO, error) {
	status, body, err := s.doRequest(ctx, http.MethodGet, "/api/riders/"+rider.ID+"/offers", rider.Token, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("rider %s list offers: %w", rider.ID, err)
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("rider %s list offers returned %d: %s", rider.ID, status, body)
	}
	var resp struct {
		Offers []offerDTO `json:"offers"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("rider %s decode offers: %w; body=%s", rider.ID, err, body)
	}
	return resp.Offers, nil
}

func (s *simulator) acceptOffer(ctx context.Context, rider evalRider, off offerDTO) (bool, error) {
	path := fmt.Sprintf("/api/riders/%s/offers/%s/accept", rider.ID, off.OfferID)
	status, body, err := s.doRequest(ctx, http.MethodPost, path, rider.Token, nil, nil)
	if err != nil {
		return false, fmt.Errorf("rider %s accept offer %s: %w", rider.ID, off.OfferID, err)
	}
	if status == http.StatusConflict {
		var env apiErrorEnvelope
		if json.Unmarshal(body, &env) == nil && env.Error.Code == "OFFER_EXPIRED" {
			s.acceptExp.Add(1)
			return false, nil
		}
		return false, fmt.Errorf("rider %s accept offer %s conflict %s", rider.ID, off.OfferID, body)
	}
	if status != http.StatusOK {
		return false, fmt.Errorf("rider %s accept offer %s returned %d: %s", rider.ID, off.OfferID, status, body)
	}
	var resp struct {
		OfferID string `json:"offer_id"`
		OrderID string `json:"order_id"`
		Status  string `json:"status"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return false, fmt.Errorf("rider %s decode accept %s: %w; body=%s", rider.ID, off.OfferID, err, body)
	}
	if resp.OfferID != off.OfferID || resp.OrderID != off.OrderID || resp.Status != "ACCEPTED" {
		return false, fmt.Errorf("rider %s unexpected accept response: %+v (want offer=%s order=%s ACCEPTED)",
			rider.ID, resp, off.OfferID, off.OrderID)
	}
	return true, nil
}

func (s *simulator) completeDelivery(ctx context.Context, rider evalRider, orderID string) error {
	if s.cfg.pickupDelay > 0 {
		if err := sleepCtx(ctx, s.cfg.pickupDelay); err != nil {
			return err
		}
	}
	picked, err := s.transitionStatus(ctx, orderID, rider.Token, "PICKED_UP")
	if err != nil {
		return fmt.Errorf("rider %s order %s PICKED_UP: %w", rider.ID, orderID, err)
	}
	if picked.RiderID == nil || *picked.RiderID != rider.ID {
		return fmt.Errorf("rider %s order %s PICKED_UP rider_id=%v, want %s", rider.ID, orderID, picked.RiderID, rider.ID)
	}

	if s.cfg.deliveryDelay > 0 {
		if err := sleepCtx(ctx, s.cfg.deliveryDelay); err != nil {
			return err
		}
	}
	delivered, err := s.transitionStatus(ctx, orderID, rider.Token, "DELIVERED")
	if err != nil {
		return fmt.Errorf("rider %s order %s DELIVERED: %w", rider.ID, orderID, err)
	}
	if delivered.RiderID != nil {
		return fmt.Errorf("rider %s order %s DELIVERED unexpectedly included rider_id=%s", rider.ID, orderID, *delivered.RiderID)
	}

	s.mu.Lock()
	exp, ok := s.ordersBy[orderID]
	if ok {
		if exp.RiderID != "" {
			s.mu.Unlock()
			return fmt.Errorf("order %s delivered twice (prev=%s cur=%s)", orderID, exp.RiderID, rider.ID)
		}
		exp.RiderID = rider.ID
		close(exp.deliveredCh)
	}
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("rider %s delivered unknown order %s not created by run %s", rider.ID, orderID, s.runID)
	}
	return nil
}

func (s *simulator) runOrder(ctx context.Context, idx int, actors evalActorsResponse) error {
	rng := rand.New(rand.NewSource(s.cfg.seed + int64(idx+1)*104729))
	rest := actors.Restaurants[idx%len(actors.Restaurants)]
	cust := actors.Customers[idx%len(actors.Customers)]
	idemKey := fmt.Sprintf("sim-%s-order-%04d", s.runID, idx)
	eventID := fmt.Sprintf("evt-sim-%s-order-%04d", s.runID, idx)

	center := coords{Lat: s.cfg.centerLat, Lng: s.cfg.centerLng}
	dest := nextWalkStep(center, center, math.Min(4.5, s.cfg.maxWalkKm), 300, math.Min(4500, s.cfg.maxWalkKm*1000), rng)

	itemCount := 1 + rng.Intn(3)
	items := make([]map[string]any, 0, itemCount)
	var totalCents int64
	for j := 0; j < itemCount; j++ {
		it := menuCatalog[rng.Intn(len(menuCatalog))]
		qty := 1 + rng.Intn(2)
		priceText := formatCents(it.priceCents)
		items = append(items, map[string]any{
			"item_id": it.itemID,
			"name":    it.name,
			"qty":     qty,
			"price":   json.RawMessage(priceText),
		})
		totalCents += int64(qty) * it.priceCents
	}

	reqMap := map[string]any{
		"restaurant_id": rest.ID,
		"items":         items,
	}
	if idx%2 == 0 {
		// Flat coordinates, total derived from items[].
		reqMap["lat"] = dest.Lat
		reqMap["lng"] = dest.Lng
	} else {
		// Nested delivery object, explicit total matching items[].
		reqMap["delivery"] = map[string]float64{"lat": dest.Lat, "lng": dest.Lng}
		reqMap["total"] = json.RawMessage(formatCents(totalCents))
	}
	createBody, err := json.Marshal(reqMap)
	if err != nil {
		return fmt.Errorf("order %d marshal create: %w", idx, err)
	}

	status, body, err := s.doRequest(ctx, http.MethodPost, "/api/orders", cust.Token, map[string]string{
		"Idempotency-Key": idemKey,
	}, createBody)
	if err != nil {
		return fmt.Errorf("order %d create: %w", idx, err)
	}
	if status != http.StatusCreated {
		return fmt.Errorf("order %d create returned %d: %s", idx, status, body)
	}
	created, err := decodeOrder(body)
	if err != nil {
		return fmt.Errorf("order %d decode create: %w; body=%s", idx, err, body)
	}
	if created.Status != "PLACED" || created.IdempotencyKey != idemKey || centsOf(created.Total) != totalCents {
		return fmt.Errorf("order %d unexpected created order %+v (want PLACED, key=%s, total=%s)",
			idx, created, idemKey, formatCents(totalCents))
	}

	exp := &expectedOrder{
		OrderID:        created.ID,
		CityID:         created.CityID,
		RestaurantID:   rest.ID,
		CustomerID:     cust.ID,
		CustomerToken:  cust.Token,
		IdempotencyKey: idemKey,
		EventID:        eventID,
		TotalCents:     totalCents,
		ItemCount:      itemCount,
		DeliveryLat:    dest.Lat,
		DeliveryLng:    dest.Lng,
		deliveredCh:    make(chan struct{}),
	}
	s.mu.Lock()
	if s.cityID == "" {
		s.cityID = created.CityID
	} else if s.cityID != created.CityID {
		s.mu.Unlock()
		return fmt.Errorf("order %s city_id=%s differs from eval city_id=%s", created.ID, created.CityID, s.cityID)
	}
	s.ordersBy[created.ID] = exp
	s.orderList = append(s.orderList, exp)
	s.mu.Unlock()

	// Signed payment.succeeded webhook (exact raw bytes signed with HMAC-SHA256).
	rawWebhook := []byte(fmt.Sprintf(
		`{"id":%q,"type":"payment.succeeded","data":{"order_id":%q,"amount":%s}}`,
		eventID, created.ID, formatCents(totalCents),
	))
	sigTs := time.Now().Unix()
	mac := payments.ComputeSignature(s.cfg.webhookSecret, sigTs, rawWebhook)
	sigHeader := fmt.Sprintf("t=%d,v1=%s", sigTs, hex.EncodeToString(mac))
	whStatus, whBody, err := s.doRequest(ctx, http.MethodPost, "/api/payments/webhook", "", map[string]string{
		"X-Signature": sigHeader,
	}, rawWebhook)
	if err != nil {
		return fmt.Errorf("order %d webhook: %w", idx, err)
	}
	if whStatus != http.StatusOK {
		return fmt.Errorf("order %d webhook returned %d: %s", idx, whStatus, whBody)
	}
	var whResp struct {
		Received bool   `json:"received"`
		Outcome  string `json:"outcome"`
	}
	if err := json.Unmarshal(whBody, &whResp); err != nil {
		return fmt.Errorf("order %d decode webhook response: %w; body=%s", idx, err, whBody)
	}
	if !whResp.Received || whResp.Outcome != payments.OutcomeApplied {
		return fmt.Errorf("order %d unexpected webhook response %+v (want received=true outcome=APPLIED)", idx, whResp)
	}

	// Restaurant marks READY (enqueues async dispatch job).
	if _, err := s.transitionStatus(ctx, created.ID, rest.Token, "READY"); err != nil {
		return fmt.Errorf("order %d (%s) READY: %w", idx, created.ID, err)
	}

	select {
	case <-exp.deliveredCh:
	case <-ctx.Done():
		return fmt.Errorf("order %d (%s) timed out waiting for rider delivery: %w", idx, created.ID, ctx.Err())
	}

	// Read back order via owning customer GET /api/orders/:id and verify exact fields.
	getStatus, getBody, err := s.doRequest(ctx, http.MethodGet, "/api/orders/"+created.ID, cust.Token, nil, nil)
	if err != nil {
		return fmt.Errorf("order %d GET: %w", idx, err)
	}
	if getStatus != http.StatusOK {
		return fmt.Errorf("order %d GET returned %d: %s", idx, getStatus, getBody)
	}
	finalOrd, err := decodeOrder(getBody)
	if err != nil {
		return fmt.Errorf("order %d decode GET: %w; body=%s", idx, err, getBody)
	}
	if finalOrd.ID != created.ID ||
		finalOrd.Status != "DELIVERED" ||
		centsOf(finalOrd.Total) != totalCents ||
		finalOrd.IdempotencyKey != idemKey ||
		finalOrd.RiderID != nil ||
		finalOrd.DeliveredAt == nil ||
		finalOrd.CancelledAt != nil {
		return fmt.Errorf("order %d unexpected final GET order: %+v", idx, finalOrd)
	}
	return nil
}

func (s *simulator) transitionStatus(ctx context.Context, orderID, token, target string) (orderResponse, error) {
	body := []byte(fmt.Sprintf(`{"status":%q}`, target))
	status, respBody, err := s.doRequest(ctx, http.MethodPost, "/api/orders/"+orderID+"/status", token, nil, body)
	if err != nil {
		return orderResponse{}, err
	}
	if status != http.StatusOK {
		return orderResponse{}, fmt.Errorf("POST status=%s returned %d: %s", target, status, respBody)
	}
	ord, err := decodeOrder(respBody)
	if err != nil {
		return orderResponse{}, fmt.Errorf("decode status=%s response: %w; body=%s", target, err, respBody)
	}
	if ord.ID != orderID || ord.Status != target {
		return orderResponse{}, fmt.Errorf("status=%s response returned id=%s status=%s", target, ord.ID, ord.Status)
	}
	return ord, nil
}

func (s *simulator) doRequest(ctx context.Context, method, path, token string, headers map[string]string, body []byte) (int, []byte, error) {
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.cfg.baseURL+path, r)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, respBody, nil
}

func decodeOrder(body []byte) (orderResponse, error) {
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return orderResponse{}, err
	}
	for _, field := range []string{"id", "status", "total"} {
		if _, ok := raw[field]; !ok {
			return orderResponse{}, fmt.Errorf("missing required field %q", field)
		}
	}
	if _, ok := raw["total"].(float64); !ok {
		return orderResponse{}, fmt.Errorf("field total must be a JSON number, got %T", raw["total"])
	}
	var ord orderResponse
	if err := json.Unmarshal(body, &ord); err != nil {
		return orderResponse{}, err
	}
	return ord, nil
}

func nextWalkStep(current, center coords, maxWalkKm, stepMinM, stepMaxM float64, rng *rand.Rand) coords {
	step := stepMinM
	if stepMaxM > stepMinM {
		step = stepMinM + rng.Float64()*(stepMaxM-stepMinM)
	}
	if step <= 0 {
		return current
	}
	theta := rng.Float64() * 2 * math.Pi
	cand := moveMeters(current, step, theta)
	if haversineMeters(center, cand) <= maxWalkKm*1000.0 {
		return cand
	}

	// Steer back toward center with small angular jitter so riders bounce
	// smoothly inside the allowed radius instead of getting pinned on the edge.
	cosLat := math.Cos(center.Lat * math.Pi / 180.0)
	if math.Abs(cosLat) < 1e-3 {
		cosLat = 1e-3
	}
	north := (center.Lat - current.Lat) * metersPerDegreeLat
	east := (center.Lng - current.Lng) * metersPerDegreeLat * cosLat
	inward := math.Atan2(east, north) + (rng.Float64()-0.5)*(math.Pi/3)
	steered := moveMeters(current, step, inward)
	if haversineMeters(center, steered) <= maxWalkKm*1000.0 {
		return steered
	}
	// If step is larger than maxWalkKm, step straight toward center within bounds.
	straight := math.Atan2(east, north)
	distFromCenter := haversineMeters(center, current)
	if step > maxWalkKm*1000.0 {
		return moveMeters(center, maxWalkKm*1000.0*0.9, straight+math.Pi)
	}
	if step >= distFromCenter {
		return moveMeters(center, math.Min(step-distFromCenter, maxWalkKm*1000.0*0.5), straight)
	}
	return moveMeters(current, step, straight)
}

func moveMeters(from coords, meters, bearingRad float64) coords {
	cosLat := math.Cos(from.Lat * math.Pi / 180.0)
	if math.Abs(cosLat) < 1e-3 {
		return from
	}
	dLat := (meters * math.Cos(bearingRad)) / metersPerDegreeLat
	dLng := (meters * math.Sin(bearingRad)) / (metersPerDegreeLat * cosLat)
	lat := from.Lat + dLat
	if lat > 90 {
		lat = 90
	} else if lat < -90 {
		lat = -90
	}
	lng := from.Lng + dLng
	for lng > 180 {
		lng -= 360
	}
	for lng < -180 {
		lng += 360
	}
	return coords{Lat: lat, Lng: lng}
}

func haversineMeters(a, b coords) float64 {
	lat1 := a.Lat * math.Pi / 180.0
	lat2 := b.Lat * math.Pi / 180.0
	dLat := (b.Lat - a.Lat) * math.Pi / 180.0
	dLng := (b.Lng - a.Lng) * math.Pi / 180.0
	sinLat := math.Sin(dLat / 2)
	sinLng := math.Sin(dLng / 2)
	h := sinLat*sinLat + math.Cos(lat1)*math.Cos(lat2)*sinLng*sinLng
	if h > 1 {
		h = 1
	}
	return 2 * earthRadiusMeters * math.Asin(math.Sqrt(h))
}

func formatCents(cents int64) string {
	sign := ""
	if cents < 0 {
		sign = "-"
		cents = -cents
	}
	return fmt.Sprintf("%s%d.%02d", sign, cents/100, cents%100)
}

func centsOf(v float64) int64 {
	return int64(math.Round(v * 100))
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func parseCentsText(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("empty numeric text")
	}
	neg := false
	if strings.HasPrefix(s, "-") {
		neg = true
		s = s[1:]
	}
	whole, frac, hasDot := strings.Cut(s, ".")
	if hasDot {
		if len(frac) == 1 {
			frac += "0"
		} else if len(frac) > 2 {
			return 0, fmt.Errorf("unexpected precision %q", s)
		}
	} else {
		frac = "00"
	}
	w, err := strconv.ParseInt(whole, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse whole %q: %w", s, err)
	}
	f, err := strconv.ParseInt(frac, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse frac %q: %w", s, err)
	}
	total := w*100 + f
	if neg {
		total = -total
	}
	return total, nil
}
