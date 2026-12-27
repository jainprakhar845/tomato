package redis

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// DefaultRiderPingTTL is how long a rider's presence key lives after a ping
// when RIDER_OFFLINE_SECONDS is not configured (PLAN §6, §14).
const DefaultRiderPingTTL = 60 * time.Second

// DefaultPingCheckBatchSize bounds how many EXISTS commands are sent per Redis
// pipeline in FindMissingPings.
const DefaultPingCheckBatchSize = 500

// maxGeoLatitude is the highest latitude a Redis GEO set can index. The API
// accepts latitudes up to ±90, so the GEO entry of a rider beyond this limit
// is clamped; pos: keeps the exact coordinates.
const maxGeoLatitude = 85.05112878

// RiderLocationStore records rider positions and presence in Redis.
type RiderLocationStore struct {
	client  *goredis.Client
	pingTTL time.Duration
}

// NewRiderLocationStore returns a RiderLocationStore backed by client. The
// presence key lives for DefaultRiderPingTTL; WithPingTTL applies
// RIDER_OFFLINE_SECONDS.
func NewRiderLocationStore(client *goredis.Client) *RiderLocationStore {
	return &RiderLocationStore{client: client, pingTTL: DefaultRiderPingTTL}
}

// WithPingTTL sets how long ping:{rider_id} lives after each ping. A
// non-positive value keeps the current TTL.
func (s *RiderLocationStore) WithPingTTL(ttl time.Duration) *RiderLocationStore {
	if ttl > 0 {
		s.pingTTL = ttl
	}
	return s
}

// RecordPing stores a rider's position and refreshes their presence key in one
// atomic Redis transaction (GEOADD, HSET pos:, SET ping: ... GET). It returns
// true when the presence key did not exist before this call, which tells the
// caller to write the online transition to Postgres (PLAN §8.7).
//
// The transaction reports the first command that failed, and it reports the
// Nil reply of SET ... GET (no previous key) the same way. So the transaction
// error is used only when every command carries it (a failed connection);
// otherwise each command's own result decides.
func (s *RiderLocationStore) RecordPing(ctx context.Context, cityID, riderID string, lat, lng float64, receivedAt time.Time) (bool, error) {
	if s == nil || s.client == nil {
		return false, errors.New("redis: rider location client is nil")
	}
	if err := validateRiderIDs(cityID, riderID); err != nil {
		return false, err
	}
	if err := validateCoordinates(lat, lng); err != nil {
		return false, err
	}

	var (
		geoCmd  *goredis.IntCmd
		posCmd  *goredis.IntCmd
		pingCmd *goredis.StatusCmd
	)
	_, txErr := s.client.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
		geoCmd = pipe.GeoAdd(ctx, GeoRidersKey(cityID), &goredis.GeoLocation{
			Name:      riderID,
			Longitude: lng,
			Latitude:  geoLatitude(lat),
		})
		posCmd = pipe.HSet(ctx, PosKey(riderID),
			"lat", strconv.FormatFloat(lat, 'f', -1, 64),
			"lng", strconv.FormatFloat(lng, 'f', -1, 64),
			"ts", strconv.FormatInt(receivedAt.UnixMilli(), 10),
		)
		pingCmd = pipe.SetArgs(ctx, PingKey(riderID), "1", goredis.SetArgs{
			TTL: s.pingTTL,
			Get: true,
		})
		return nil
	})
	if err := sharedCommandError(txErr, geoCmd, posCmd, pingCmd); err != nil {
		return false, fmt.Errorf("redis: record rider %s ping: %w", riderID, err)
	}
	if err := geoCmd.Err(); err != nil {
		return false, fmt.Errorf("redis: add rider %s to GEO set: %w", riderID, err)
	}
	if err := posCmd.Err(); err != nil {
		return false, fmt.Errorf("redis: store rider %s position: %w", riderID, err)
	}
	_, err := pingCmd.Result()
	if err != nil && !errors.Is(err, goredis.Nil) {
		return false, fmt.Errorf("redis: refresh rider %s ping: %w", riderID, err)
	}
	// A Nil reply from SET ... GET means no ping key existed: the rider was
	// offline as far as Redis knows.
	return errors.Is(err, goredis.Nil), nil
}

// sharedCommandError returns the transaction error when every command carries
// that same error, which is how a failed connection is reported, and nil
// otherwise. The Nil reply of SET ... GET is never a transaction failure.
func sharedCommandError(txErr error, cmds ...goredis.Cmder) error {
	if txErr == nil || errors.Is(txErr, goredis.Nil) {
		return nil
	}
	for _, cmd := range cmds {
		if cmd == nil || !(errors.Is(cmd.Err(), txErr) || errors.Is(txErr, cmd.Err())) {
			return nil
		}
	}
	return txErr
}

// geoLatitude clamps lat to the range a Redis GEO set can index.
func geoLatitude(lat float64) float64 {
	switch {
	case lat > maxGeoLatitude:
		return maxGeoLatitude
	case lat < -maxGeoLatitude:
		return -maxGeoLatitude
	}
	return lat
}

// ClearPing removes ping:{rider_id} and keeps the rider's position. It is the
// compensation for a ping whose Postgres online transition did not happen:
// without it the key would make every later ping look like steady state and
// the rider would stay offline in Postgres for as long as they kept pinging
// (PLAN §8.7). Removing the key is always safe; it can only cause the online
// transition to be attempted again on the next ping.
func (s *RiderLocationStore) ClearPing(ctx context.Context, riderID string) error {
	if s == nil || s.client == nil {
		return errors.New("redis: rider location client is nil")
	}
	if strings.TrimSpace(riderID) == "" {
		return errors.New("redis: rider_id is required to clear a ping")
	}
	if err := s.client.Del(ctx, PingKey(riderID)).Err(); err != nil {
		return fmt.Errorf("redis: clear rider %s ping: %w", riderID, err)
	}
	return nil
}

// UndoPing removes every key a ping wrote: the GEO membership, the position
// and the presence key. It is used when a ping must leave no trace because
// its rider does not exist in the token's city.
func (s *RiderLocationStore) UndoPing(ctx context.Context, cityID, riderID string) error {
	if s == nil || s.client == nil {
		return errors.New("redis: rider location client is nil")
	}
	if err := validateRiderIDs(cityID, riderID); err != nil {
		return err
	}
	var geoCmd, keysCmd *goredis.IntCmd
	_, txErr := s.client.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
		geoCmd = pipe.ZRem(ctx, GeoRidersKey(cityID), riderID)
		keysCmd = pipe.Del(ctx, PosKey(riderID), PingKey(riderID))
		return nil
	})
	if err := sharedCommandError(txErr, geoCmd, keysCmd); err != nil {
		return fmt.Errorf("redis: undo rider %s ping: %w", riderID, err)
	}
	if err := geoCmd.Err(); err != nil {
		return fmt.Errorf("redis: remove rider %s from GEO set: %w", riderID, err)
	}
	if err := keysCmd.Err(); err != nil {
		return fmt.Errorf("redis: remove rider %s position and ping: %w", riderID, err)
	}
	return nil
}

// FindMissingPings checks ping:{rider_id} existence for riderIDs using batched
// Redis pipelines and returns the subset whose presence key is missing (PLAN
// §8.7). Any Redis error aborts the check rather than reporting a rider as
// missing.
func (s *RiderLocationStore) FindMissingPings(ctx context.Context, riderIDs []string, batchSize int) ([]string, error) {
	if s == nil || s.client == nil {
		return nil, errors.New("redis: rider location client is nil")
	}
	if len(riderIDs) == 0 {
		return nil, nil
	}
	if batchSize <= 0 {
		batchSize = DefaultPingCheckBatchSize
	}

	var missing []string
	for start := 0; start < len(riderIDs); start += batchSize {
		end := start + batchSize
		if end > len(riderIDs) {
			end = len(riderIDs)
		}
		batch := riderIDs[start:end]
		cmds := make([]*goredis.IntCmd, len(batch))
		_, err := s.client.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
			for i, riderID := range batch {
				if strings.TrimSpace(riderID) == "" {
					return errors.New("redis: rider_id is required to check ping presence")
				}
				cmds[i] = pipe.Exists(ctx, PingKey(riderID))
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("redis: check rider ping keys: %w", err)
		}
		for i, cmd := range cmds {
			n, err := cmd.Result()
			if err != nil {
				return nil, fmt.Errorf("redis: check rider %s ping key: %w", batch[i], err)
			}
			if n == 0 {
				missing = append(missing, batch[i])
			}
		}
	}
	return missing, nil
}

// RemoveFromGeo removes riderID from geo:riders:{city_id}. It is called by the
// offline sweep only after Postgres's compare-and-set marked the rider offline
// (PLAN §8.7). It leaves pos:{rider_id} untouched.
func (s *RiderLocationStore) RemoveFromGeo(ctx context.Context, cityID, riderID string) error {
	if s == nil || s.client == nil {
		return errors.New("redis: rider location client is nil")
	}
	if err := validateRiderIDs(cityID, riderID); err != nil {
		return err
	}
	if err := s.client.ZRem(ctx, GeoRidersKey(cityID), riderID).Err(); err != nil {
		return fmt.Errorf("redis: remove rider %s from city %s GEO set: %w", riderID, cityID, err)
	}
	return nil
}

// RemoveFromGeoIfPingMissing removes riderID from geo:riders:{city_id} only
// when ping:{rider_id} does not exist. It is used by the offline sweep's
// durable retry path so a rider who pinged back online between the CAS and the
// retry is never removed from GEO. It returns true when the member was removed
// and false when a live ping kept it in place. pos:{rider_id} is untouched.
func (s *RiderLocationStore) RemoveFromGeoIfPingMissing(ctx context.Context, cityID, riderID string) (bool, error) {
	if s == nil || s.client == nil {
		return false, errors.New("redis: rider location client is nil")
	}
	if err := validateRiderIDs(cityID, riderID); err != nil {
		return false, err
	}
	const script = `
if redis.call('EXISTS', KEYS[1]) == 1 then
  return 0
end
redis.call('ZREM', KEYS[2], ARGV[1])
return 1`
	removed, err := s.client.Eval(ctx, script, []string{PingKey(riderID), GeoRidersKey(cityID)}, riderID).Int64()
	if err != nil {
		return false, fmt.Errorf("redis: remove rider %s from city %s GEO set if ping missing: %w", riderID, cityID, err)
	}
	return removed == 1, nil
}

func validateRiderIDs(cityID, riderID string) error {
	if strings.TrimSpace(cityID) == "" || strings.TrimSpace(riderID) == "" {
		return errors.New("redis: city_id and rider_id are required to record a rider ping")
	}
	return nil
}

func validateCoordinates(lat, lng float64) error {
	switch {
	case math.IsNaN(lat) || math.IsInf(lat, 0) || lat < -90 || lat > 90:
		return errors.New("redis: lat must be a finite number in [-90, 90]")
	case math.IsNaN(lng) || math.IsInf(lng, 0) || lng < -180 || lng > 180:
		return errors.New("redis: lng must be a finite number in [-180, 180]")
	}
	return nil
}
