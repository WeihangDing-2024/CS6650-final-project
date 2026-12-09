package inventory

import (
	"context"
	_ "embed"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Results returned by release.lua.
const (
	releaseReleased    = "RELEASED"
	releaseNotReserved = "NOT_RESERVED"
)

//go:embed lua/release.lua
var releaseSrc string

var releaseScript = redis.NewScript(releaseSrc)

// releaseTimeout bounds a rollback. It does not depend on the request's
// context: the rollback must still run when the caller has already given up.
const releaseTimeout = time.Second

// releaseStock gives back the stock this request deducted, after the publish
// failed with ErrMQUnavailable. Every strategy uses release.lua for the state
// check: a rollback is rare, and the naive baseline only needs to race on the
// deduction itself.
//
// For the db strategies release.lua leaves stock:{sku_id} alone, and once it
// has marked the order released, the unit goes back to Postgres. Marking first
// means a second release finds NOT_RESERVED and cannot give it back twice.
//
// If release.lua returns an error, it may still have run (reply lost on a read
// timeout or a dropped connection), so the order is read again: if this
// request's order is now released, the script ran and the rollback carries on
// (#26). Only this request can release its own reservation, so a released
// order here means this script did it.
//
// It returns releaseReleased or releaseNotReserved. An error with
// releaseNotReserved or "" means nothing was released, or that could not be
// checked: the stock stays deducted, no oversell, one unit unsold. An error
// with releaseReleased means the order is released but Postgres did not get
// the unit back: also one unit unsold.
func (s *Service) releaseStock(ctx context.Context, req reserveRequest) (string, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	inRedis := "1"
	if s.cfg.Strategy.UsesPostgres() {
		inRedis = "0"
	}
	keys := []string{stockKey(req.SKUID), buyersKey(req.SKUID), orderKey(req.OrderID)}
	result, err := releaseScript.Run(ctx, s.rdb, keys, req.SKUID, req.UserID, inRedis).Text()
	if err != nil {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
		ran, cerr := s.orderIs(cctx, req, "released")
		cancel()
		if cerr != nil || !ran {
			return result, err
		}
		result, err = releaseReleased, nil // it ran; only the reply was lost
	}
	if result != releaseReleased || inRedis == "1" {
		return result, err
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	if err := s.cfg.DB.Restore(rctx, req.SKUID); err != nil {
		return result, fmt.Errorf("order released, but postgres stock not given back: %w", err)
	}
	return result, nil
}
