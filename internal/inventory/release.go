package inventory

import (
	"context"
	_ "embed"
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
// failed with ErrMQUnavailable. Both strategies use release.lua: a rollback is
// rare, and the naive baseline only needs to race on the deduction itself.
//
// It returns releaseReleased or releaseNotReserved; an error means Redis could
// not be reached and the stock stays deducted (no oversell, just one unsold item).
func (s *Service) releaseStock(ctx context.Context, req reserveRequest) (string, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	keys := []string{stockKey(req.SKUID), buyersKey(req.SKUID), orderKey(req.OrderID)}
	return releaseScript.Run(ctx, s.rdb, keys, req.SKUID, req.UserID).Text()
}
