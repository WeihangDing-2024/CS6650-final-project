// create.go: POST /orders. The steps run in the order of the package doc;
// the responses they write are in respond.go.
package orderapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"regexp"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"flashsale/internal/platform"
)

// IDs end up inside Redis keys, so no ':' separators and bounded length.
var (
	idPattern   = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	idemPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{8,64}$`)
)

type createOrderRequest struct {
	SKUID  string `json:"sku_id"`
	UserID string `json:"user_id"`
}

func (h *Handler) createOrder(c *gin.Context) {
	// 1. Legal params? -> 400
	var req createOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		h.fail(c, http.StatusBadRequest, CodeInvalidRequest, `body must be JSON: {"sku_id": "...", "user_id": "..."}`, "", "invalid")
		return
	}
	idemKey := c.GetHeader(IdempotencyKeyHeader)
	switch {
	case !idPattern.MatchString(req.SKUID):
		h.fail(c, http.StatusBadRequest, CodeInvalidRequest, "sku_id is required: 1-64 chars of [A-Za-z0-9_-]", "", "invalid")
		return
	case !idPattern.MatchString(req.UserID):
		h.fail(c, http.StatusBadRequest, CodeInvalidRequest, "user_id is required: 1-64 chars of [A-Za-z0-9_-]", "", "invalid")
		return
	case !idemPattern.MatchString(idemKey):
		h.fail(c, http.StatusBadRequest, CodeInvalidRequest, "Idempotency-Key header is required: 8-64 chars of [A-Za-z0-9_-] (a UUID works)", "", "invalid")
		return
	}

	// 2. Rate limit (RATE_LIMIT_MODE: local / redis / off) -> 429
	ctx := c.Request.Context()
	lctx, lcancel := context.WithTimeout(ctx, h.cfg.RedisTimeout)
	allowed := h.limiter.Allow(lctx)
	lcancel()
	if !allowed {
		c.Header("Retry-After", "1")
		h.fail(c, http.StatusTooManyRequests, CodeRateLimited, "too many requests; retry later with the same Idempotency-Key", "", "rate_limited")
		return
	}

	// 3. Idempotency check in Redis -> 503 if Redis is down or slow
	rctx, rcancel := context.WithTimeout(ctx, h.cfg.RedisTimeout)
	defer rcancel()
	reqHash := hashRequest(req)
	candidate, _ := uuid.NewV7() // time-ordered: friendlier to the Postgres primary-key index
	token := candidate.String()  // unique per request, so it doubles as the lock token
	claim, err := h.store.ClaimKey(rctx, req.UserID, idemKey, candidate.String(), reqHash, token, h.cfg.IdemTTL, h.cfg.LockTTL)
	if err != nil {
		h.redisUnavailable(c, err)
		return
	}
	orderID := claim.OrderID
	if claim.Lock == LockHeld {
		// Released on every way out of this handler. Its own context: the
		// request's may already be cancelled or past the Redis timeout.
		defer func() {
			uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), h.cfg.RedisTimeout)
			defer cancel()
			if err := h.store.ReleaseLock(uctx, req.UserID, idemKey, token); err != nil {
				h.warn(c, "in-flight lock release failed; it will expire", orderID, err)
			}
		}()
	}

	// 3b. Key seen before ("check status in redis"): answer from what we know.
	if !claim.IsNew {
		c.Header("Idempotent-Replayed", "true")
		if claim.ReqHash != reqHash {
			h.fail(c, http.StatusUnprocessableEntity, CodeKeyReused, "this Idempotency-Key was already used for a different request", orderID, "key_reused")
			return
		}
		if claim.Result != "" { // rejected before: same answer, Inventory not called
			h.rejected(c, claim.Result, orderID)
			return
		}
		if claim.Lock == LockBusy {
			// Another request with this key is calling Inventory now. Letting
			// this one through too could make Inventory publish for one and
			// roll back for the other at the same time: an oversell.
			c.Header("Retry-After", "1")
			h.fail(c, http.StatusConflict, CodeInProgress, "a request with this Idempotency-Key is still being processed; retry later with the same key", orderID, "in_progress")
			return
		}
		st, err := h.store.OrderStatus(rctx, orderID)
		if err != nil {
			h.redisUnavailable(c, err)
			return
		}
		if st == StatusConfirmed {
			h.accepted(c, orderID, req, st, "replayed")
			return
		}
		// none / reserved / released: the earlier attempt may not have
		// finished. Calling Inventory again with the SAME order_id is safe:
		// reserve.lua answers ALREADY_RESERVED instead of deducting twice,
		// and Inventory re-publishes to the MQ in that case.
	}

	// 4. Ask Inventory to reserve one unit.
	ictx, icancel := context.WithTimeout(ctx, h.cfg.InventoryTimeout)
	defer icancel()
	reply, err := h.inv.Reserve(ictx, ReserveRequest{OrderID: orderID, UserID: req.UserID, SKUID: req.SKUID}, platform.RequestID(c))
	if err != nil {
		h.inventoryUnknown(c, orderID, req, err)
		return
	}

	// 5. Map Inventory's answer to the client response.
	switch {
	case reply.HTTPStatus == http.StatusCreated || reply.HTTPStatus == http.StatusOK:
		outcome := "reserved"
		if !claim.IsNew {
			outcome = "replayed"
		}
		h.accepted(c, orderID, req, Status(reply.Status), outcome)

	case reply.ErrorCode == CodeSoldOut || reply.ErrorCode == CodeLimitExceeded || reply.ErrorCode == CodeSKUNotFound:
		// Final: remember it so a retry is answered without Inventory.
		// Best effort -- if this write is lost, a retry just asks Inventory
		// again and gets the same answer.
		_ = h.store.RememberResult(context.WithoutCancel(ctx), req.UserID, idemKey, reply.ErrorCode)
		h.rejected(c, reply.ErrorCode, orderID)

	case reply.HTTPStatus == http.StatusServiceUnavailable:
		// MQ_UNAVAILABLE (rolled back), MQ_TIMEOUT (not rolled back) or
		// REDIS_UNAVAILABLE. All are safe to retry with the same order_id.
		c.Header("Retry-After", "1")
		h.fail(c, http.StatusServiceUnavailable, CodeInventoryUnavailable,
			"inventory could not complete the reservation ("+reply.ErrorCode+"); retry with the same Idempotency-Key",
			orderID, "inventory_"+strings.ToLower(reply.ErrorCode))

	case reply.HTTPStatus == http.StatusBadRequest:
		// We validated the same fields, so this is a contract mismatch.
		h.fail(c, http.StatusInternalServerError, CodeInternal, "inventory rejected the request: "+reply.ErrorCode, orderID, "error")

	default:
		h.inventoryUnknown(c, orderID, req, nil)
	}
}

// inventoryUnknown: Inventory timed out or gave no usable answer, so the
// reservation may or may not have happened. Look at Redis first.
func (h *Handler) inventoryUnknown(c *gin.Context, orderID string, req createOrderRequest, cause error) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(c.Request.Context()), h.cfg.RedisTimeout)
	defer cancel()
	if st, err := h.store.OrderStatus(rctx, orderID); err == nil && st == StatusConfirmed {
		h.accepted(c, orderID, req, st, "reserved") // done; only the reply was lost
		return
	}
	// "reserved" is not enough to say yes: the MQ publish may not have
	// happened. A retry with the same key makes Inventory re-publish.
	h.warn(c, "inventory call failed", orderID, cause)
	c.Header("Retry-After", "1")
	h.fail(c, http.StatusServiceUnavailable, CodeInventoryUnavailable, "inventory did not answer; retry with the same Idempotency-Key", orderID, "inventory_unavailable")
}

// hashRequest fingerprints the body so a key reused for a different sku is
// caught (422) instead of silently replaying the old order.
func hashRequest(r createOrderRequest) string {
	sum := sha256.Sum256([]byte(r.SKUID + "\x00" + r.UserID))
	return hex.EncodeToString(sum[:8])
}
