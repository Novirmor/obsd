package store

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// Peer-forward claims make a forwarded sub-batch land exactly once when the
// forwarding ingester cannot tell whether the peer wrote it (a timeout or a
// lost response). Each sub-batch carries an id; whoever sets
// obsd:fwd:<id> first with SET NX writes the rows:
//
//   - the peer claims it with "p" before writing and sets "d" once the
//     write is acknowledged (deleting the claim if the write fails);
//   - the origin, falling back after an error, claims it with "o" and
//     writes locally only if that claim wins.
//
// A claim outlives any retry of the same request (forwardClaimTTL).
const (
	ForwardPeer   = "p"
	ForwardDone   = "d"
	ForwardOrigin = "o"

	forwardClaimTTL = 10 * time.Minute
)

// ErrNoForwardClaims reports that no Valkey cluster client is configured.
var ErrNoForwardClaims = errors.New("peer forward claims need the Valkey cluster")

func forwardClaimKey(id string) string { return "obsd:fwd:" + id }

func (s *Store) forwardClient() redis.UniversalClient {
	if s.cluster == nil {
		return nil
	}
	return s.cluster.c
}

// ClaimForward sets the claim for id to who if nobody holds it. It returns
// whether the claim was won and, if not, the current holder ("" when the
// key vanished between the two calls: the caller may try again).
func (s *Store) ClaimForward(ctx context.Context, id, who string) (bool, string, error) {
	c := s.forwardClient()
	if c == nil {
		return false, "", ErrNoForwardClaims
	}
	ok, err := c.SetNX(ctx, forwardClaimKey(id), who, forwardClaimTTL).Result()
	if err != nil || ok {
		return ok, "", err
	}
	cur, err := c.Get(ctx, forwardClaimKey(id)).Result()
	if errors.Is(err, redis.Nil) {
		return false, "", nil
	}
	return false, cur, err
}

// FinishForward records the peer's outcome for a claim it holds: done after
// an acknowledged write, released (so the origin may take over) otherwise.
func (s *Store) FinishForward(ctx context.Context, id string, written bool) error {
	c := s.forwardClient()
	if c == nil {
		return ErrNoForwardClaims
	}
	if written {
		return c.Set(ctx, forwardClaimKey(id), ForwardDone, forwardClaimTTL).Err()
	}
	return c.Del(ctx, forwardClaimKey(id)).Err()
}

// ForwardState returns the current holder of id's claim, "" if none.
func (s *Store) ForwardState(ctx context.Context, id string) (string, error) {
	c := s.forwardClient()
	if c == nil {
		return "", ErrNoForwardClaims
	}
	cur, err := c.Get(ctx, forwardClaimKey(id)).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	return cur, err
}
