package queue

import (
	"context"
	"fmt"
	// "time"

	// "github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type Client struct {
	rdb         *redis.Client
	claimTokens map[string]string
}

func NewClient(ctx context.Context, address string) (*Client, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:     address,
		Password: "",
		DB:       0,
	})

	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to redis: %w", err)
	}

	return &Client{
		rdb: rdb,
	}, nil
}

func (c *Client) Close() error {
	return c.rdb.Close()
}

// func (c *Client) claimToken() string {
// 	return uuid.NewString()
// }

// func (c *Client) CooldownClaim(ctx context.Context, key string, ttl time.Duration) (bool, error) {
// 	token := c.claimToken()
// 	ok, err := c.rdb.SetNX(ctx, key, token, ttl).Result()
// 	if err != nil {
// 		return false, err
// 	}
// 	if ok {
// 		c.claimTokens[key] = token
// 	}
// 	return ok, nil
// }

// func (c *Client) CoolDownRemaining(ctx context.Context, key string) (time.Duration, error) {
// 	ttl, err := c.rdb.TTL(ctx, key).Result()
// 	if err != nil {
// 		return 0, err
// 	}
// 	if ttl < 0 {
// 		return 0, nil
// 	}
// 	return ttl, nil
// }

// var redisSript = redis.NewScript(`if redis.call('GET',KEYS[1]) == ARGV[1] then return
// redis.call('DEL',KEYS[1]) end return 0`)

// func (c *Client) CoolDownRelease(ctx context.Context, key string, token string) (bool, error) {
// 	res, err := redisSript.Run(ctx, c.rdb, []string{key}, token).Int()
// 	if err != nil {
// 		return false, err
// 	}
// 	return res == 1, nil
// }
