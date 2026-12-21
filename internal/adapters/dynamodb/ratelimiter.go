package dynamodb

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"relay/internal/resilience"
)

const (
	attrTokens    = "tokens"
	attrUpdatedAt = "updated_at"
	skBucket      = "BUCKET"

	// maxLimiterRetries bounds the optimistic-concurrency loop.
	maxLimiterRetries = 8
	// bucketIdleMargin is added to the time a bucket needs to refill before
	// DynamoDB TTL may delete it.
	bucketIdleMargin = time.Minute
)

// RateLimiter is an app.RateLimiter whose buckets live in DynamoDB, so the
// limits hold across any number of API instances.
//
//	pk = RL#<key>, sk = BUCKET, tokens (thousandths), updated_at (unix µs), ttl
//
// Taking a token is optimistic: read the bucket, compute the new state with
// resilience.Take, and write it back only if nobody changed it in between
// (conditional write). On a conflict the operation is replayed.
type RateLimiter struct {
	client *dynamodb.Client
	table  string
	now    func() time.Time
}

// NewRateLimiter returns a limiter storing its buckets in table.
func NewRateLimiter(client *dynamodb.Client, table string, now func() time.Time) *RateLimiter {
	return &RateLimiter{client: client, table: table, now: now}
}

// Allow implements app.RateLimiter.
func (l *RateLimiter) Allow(ctx context.Context, key string, rate resilience.Rate) (bool, time.Duration, error) {
	itemKey := map[string]types.AttributeValue{
		attrPK: str("RL#" + key),
		attrSK: str(skBucket),
	}

	for range maxLimiterRetries {
		out, err := l.client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName:      &l.table,
			Key:            itemKey,
			ConsistentRead: aws.Bool(true),
		})
		if err != nil {
			return false, 0, fmt.Errorf("dynamodb get bucket: %w", err)
		}

		var current resilience.Bucket
		exists := out.Item != nil
		if exists {
			tokens, err := getN(out.Item, attrTokens)
			if err != nil {
				return false, 0, err
			}
			updated, err := getN(out.Item, attrUpdatedAt)
			if err != nil {
				return false, 0, err
			}
			current = resilience.Bucket{MilliTokens: tokens, UpdatedAt: time.UnixMicro(updated)}
		}

		now := l.now()
		next, allowed, retryAfter := resilience.Take(current, rate, now)
		if !allowed {
			return false, retryAfter, nil
		}

		// Write only if the bucket is still as we read it.
		put := &dynamodb.PutItemInput{
			TableName: &l.table,
			Item: map[string]types.AttributeValue{
				attrPK:        itemKey[attrPK],
				attrSK:        itemKey[attrSK],
				attrTokens:    num(next.MilliTokens),
				attrUpdatedAt: num(next.UpdatedAt.UnixMicro()),
				attrTTL:       num(now.Add(refillTime(rate) + bucketIdleMargin).Unix()),
			},
		}
		if exists {
			put.ConditionExpression = aws.String("#tokens = :tokens AND #updated = :updated")
			put.ExpressionAttributeNames = map[string]string{"#tokens": attrTokens, "#updated": attrUpdatedAt}
			put.ExpressionAttributeValues = map[string]types.AttributeValue{
				":tokens":  num(current.MilliTokens),
				":updated": num(current.UpdatedAt.UnixMicro()),
			}
		} else {
			put.ConditionExpression = aws.String("attribute_not_exists(pk)")
		}

		_, err = l.client.PutItem(ctx, put)
		if isConditionFailed(err) {
			continue // another instance took a token first: replay
		}
		if err != nil {
			return false, 0, fmt.Errorf("dynamodb put bucket: %w", err)
		}
		return true, 0, nil
	}

	// Still losing the race after several replays means the key is being
	// hammered: refusing is the safe answer.
	return false, time.Second, nil
}

// refillTime is how long an empty bucket takes to fill up. A full bucket is
// equivalent to no bucket, so the item can expire after that.
func refillTime(rate resilience.Rate) time.Duration {
	if rate.PerSecond <= 0 {
		return 24 * time.Hour
	}
	return time.Duration(float64(rate.Burst) / rate.PerSecond * float64(time.Second))
}
