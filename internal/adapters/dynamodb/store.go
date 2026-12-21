// Package dynamodb implements app.OTPStore on Amazon DynamoDB.
//
// Single-table layout (see the README for the access patterns it serves):
//
//	pk = OTP#<request_id>, sk = META               the OTP itself
//	pk = OTP#<request_id>, sk = ATTEMPT#<unix_ns>  one delivery attempt
//
// Every item carries a "ttl" attribute (epoch seconds) used by DynamoDB TTL.
package dynamodb

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"relay/internal/domain"
)

const (
	attrPK             = "pk"
	attrSK             = "sk"
	attrTTL            = "ttl"
	attrClientID       = "client_id"
	attrPhone          = "phone"
	attrChannel        = "channel"
	attrCodeHash       = "code_hash"
	attrAttempts       = "attempts"
	attrUsed           = "used"
	attrCreatedAt      = "created_at"
	attrDeliveryStatus = "delivery_status"
	attrLeaseUntil     = "lease_until"
	attrDeliveredVia   = "delivered_via"
	attrDeliveredAt    = "delivered_at"
	attrProvider       = "provider"
	attrSuccess        = "success"
	attrError          = "error"

	skMeta = "META"
)

// Store is a DynamoDB-backed app.OTPStore.
type Store struct {
	client *dynamodb.Client
	table  string
}

// NewStore returns a Store using table.
func NewStore(client *dynamodb.Client, table string) *Store {
	return &Store{client: client, table: table}
}

func otpKey(requestID string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		attrPK: &types.AttributeValueMemberS{Value: "OTP#" + requestID},
		attrSK: &types.AttributeValueMemberS{Value: skMeta},
	}
}

func str(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }

func num(v int64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(v, 10)}
}

func isConditionFailed(err error) bool {
	var ccf *types.ConditionalCheckFailedException
	return errors.As(err, &ccf)
}

// Create implements app.OTPStore.
func (s *Store) Create(ctx context.Context, otp *domain.OTP) error {
	item := otpKey(otp.RequestID)
	item[attrTTL] = num(otp.ExpiresAt.Unix())
	item[attrClientID] = str(otp.ClientID)
	item[attrPhone] = str(otp.Phone)
	item[attrChannel] = str(string(otp.Channel))
	item[attrCodeHash] = &types.AttributeValueMemberB{Value: otp.CodeHash}
	item[attrAttempts] = num(int64(otp.Attempts))
	item[attrUsed] = &types.AttributeValueMemberBOOL{Value: otp.Used}
	item[attrCreatedAt] = str(otp.CreatedAt.UTC().Format(time.RFC3339Nano))
	item[attrDeliveryStatus] = str(string(otp.DeliveryStatus))

	_, err := s.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           &s.table,
		Item:                item,
		ConditionExpression: aws.String("attribute_not_exists(pk)"),
	})
	if err != nil {
		return fmt.Errorf("dynamodb put otp: %w", err)
	}
	return nil
}

// Get implements app.OTPStore.
func (s *Store) Get(ctx context.Context, requestID string) (*domain.OTP, error) {
	out, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      &s.table,
		Key:            otpKey(requestID),
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return nil, fmt.Errorf("dynamodb get otp: %w", err)
	}
	if out.Item == nil {
		return nil, domain.ErrOTPNotFound
	}
	return decodeOTP(requestID, out.Item)
}

func decodeOTP(requestID string, item map[string]types.AttributeValue) (*domain.OTP, error) {
	otp := &domain.OTP{RequestID: requestID}
	otp.ClientID = getS(item, attrClientID)
	otp.Phone = getS(item, attrPhone)
	otp.Channel = domain.Channel(getS(item, attrChannel))
	otp.DeliveryStatus = domain.DeliveryStatus(getS(item, attrDeliveryStatus))
	otp.DeliveredVia = domain.Channel(getS(item, attrDeliveredVia))
	if b, ok := item[attrCodeHash].(*types.AttributeValueMemberB); ok {
		otp.CodeHash = b.Value
	}
	if b, ok := item[attrUsed].(*types.AttributeValueMemberBOOL); ok {
		otp.Used = b.Value
	}
	attempts, err := getN(item, attrAttempts)
	if err != nil {
		return nil, err
	}
	otp.Attempts = int(attempts)
	ttl, err := getN(item, attrTTL)
	if err != nil {
		return nil, err
	}
	otp.ExpiresAt = time.Unix(ttl, 0).UTC()
	if otp.CreatedAt, err = getTime(item, attrCreatedAt); err != nil {
		return nil, err
	}
	if otp.DeliveredAt, err = getTime(item, attrDeliveredAt); err != nil {
		return nil, err
	}
	return otp, nil
}

func getS(item map[string]types.AttributeValue, name string) string {
	if v, ok := item[name].(*types.AttributeValueMemberS); ok {
		return v.Value
	}
	return ""
}

func getN(item map[string]types.AttributeValue, name string) (int64, error) {
	v, ok := item[name].(*types.AttributeValueMemberN)
	if !ok {
		return 0, nil
	}
	n, err := strconv.ParseInt(v.Value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("attribute %s: %w", name, err)
	}
	return n, nil
}

func getTime(item map[string]types.AttributeValue, name string) (time.Time, error) {
	s := getS(item, name)
	if s == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("attribute %s: %w", name, err)
	}
	return t, nil
}

// IncrementAttempts implements app.OTPStore.
func (s *Store) IncrementAttempts(ctx context.Context, requestID string, limit int) error {
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                &s.table,
		Key:                      otpKey(requestID),
		UpdateExpression:         aws.String("SET #attempts = #attempts + :one"),
		ConditionExpression:      aws.String("attribute_exists(pk) AND #attempts < :max"),
		ExpressionAttributeNames: map[string]string{"#attempts": attrAttempts},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":one": num(1),
			":max": num(int64(limit)),
		},
	})
	if isConditionFailed(err) {
		return domain.ErrTooManyAttempts
	}
	if err != nil {
		return fmt.Errorf("dynamodb increment attempts: %w", err)
	}
	return nil
}

// MarkUsed implements app.OTPStore.
func (s *Store) MarkUsed(ctx context.Context, requestID string) error {
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                &s.table,
		Key:                      otpKey(requestID),
		UpdateExpression:         aws.String("SET #used = :true"),
		ConditionExpression:      aws.String("attribute_exists(pk) AND #used = :false"),
		ExpressionAttributeNames: map[string]string{"#used": attrUsed},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":true":  &types.AttributeValueMemberBOOL{Value: true},
			":false": &types.AttributeValueMemberBOOL{Value: false},
		},
	})
	if isConditionFailed(err) {
		return domain.ErrAlreadyUsed
	}
	if err != nil {
		return fmt.Errorf("dynamodb mark used: %w", err)
	}
	return nil
}

// ClaimDelivery implements app.OTPStore.
func (s *Store) ClaimDelivery(ctx context.Context, requestID string, now, leaseUntil time.Time) error {
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:           &s.table,
		Key:                 otpKey(requestID),
		UpdateExpression:    aws.String("SET #status = :sending, #lease = :until"),
		ConditionExpression: aws.String("#status = :queued OR (#status = :sending AND #lease < :now)"),
		ExpressionAttributeNames: map[string]string{
			"#status": attrDeliveryStatus,
			"#lease":  attrLeaseUntil,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":queued":  str(string(domain.DeliveryQueued)),
			":sending": str(string(domain.DeliverySending)),
			":now":     num(now.UnixMilli()),
			":until":   num(leaseUntil.UnixMilli()),
		},
	})
	if isConditionFailed(err) {
		return domain.ErrDeliveryNotClaimable
	}
	if err != nil {
		return fmt.Errorf("dynamodb claim delivery: %w", err)
	}
	return nil
}

// MarkDelivered implements app.OTPStore.
func (s *Store) MarkDelivered(ctx context.Context, requestID string, via domain.Channel, at time.Time) error {
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:           &s.table,
		Key:                 otpKey(requestID),
		UpdateExpression:    aws.String("SET #status = :sent, #via = :via, #at = :at REMOVE #lease"),
		ConditionExpression: aws.String("attribute_exists(pk)"),
		ExpressionAttributeNames: map[string]string{
			"#status": attrDeliveryStatus,
			"#via":    attrDeliveredVia,
			"#at":     attrDeliveredAt,
			"#lease":  attrLeaseUntil,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":sent": str(string(domain.DeliverySent)),
			":via":  str(string(via)),
			":at":   str(at.UTC().Format(time.RFC3339Nano)),
		},
	})
	if isConditionFailed(err) {
		return domain.ErrOTPNotFound
	}
	if err != nil {
		return fmt.Errorf("dynamodb mark delivered: %w", err)
	}
	return nil
}

// ReleaseDelivery implements app.OTPStore.
func (s *Store) ReleaseDelivery(ctx context.Context, requestID string) error {
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:           &s.table,
		Key:                 otpKey(requestID),
		UpdateExpression:    aws.String("SET #status = :queued REMOVE #lease"),
		ConditionExpression: aws.String("#status = :sending"),
		ExpressionAttributeNames: map[string]string{
			"#status": attrDeliveryStatus,
			"#lease":  attrLeaseUntil,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":queued":  str(string(domain.DeliveryQueued)),
			":sending": str(string(domain.DeliverySending)),
		},
	})
	if err != nil && !isConditionFailed(err) {
		return fmt.Errorf("dynamodb release delivery: %w", err)
	}
	return nil
}

// RecordAttempt implements app.OTPStore.
func (s *Store) RecordAttempt(ctx context.Context, a domain.DeliveryAttempt, expiresAt time.Time) error {
	item := map[string]types.AttributeValue{
		attrPK:       str("OTP#" + a.RequestID),
		attrSK:       str("ATTEMPT#" + strconv.FormatInt(a.At.UnixNano(), 10)),
		attrTTL:      num(expiresAt.Unix()),
		attrChannel:  str(string(a.Channel)),
		attrProvider: str(a.Provider),
		attrSuccess:  &types.AttributeValueMemberBOOL{Value: a.Success},
	}
	if a.Error != "" {
		item[attrError] = str(a.Error)
	}
	if _, err := s.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &s.table, Item: item}); err != nil {
		return fmt.Errorf("dynamodb put attempt: %w", err)
	}
	return nil
}

// ListAttempts returns the delivery attempts of a request, oldest first.
func (s *Store) ListAttempts(ctx context.Context, requestID string) ([]domain.DeliveryAttempt, error) {
	out, err := s.client.Query(ctx, &dynamodb.QueryInput{
		TableName:              &s.table,
		KeyConditionExpression: aws.String("pk = :pk AND begins_with(sk, :prefix)"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk":     str("OTP#" + requestID),
			":prefix": str("ATTEMPT#"),
		},
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return nil, fmt.Errorf("dynamodb query attempts: %w", err)
	}
	attempts := make([]domain.DeliveryAttempt, 0, len(out.Items))
	for _, item := range out.Items {
		a := domain.DeliveryAttempt{
			RequestID: requestID,
			Channel:   domain.Channel(getS(item, attrChannel)),
			Provider:  getS(item, attrProvider),
			Error:     getS(item, attrError),
		}
		if b, ok := item[attrSuccess].(*types.AttributeValueMemberBOOL); ok {
			a.Success = b.Value
		}
		if ns, err := strconv.ParseInt(getS(item, attrSK)[len("ATTEMPT#"):], 10, 64); err == nil {
			a.At = time.Unix(0, ns).UTC()
		}
		attempts = append(attempts, a)
	}
	return attempts, nil
}
