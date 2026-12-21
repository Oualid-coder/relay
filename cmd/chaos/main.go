// Command chaos runs a measured failure scenario against the local stack:
// it sends OTPs at a steady rate, takes the SMS provider down in the middle,
// brings it back, waits for the queue to drain and reports what really
// happened. Delivery figures come from DynamoDB (the source of truth), the
// resilience figures from the worker's metrics.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type options struct {
	total        int
	perSecond    int
	clients      int
	tokenURL     string
	outageFrom   float64
	outageTo     float64
	apiURL       string
	workerURL    string
	table        string
	drainTimeout time.Duration
}

func main() {
	var o options
	flag.IntVar(&o.total, "n", 1000, "number of OTPs to send")
	flag.IntVar(&o.perSecond, "rate", 25, "OTPs sent per second")
	flag.IntVar(&o.clients, "clients", len(tenants), "number of TEST tenants the load is spread over (1 to 5)")
	flag.StringVar(&o.tokenURL, "token-url", "http://localhost:8740/realms/relay/protocol/openid-connect/token", "OIDC token endpoint")
	flag.Float64Var(&o.outageFrom, "outage-from", 0.3, "fraction of the run at which the SMS provider goes down")
	flag.Float64Var(&o.outageTo, "outage-to", 0.7, "fraction of the run at which the SMS provider comes back")
	flag.StringVar(&o.apiURL, "api", "http://localhost:8780", "base URL of the REST API")
	flag.StringVar(&o.workerURL, "worker", "http://localhost:8781", "base URL of the worker (metrics and fault injection)")
	flag.StringVar(&o.table, "table", "relay", "DynamoDB table")
	flag.DurationVar(&o.drainTimeout, "drain-timeout", 3*time.Minute, "how long to wait for the queue to drain")
	flag.Parse()

	if err := run(context.Background(), o); err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)
		os.Exit(1)
	}
}

var httpClient = &http.Client{Timeout: 10 * time.Second}

// tenants are the TEST clients of the local Keycloak realm. Their secrets
// are read from TEST_SECRET_TENANT_<NAME> (var/keycloak.env).
var tenants = []string{"alpha", "bravo", "charlie", "delta", "echo"}

// accessToken gets a token for a tenant with the client_credentials grant.
// A token lives five minutes, longer than a run.
func accessToken(ctx context.Context, tokenURL, tenant string) (string, error) {
	secret := os.Getenv("TEST_SECRET_TENANT_" + strings.ToUpper(tenant))
	if secret == "" {
		return "", fmt.Errorf("TEST_SECRET_TENANT_%s is not set (run through `make chaos`)", strings.ToUpper(tenant))
	}
	form := url.Values{"grant_type": {"client_credentials"}, "client_id": {"tenant-" + tenant}, "client_secret": {secret}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	res, err := httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = res.Body.Close() }()
	var out struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil || res.StatusCode != http.StatusOK || out.AccessToken == "" {
		return "", fmt.Errorf("token endpoint answered HTTP %d for tenant-%s", res.StatusCode, tenant)
	}
	return out.AccessToken, nil
}

// baseline is the everyday imperfection of the fake providers during the run.
var baseline = map[string]string{
	"sms":      `{"latency":20000000,"error_rate":0.02}`,
	"whatsapp": `{"latency":30000000,"error_rate":0.02}`,
	"email":    `{"latency":50000000}`,
}

func run(ctx context.Context, o options) error {
	if o.clients < 1 || o.clients > len(tenants) {
		return fmt.Errorf("-clients must be between 1 and %d", len(tenants))
	}
	tokens := make([]string, o.clients)
	for i := range tokens {
		token, err := accessToken(ctx, o.tokenURL, tenants[i])
		if err != nil {
			return fmt.Errorf("identity provider not reachable, run `make up` first: %w", err)
		}
		tokens[i] = token
	}

	for channel, faults := range baseline {
		if err := setFaults(ctx, o.workerURL, channel, faults); err != nil {
			return fmt.Errorf("worker not reachable, run `make up` first: %w", err)
		}
	}
	// Whatever happens, leave the providers healthy.
	defer func() {
		for channel := range baseline {
			_ = setFaults(context.Background(), o.workerURL, channel, `{}`)
		}
	}()

	before, err := scrape(ctx, o.workerURL+"/metrics")
	if err != nil {
		return err
	}

	fmt.Printf("Scenario: %d OTPs at %d/s over %d authenticated clients, preferred channel SMS.\n", o.total, o.perSecond, o.clients)
	fmt.Printf("Baseline faults: SMS 20ms + 2%% errors, WhatsApp 30ms + 2%% errors, email 50ms.\n")
	fmt.Printf("SMS provider DOWN from request %d to request %d.\n\n", int(float64(o.total)*o.outageFrom)+1, int(float64(o.total)*o.outageTo))

	// --- Load -----------------------------------------------------------
	var accepted []string
	rejected, failed := 0, 0
	start := time.Now()
	ticker := time.NewTicker(time.Second / time.Duration(o.perSecond))
	defer ticker.Stop()
	downAt, upAt := int(float64(o.total)*o.outageFrom), int(float64(o.total)*o.outageTo)
	var outageStart, outageEnd time.Time

	for i := range o.total {
		<-ticker.C
		switch i {
		case downAt:
			if err := setFaults(ctx, o.workerURL, "sms", `{"down":true}`); err != nil {
				return err
			}
			outageStart = time.Now()
			fmt.Printf("[%6.1fs] SMS provider is DOWN\n", time.Since(start).Seconds())
		case upAt:
			if err := setFaults(ctx, o.workerURL, "sms", baseline["sms"]); err != nil {
				return err
			}
			outageEnd = time.Now()
			fmt.Printf("[%6.1fs] SMS provider is BACK\n", time.Since(start).Seconds())
		}

		// +999 is not an assigned country code: these numbers cannot exist.
		digits, err := randomDigits(9)
		if err != nil {
			return err
		}
		id, status, err := sendOTP(ctx, o.apiURL, "+999"+digits, tokens[i%o.clients])
		switch {
		case err != nil:
			failed++
		case status == http.StatusTooManyRequests:
			rejected++
		case status != http.StatusOK:
			failed++
		default:
			accepted = append(accepted, id)
		}
	}
	sendDuration := time.Since(start)
	fmt.Printf("[%6.1fs] all requests sent, waiting for the queue to drain\n", sendDuration.Seconds())

	// --- Drain ----------------------------------------------------------
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
	if err != nil {
		return err
	}
	ddb := dynamodb.NewFromConfig(awsCfg)

	var result tally
	deadline := time.Now().Add(o.drainTimeout)
	for {
		if result, err = count(ctx, ddb, o.table, accepted); err != nil {
			return err
		}
		if result.delivered() >= len(accepted) || time.Now().After(deadline) {
			break
		}
		time.Sleep(2 * time.Second)
	}
	drainDuration := time.Since(start) - sendDuration
	duplicates, err := countDuplicates(ctx, ddb, o.table, accepted)
	if err != nil {
		return err
	}

	after, err := scrape(ctx, o.workerURL+"/metrics")
	if err != nil {
		return err
	}
	delta := func(name string, labels ...string) int {
		return int(after.sum(name, labels...) - before.sum(name, labels...))
	}

	// --- Report ---------------------------------------------------------
	lost := len(accepted) - result.delivered()
	fmt.Println()
	fmt.Println("RESULTS")
	fmt.Printf("  requests sent              %d\n", o.total)
	fmt.Printf("  accepted by the API        %d\n", len(accepted))
	fmt.Printf("  rejected (rate limit)      %d\n", rejected)
	fmt.Printf("  API errors                 %d\n", failed)
	fmt.Printf("  delivered                  %d\n", result.delivered())
	for _, channel := range []string{"sms", "whatsapp", "email"} {
		fmt.Printf("    via %-10s           %d\n", channel, result.via[channel])
	}
	fmt.Printf("  lost (accepted, never delivered)   %d\n", lost)
	fmt.Printf("  delivered twice                    %d\n", duplicates)
	fmt.Println()
	fmt.Printf("  outage duration            %.1fs\n", outageEnd.Sub(outageStart).Seconds())
	fmt.Printf("  channel fallbacks          %d (sms>whatsapp %d, whatsapp>email %d)\n",
		delta("relay_channel_fallbacks_total"),
		delta("relay_channel_fallbacks_total", `from="sms"`, `to="whatsapp"`),
		delta("relay_channel_fallbacks_total", `from="whatsapp"`, `to="email"`))
	fmt.Printf("  provider calls             %d (%d failed)\n",
		delta("relay_send_attempts_total"), delta("relay_send_attempts_total", `outcome="transient_error"`))
	fmt.Printf("  retries                    %d\n", delta("relay_send_retries_total"))
	fmt.Printf("  SMS breaker opened         %d time(s)\n", delta("relay_breaker_transitions_total", `provider="fake-sms"`, `to="open"`))
	fmt.Printf("  SMS calls short-circuited  %d\n", delta("relay_breaker_rejections_total", `provider="fake-sms"`))
	fmt.Printf("  messages requeued (all channels failed)  %d\n", delta("relay_delivery_failures_total"))
	fmt.Println()
	if len(result.latencies) > 0 {
		slices.Sort(result.latencies)
		fmt.Printf("  request-to-delivery latency   p50 %s   p95 %s   p99 %s   max %s\n",
			percentile(result.latencies, 0.50), percentile(result.latencies, 0.95),
			percentile(result.latencies, 0.99), result.latencies[len(result.latencies)-1].Round(time.Millisecond))
	}
	fmt.Printf("  send phase %.1fs, drain %.1fs\n", sendDuration.Seconds(), drainDuration.Seconds())

	if lost > 0 || duplicates > 0 {
		return fmt.Errorf("%d lost, %d delivered twice", lost, duplicates)
	}
	return nil
}

func randomDigits(n int) (string, error) {
	limit := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
	v, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%0*d", n, v), nil
}

func setFaults(ctx context.Context, workerURL, channel, faults string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, workerURL+"/admin/faults/"+channel, strings.NewReader(faults))
	if err != nil {
		return err
	}
	res, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("set faults on %s: HTTP %d", channel, res.StatusCode)
	}
	return nil
}

func sendOTP(ctx context.Context, apiURL, phone, token string) (requestID string, status int, err error) {
	body, _ := json.Marshal(map[string]string{"phone": phone, "channel_preference": "CHANNEL_SMS"})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL+"/v1/otp/send", bytes.NewReader(body))
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := httpClient.Do(req)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = res.Body.Close() }()
	var out struct {
		RequestID string `json:"requestId"`
	}
	if res.StatusCode == http.StatusOK {
		if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
			return "", res.StatusCode, err
		}
	}
	return out.RequestID, res.StatusCode, nil
}

// tally is what DynamoDB says about the OTPs of this run.
type tally struct {
	via       map[string]int
	latencies []time.Duration
}

func (t tally) delivered() int {
	n := 0
	for _, c := range t.via {
		n += c
	}
	return n
}

// count scans the OTPs of this run. A scan is fine for a test tool; the
// service itself never scans.
func count(ctx context.Context, ddb *dynamodb.Client, table string, requestIDs []string) (tally, error) {
	t := tally{via: map[string]int{}}
	mine := make(map[string]bool, len(requestIDs))
	for _, id := range requestIDs {
		mine["OTP#"+id] = true
	}
	paginator := dynamodb.NewScanPaginator(ddb, &dynamodb.ScanInput{
		TableName:        &table,
		ConsistentRead:   aws.Bool(true),
		FilterExpression: aws.String("sk = :meta AND delivery_status = :sent"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":meta": &types.AttributeValueMemberS{Value: "META"},
			":sent": &types.AttributeValueMemberS{Value: "sent"},
		},
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return t, fmt.Errorf("scan: %w", err)
		}
		for _, item := range page.Items {
			if !mine[stringAttr(item, "pk")] {
				continue
			}
			t.via[stringAttr(item, "delivered_via")]++
			created, err1 := time.Parse(time.RFC3339Nano, stringAttr(item, "created_at"))
			delivered, err2 := time.Parse(time.RFC3339Nano, stringAttr(item, "delivered_at"))
			if err1 == nil && err2 == nil {
				t.latencies = append(t.latencies, delivered.Sub(created))
			}
		}
	}
	return t, nil
}

// countDuplicates returns how many requests have more than one successful
// delivery attempt, i.e. how many users received a code twice.
func countDuplicates(ctx context.Context, ddb *dynamodb.Client, table string, requestIDs []string) (int, error) {
	mine := make(map[string]bool, len(requestIDs))
	for _, id := range requestIDs {
		mine["OTP#"+id] = true
	}
	successes := map[string]int{}
	paginator := dynamodb.NewScanPaginator(ddb, &dynamodb.ScanInput{
		TableName:        &table,
		ConsistentRead:   aws.Bool(true),
		FilterExpression: aws.String("begins_with(sk, :attempt) AND success = :true"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":attempt": &types.AttributeValueMemberS{Value: "ATTEMPT#"},
			":true":    &types.AttributeValueMemberBOOL{Value: true},
		},
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return 0, fmt.Errorf("scan attempts: %w", err)
		}
		for _, item := range page.Items {
			if pk := stringAttr(item, "pk"); mine[pk] {
				successes[pk]++
			}
		}
	}
	duplicates := 0
	for _, n := range successes {
		if n > 1 {
			duplicates++
		}
	}
	return duplicates, nil
}

func stringAttr(item map[string]types.AttributeValue, name string) string {
	if v, ok := item[name].(*types.AttributeValueMemberS); ok {
		return v.Value
	}
	return ""
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	index := min(int(float64(len(sorted))*p), len(sorted)-1)
	return sorted[index].Round(time.Millisecond)
}

// series maps a Prometheus series (name and labels) to its value.
type series map[string]float64

// sum adds up every series of the metric called name whose labels contain
// all the given `key="value"` fragments.
func (s series) sum(name string, labels ...string) float64 {
	total := 0.0
	for key, value := range s {
		metric, rest, _ := strings.Cut(key, "{")
		if metric != name {
			continue
		}
		matches := true
		for _, label := range labels {
			matches = matches && strings.Contains(rest, label)
		}
		if matches {
			total += value
		}
	}
	return total
}

func scrape(ctx context.Context, url string) (series, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	res, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return nil, errors.New("metrics endpoint returned HTTP " + strconv.Itoa(res.StatusCode))
	}
	out := series{}
	scanner := bufio.NewScanner(res.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		cut := strings.LastIndexByte(line, ' ')
		if cut < 0 {
			continue
		}
		if value, err := strconv.ParseFloat(line[cut+1:], 64); err == nil {
			out[line[:cut]] = value
		}
	}
	return out, scanner.Err()
}
