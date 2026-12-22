// Command client sends steady traffic to the demo OrderService and prints,
// per method, how many calls succeeded and which app version answered.
//
// It keeps one long-lived connection, like a real gRPC client, so the demo
// shows the mesh balancing individual requests rather than connections.
//
//	TARGET           server address (default "orders:50051")
//	GET_RPS          GetOrder calls per second (default 5)
//	LIST_RPS         ListOrders calls per second (default 2)
//	CREATE_RPS       CreateOrder calls per second (default 5)
//	WATCH            "true" to also hold a WatchOrders stream open (default false)
//	REPORT_INTERVAL  how often to print a summary (default 10s)
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	ordersv1 "example.com/orders/gen/orders/v1"
)

// stats counts results for one reporting interval.
type stats struct {
	mu       sync.Mutex
	codes    map[string]map[string]int // method -> gRPC code -> count
	versions map[string]map[string]int // method -> served_by -> count
}

func newStats() *stats {
	return &stats{codes: map[string]map[string]int{}, versions: map[string]map[string]int{}}
}

func (s *stats) record(method, servedBy string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.codes[method] == nil {
		s.codes[method] = map[string]int{}
		s.versions[method] = map[string]int{}
	}
	s.codes[method][status.Code(err).String()]++
	if err == nil {
		s.versions[method][servedBy]++
	}
}

// report prints one line per method and resets the counters.
func (s *stats) report() {
	s.mu.Lock()
	codes, versions := s.codes, s.versions
	s.codes, s.versions = map[string]map[string]int{}, map[string]map[string]int{}
	s.mu.Unlock()

	methods := make([]string, 0, len(codes))
	for m := range codes {
		methods = append(methods, m)
	}
	sort.Strings(methods)
	for _, m := range methods {
		total := 0
		for _, n := range codes[m] {
			total += n
		}
		ok := codes[m]["OK"]
		log.Printf("%-11s total=%-4d ok=%-4d success=%5.1f%%  codes=%s  served_by=%s",
			m, total, ok, 100*float64(ok)/float64(total), format(codes[m]), format(versions[m]))
	}
}

func format(counts map[string]int) string {
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s:%d", k, counts[k])
	}
	return "{" + strings.Join(parts, " ") + "}"
}

// every calls fn rps times a second until ctx is done. Each call gets a 2s deadline.
func every(ctx context.Context, rps float64, fn func(context.Context)) {
	if rps <= 0 {
		return
	}
	ticker := time.NewTicker(time.Duration(float64(time.Second) / rps))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			go func() {
				callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				fn(callCtx)
			}()
		}
	}
}

// watch holds a WatchOrders stream open and logs when it starts and why it ends.
func watch(ctx context.Context, c ordersv1.OrderServiceClient) {
	for ctx.Err() == nil {
		stream, err := c.WatchOrders(ctx, &ordersv1.WatchOrdersRequest{})
		if err != nil {
			log.Printf("WatchOrders open failed: %v", err)
			time.Sleep(2 * time.Second)
			continue
		}
		started, servedBy, messages := time.Now(), "", 0
		for {
			msg, err := stream.Recv()
			if err != nil {
				reason := status.Code(err).String()
				if err == io.EOF {
					reason = "server closed the stream"
				}
				log.Printf("WatchOrders stream ended after %s and %d messages (served_by=%s): %s",
					time.Since(started).Round(time.Second), messages, servedBy, reason)
				break
			}
			if messages == 0 {
				servedBy = msg.GetServedBy()
				log.Printf("WatchOrders stream opened (served_by=%s)", servedBy)
			}
			messages++
		}
		time.Sleep(time.Second)
	}
}

func envFloat(key string, fallback float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || f < 0 {
		log.Fatalf("%s must be a number that is 0 or more, got %q", key, v)
	}
	return f
}

func main() {
	target := os.Getenv("TARGET")
	if target == "" {
		target = "orders:50051"
	}
	interval := 10 * time.Second
	if v := os.Getenv("REPORT_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			log.Fatalf("REPORT_INTERVAL must be a duration like 10s, got %q", v)
		}
		interval = d
	}

	// Plaintext on purpose: the Linkerd proxies add mTLS between the pods.
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("create client for %s: %v", target, err)
	}
	defer conn.Close()
	c := ordersv1.NewOrderServiceClient(conn)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	s := newStats()
	log.Printf("sending traffic to %s", target)

	go every(ctx, envFloat("GET_RPS", 5), func(ctx context.Context) {
		rsp, err := c.GetOrder(ctx, &ordersv1.GetOrderRequest{Id: "order-1"})
		s.record("GetOrder", rsp.GetServedBy(), err)
	})
	go every(ctx, envFloat("LIST_RPS", 2), func(ctx context.Context) {
		rsp, err := c.ListOrders(ctx, &ordersv1.ListOrdersRequest{})
		s.record("ListOrders", rsp.GetServedBy(), err)
	})
	go every(ctx, envFloat("CREATE_RPS", 5), func(ctx context.Context) {
		rsp, err := c.CreateOrder(ctx, &ordersv1.CreateOrderRequest{Item: "widget", Quantity: 1})
		s.record("CreateOrder", rsp.GetServedBy(), err)
	})
	if os.Getenv("WATCH") == "true" {
		go watch(ctx, c)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.report()
		}
	}
}
