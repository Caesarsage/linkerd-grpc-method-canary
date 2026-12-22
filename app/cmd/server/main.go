// Command server is the demo OrderService.
//
// It can be told to fail chosen methods, which is how the demo ships a "bad"
// release that only breaks CreateOrder:
//
//	APP_VERSION   version label returned in every response (default "dev")
//	PORT          listen port (default 50051)
//	FAIL_METHODS  comma-separated method names to fail, e.g. "CreateOrder"
//	FAIL_RATE     share of those calls that fail, 0.0 to 1.0 (default 1.0)
//	FAIL_CODE     gRPC code to return: UNAVAILABLE or INTERNAL (default UNAVAILABLE)
package main

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"os"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	ordersv1 "example.com/orders/gen/orders/v1"
)

// maxOrders bounds the in-memory store so a long-running load test cannot grow it forever.
const maxOrders = 1000

// seedItems are created at startup and never evicted, so GetOrder("order-1")
// works on every pod for as long as it runs.
var seedItems = []string{"keyboard", "monitor", "laptop stand"}

type server struct {
	ordersv1.UnimplementedOrderServiceServer

	version string

	mu     sync.Mutex
	orders []*ordersv1.Order
	nextID int
}

func newServer(version string) *server {
	s := &server{version: version}
	for _, item := range seedItems {
		s.add(item, 1)
	}
	return s
}

// add stores an order and returns it. The caller must not hold s.mu.
func (s *server) add(item string, quantity int32) *ordersv1.Order {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	o := &ordersv1.Order{Id: fmt.Sprintf("order-%d", s.nextID), Item: item, Quantity: quantity}
	s.orders = append(s.orders, o)
	if len(s.orders) > maxOrders {
		// Drop the oldest order that is not a seed.
		s.orders = append(s.orders[:len(seedItems)], s.orders[len(seedItems)+1:]...)
	}
	return o
}

func (s *server) GetOrder(_ context.Context, req *ordersv1.GetOrderRequest) (*ordersv1.GetOrderResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, o := range s.orders {
		if o.GetId() == req.GetId() {
			return &ordersv1.GetOrderResponse{Order: o, ServedBy: s.version}, nil
		}
	}
	return nil, status.Errorf(codes.NotFound, "order %q not found", req.GetId())
}

func (s *server) ListOrders(context.Context, *ordersv1.ListOrdersRequest) (*ordersv1.ListOrdersResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Return the most recent few so responses stay small.
	start := max(len(s.orders)-10, 0)
	out := make([]*ordersv1.Order, len(s.orders)-start)
	copy(out, s.orders[start:])
	return &ordersv1.ListOrdersResponse{Orders: out, ServedBy: s.version}, nil
}

func (s *server) CreateOrder(_ context.Context, req *ordersv1.CreateOrderRequest) (*ordersv1.CreateOrderResponse, error) {
	if req.GetItem() == "" {
		return nil, status.Error(codes.InvalidArgument, "item is required")
	}
	if req.GetQuantity() < 1 {
		return nil, status.Error(codes.InvalidArgument, "quantity must be at least 1")
	}
	return &ordersv1.CreateOrderResponse{Order: s.add(req.GetItem(), req.GetQuantity()), ServedBy: s.version}, nil
}

func (s *server) WatchOrders(_ *ordersv1.WatchOrdersRequest, stream grpc.ServerStreamingServer[ordersv1.WatchOrdersResponse]) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		s.mu.Lock()
		count := int32(len(s.orders))
		s.mu.Unlock()
		if err := stream.Send(&ordersv1.WatchOrdersResponse{OrderCount: count, ServedBy: s.version}); err != nil {
			return err
		}
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-ticker.C:
		}
	}
}

// faults decides which calls to fail on purpose.
type faults struct {
	methods map[string]bool
	rate    float64
	code    codes.Code
}

func faultsFromEnv() (faults, error) {
	f := faults{methods: map[string]bool{}, rate: 1.0, code: codes.Unavailable}
	for _, m := range strings.Split(os.Getenv("FAIL_METHODS"), ",") {
		if m = strings.TrimSpace(m); m != "" {
			f.methods[m] = true
		}
	}
	if v := os.Getenv("FAIL_RATE"); v != "" {
		rate, err := strconv.ParseFloat(v, 64)
		if err != nil || rate < 0 || rate > 1 {
			return f, fmt.Errorf("FAIL_RATE must be a number from 0.0 to 1.0, got %q", v)
		}
		f.rate = rate
	}
	switch v := strings.ToUpper(os.Getenv("FAIL_CODE")); v {
	case "", "UNAVAILABLE":
		f.code = codes.Unavailable
	case "INTERNAL":
		f.code = codes.Internal
	default:
		return f, fmt.Errorf("FAIL_CODE must be UNAVAILABLE or INTERNAL, got %q", v)
	}
	return f, nil
}

// check returns an error when the call to fullMethod should fail.
// fullMethod looks like "/orders.v1.OrderService/CreateOrder".
func (f faults) check(fullMethod string) error {
	if !f.methods[path.Base(fullMethod)] || rand.Float64() >= f.rate {
		return nil
	}
	return status.Errorf(f.code, "injected failure in %s", path.Base(fullMethod))
}

func (f faults) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if err := f.check(info.FullMethod); err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

func (f faults) stream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if err := f.check(info.FullMethod); err != nil {
		return err
	}
	return handler(srv, ss)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	version := envOr("APP_VERSION", "dev")
	port := envOr("PORT", "50051")

	f, err := faultsFromEnv()
	if err != nil {
		log.Fatalf("invalid fault settings: %v", err)
	}

	lis, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("listen on port %s: %v", port, err)
	}

	gs := grpc.NewServer(grpc.ChainUnaryInterceptor(f.unary), grpc.ChainStreamInterceptor(f.stream))
	ordersv1.RegisterOrderServiceServer(gs, newServer(version))

	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(gs, hs)
	reflection.Register(gs)

	// On SIGTERM, stop taking new calls and let in-flight ones finish. Streams
	// never finish by themselves, so force-stop after a grace period.
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
		<-sig
		log.Print("shutting down")
		hs.Shutdown()
		done := make(chan struct{})
		go func() { gs.GracefulStop(); close(done) }()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			log.Print("grace period over, closing remaining streams")
			gs.Stop()
		}
	}()

	failing := make([]string, 0, len(f.methods))
	for m := range f.methods {
		failing = append(failing, m)
	}
	log.Printf("orders %s listening on :%s (failing methods: %v, rate %.2f, code %s)", version, port, failing, f.rate, f.code)
	if err := gs.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
