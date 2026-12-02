// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	pb "github.com/open-telemetry/opentelemetry-demo/src/checkout/genproto/oteldemo"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (fn roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func TestSendOrderConfirmationHasBoundedTimeout(t *testing.T) {
	client := &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			deadline, ok := req.Context().Deadline()
			if !ok {
				return nil, fmt.Errorf("email request context has no deadline")
			}

			remaining := time.Until(deadline)
			if remaining <= 0 || remaining > time.Second {
				return nil, fmt.Errorf("email request timeout = %v, want at most %v", remaining, time.Second)
			}

			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader("")),
				Header:     make(http.Header),
				Request:    req,
			}, nil
		}),
	}
	cs := &checkout{
		emailSvcAddr: "http://email.test",
		httpClient:   client,
	}

	err := cs.sendOrderConfirmation(context.Background(), "test@example.com", &pb.OrderResult{})
	if err != nil {
		t.Fatalf("sendOrderConfirmation() error = %v", err)
	}
}

func TestOrderContextHasBoundedTimeout(t *testing.T) {
	ctx, cancel := orderContext(context.Background())
	defer cancel()

	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("order context has no deadline")
	}
	if remaining := time.Until(deadline); remaining <= 0 || remaining > placeOrderTimeout {
		t.Fatalf("order timeout = %v, want at most %v", remaining, placeOrderTimeout)
	}
}

func TestHealthCheck(t *testing.T) {
	cs := &checkout{}
	resp, err := cs.Check(context.Background(), &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("unexpected error from Check: %v", err)
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("expected SERVING status, got %v", resp.GetStatus())
	}
}

func TestServerStartupAndGracefulStop(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen on ephemeral port: %v", err)
	}

	srv := grpc.NewServer()
	svc := &checkout{}
	pb.RegisterCheckoutServiceServer(srv, svc)

	healthcheck := health.NewServer()
	healthpb.RegisterHealthServer(srv, healthcheck)

	serverErrCh := make(chan error, 1)
	go func() {
		serverErrCh <- srv.Serve(lis)
	}()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("failed to connect to test server: %v", err)
	}
	defer conn.Close()

	client := healthpb.NewHealthClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	resp, err := client.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("health check failed on test server: %v", err)
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("expected SERVING, got %v", resp.GetStatus())
	}

	stoppedCh := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(stoppedCh)
	}()

	select {
	case <-stoppedCh:
		// Graceful stop completed
	case <-time.After(5 * time.Second):
		t.Fatal("GracefulStop timed out")
	}

	select {
	case err := <-serverErrCh:
		if err != nil && err != grpc.ErrServerStopped {
			t.Errorf("unexpected server exit error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not exit after GracefulStop")
	}
}

type scriptedPayment struct {
	pb.PaymentServiceClient
	errs  []error
	calls int
}

func (p *scriptedPayment) Charge(ctx context.Context, in *pb.ChargeRequest, opts ...grpc.CallOption) (*pb.ChargeResponse, error) {
	p.calls++
	if _, ok := ctx.Deadline(); !ok {
		return nil, fmt.Errorf("charge has no deadline")
	}
	if p.calls <= len(p.errs) && p.errs[p.calls-1] != nil {
		return nil, p.errs[p.calls-1]
	}
	return &pb.ChargeResponse{TransactionId: fmt.Sprintf("tx-%d", p.calls)}, nil
}

func TestChargeCardRetriesATimedOutCharge(t *testing.T) {
	logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	payment := &scriptedPayment{errs: []error{status.Error(codes.DeadlineExceeded, "slow"), status.Error(codes.Unavailable, "down")}}
	cs := &checkout{paymentSvcClient: payment}
	tx, err := cs.chargeCard(context.Background(), &pb.Money{CurrencyCode: "USD", Units: 10}, &pb.CreditCardInfo{})
	if err != nil || tx != "tx-3" || payment.calls != 3 {
		t.Fatalf("chargeCard() = %q, %v after %d calls; want tx-3 after 3", tx, err, payment.calls)
	}
}

func TestChargeCardGivesUpAfterThreeTriesAndNeverRetriesADecline(t *testing.T) {
	logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	slow := status.Error(codes.DeadlineExceeded, "slow")
	payment := &scriptedPayment{errs: []error{slow, slow, slow, slow}}
	cs := &checkout{paymentSvcClient: payment}
	if _, err := cs.chargeCard(context.Background(), &pb.Money{}, &pb.CreditCardInfo{}); err == nil || payment.calls != paymentAttempts {
		t.Fatalf("chargeCard() err = %v after %d calls; want an error after %d", err, payment.calls, paymentAttempts)
	}
	declined := &scriptedPayment{errs: []error{status.Error(codes.Unknown, "Credit card info is invalid.")}}
	cs = &checkout{paymentSvcClient: declined}
	if _, err := cs.chargeCard(context.Background(), &pb.Money{}, &pb.CreditCardInfo{}); err == nil || declined.calls != 1 {
		t.Fatalf("a declined card was tried %d times, want 1", declined.calls)
	}
}
