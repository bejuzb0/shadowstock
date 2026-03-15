package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"shadowexchange/pb"
)

func worker(id int, client pb.ExchangeServiceClient, orders int, wg *sync.WaitGroup, successCount, failCount *uint64, rateLimit *time.Duration) {
	defer wg.Done()

	r := rand.New(rand.NewSource(time.Now().UnixNano() + int64(id)))
	symbols := []string{"AAPL", "GOOG", "TSLA"}

	var throttle <-chan time.Time
	if rateLimit != nil && *rateLimit > 0 {
		throttle = time.NewTicker(*rateLimit).C
	}

	for i := 0; i < orders; i++ {
		if throttle != nil {
			<-throttle
		}

		sym := symbols[r.Intn(len(symbols))]
		side := pb.OrderSide_BUY
		if r.Intn(2) == 1 {
			side = pb.OrderSide_SELL
		}

		req := &pb.OrderRequest{
			UserId:   fmt.Sprintf("user-%d", r.Intn(1000)),
			Symbol:   sym,
			Side:     side,
			Type:     pb.OrderType_LIMIT,
			Quantity: float64(r.Intn(100) + 1),
			Price:    100.0 + r.Float64()*50.0,
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := client.PlaceOrder(ctx, req)
		cancel()

		if err != nil {
			atomic.AddUint64(failCount, 1)
		} else if !resp.GetAccepted() {
			if resp.LeaderHint != "" {
				// Map nodeX:5005X to localhost:5005X for host-run benchmarking
				hintAddr := resp.LeaderHint
				if strings.Contains(hintAddr, "node1") {
					hintAddr = "localhost:50051"
				} else if strings.Contains(hintAddr, "node2") {
					hintAddr = "localhost:50052"
				} else if strings.Contains(hintAddr, "node3") {
					hintAddr = "localhost:50053"
				}

				// Retry once on the hinted leader
				hintConn, err := grpc.NewClient(hintAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
				if err == nil {
					hintClient := pb.NewExchangeServiceClient(hintConn)
					hintCtx, hintCancel := context.WithTimeout(context.Background(), 2*time.Second)
					hintResp, hintErr := hintClient.PlaceOrder(hintCtx, req)
					hintCancel()
					hintConn.Close()
					if hintErr == nil && hintResp.GetAccepted() {
						atomic.AddUint64(successCount, 1)
						continue
					}
				}
			}
			atomic.AddUint64(failCount, 1)
		} else {
			atomic.AddUint64(successCount, 1)
		}
	}
}

func runLoad(addr string, totalOrders, concurrency int, rateLimit *time.Duration) (success, fail uint64, duration time.Duration) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("did not connect to %s: %v", addr, err)
	}
	defer conn.Close()
	client := pb.NewExchangeServiceClient(conn)

	var successCount, failCount uint64
	var wg sync.WaitGroup
	ordersPerWorker := totalOrders / concurrency

	start := time.Now()
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go worker(i, client, ordersPerWorker, &wg, &successCount, &failCount, rateLimit)
	}
	wg.Wait()
	return atomic.LoadUint64(&successCount), atomic.LoadUint64(&failCount), time.Since(start)
}

func main() {
	addr := flag.String("addr", "localhost:50051", "Address of a running shadowexchange node")
	totalOrders := flag.Int("orders", 0, "Total number of orders to send (0 = use rate*duration)")
	concurrency := flag.Int("concurrency", 50, "Number of concurrent workers")
	rate := flag.Int("rate", 0, "Target orders per second (e.g. 5000). Use with -duration.")
	durationSec := flag.Int("duration", 0, "Run for N seconds when using -rate (e.g. 10 for 10s at 5000/sec)")
	flag.Parse()

	if *rate > 0 && *durationSec > 0 {
		*totalOrders = *rate * *durationSec
	}
	if *totalOrders <= 0 {
		*totalOrders = 10000
	}

	var rateLimit *time.Duration
	if *rate > 0 && *concurrency > 0 {
		// Per-worker interval so total rate = rate (each worker does rate/concurrency per sec)
		interval := time.Duration(float64(time.Second) * float64(*concurrency) / float64(*rate))
		if interval > 0 {
			rateLimit = &interval
		}
	}

	log.Printf("Starting load generator. Addressing %s with %d orders across %d workers (rate=%d/sec)...", *addr, *totalOrders, *concurrency, *rate)

	success, fail, elapsed := runLoad(*addr, *totalOrders, *concurrency, rateLimit)

	log.Printf("=====================")
	log.Printf("Load test completed in %v", elapsed)
	log.Printf("Total Sent: %d", *totalOrders)
	log.Printf("Successful: %d", success)
	log.Printf("Failed:     %d", fail)
	actualRate := float64(*totalOrders) / elapsed.Seconds()
	log.Printf("Throughput: %.2f orders/sec", actualRate)
	log.Printf("=====================")
}
