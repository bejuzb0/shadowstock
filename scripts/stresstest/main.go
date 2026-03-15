package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"shadowexchange/pb"
)

type Result struct {
	Latency time.Duration
	Success bool
}

func worker(ctx context.Context, client pb.ExchangeServiceClient, orders int, rateLimit time.Duration, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()

	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	symbols := []string{"AAPL", "GOOG", "TSLA"}

	ticker := time.NewTicker(rateLimit)
	defer ticker.Stop()

	for i := 0; i < orders; i++ {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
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

			start := time.Now()
			rpcCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			resp, err := client.PlaceOrder(rpcCtx, req)
			latency := time.Since(start)
			cancel()

			success := err == nil && resp.GetAccepted()
			results <- Result{Latency: latency, Success: success}
		}
	}
}

func runStep(addr string, rate int, duration time.Duration, concurrency int) (p50, p99, p999 time.Duration, successRate float64) {
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("did not connect: %v", err)
	}
	defer conn.Close()
	client := pb.NewExchangeServiceClient(conn)

	totalOrders := rate * int(duration.Seconds())
	ordersPerWorker := totalOrders / concurrency
	workerRate := time.Duration(float64(time.Second) * float64(concurrency) / float64(rate))

	results := make(chan Result, totalOrders)
	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fmt.Printf("Testing %d OPS for %v...\n", rate, duration)
	start := time.Now()
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go worker(ctx, client, ordersPerWorker, workerRate, results, &wg)
	}

	wg.Wait()
	elapsed := time.Since(start)
	close(results)

	var latencies []time.Duration
	var successCount uint64
	for res := range results {
		latencies = append(latencies, res.Latency)
		if res.Success {
			successCount++
		}
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })

	if len(latencies) > 0 {
		p50 = latencies[len(latencies)*50/100]
		p99 = latencies[len(latencies)*99/100]
		p999 = latencies[len(latencies)*999/1000]
	}
	successRate = float64(successCount) / float64(len(latencies)) * 100

	fmt.Printf("  Elapsed: %v, Throughput: %.2f ops/sec, Success: %.2f%%\n", elapsed, float64(len(latencies))/elapsed.Seconds(), successRate)
	fmt.Printf("  p50: %v, p99: %v, p999: %v\n", p50, p99, p999)

	return p50, p99, p999, successRate
}

func main() {
	addr := flag.String("addr", "localhost:50051", "Leader address")
	concurrency := flag.Int("concurrency", 50, "Number of concurrent workers")
	stepDuration := flag.Duration("duration", 5*time.Second, "Duration for each OPS step")
	flag.Parse()

	rates := []int{100, 200, 500, 1000, 2000, 5000, 10000}
	
	fmt.Printf("Starting Throughput Stress Test against %s\n", *addr)
	fmt.Printf("Target breaking point: p99 > 1ms\n")
	fmt.Println("-----------------------------------------------------------------")
	fmt.Printf("%-10s %-10s %-10s %-10s %-10s\n", "Target OPS", "Success%", "p50", "p99", "p999")
	fmt.Println("-----------------------------------------------------------------")

	breakingPointFound := false
	for _, rate := range rates {
		p50, p99, p999, success := runStep(*addr, rate, *stepDuration, *concurrency)
		
		fmt.Printf("%-10d %-10.2f %-10v %-10v %-10v", rate, success, p50, p99, p999)
		if p99 > time.Millisecond {
			fmt.Printf("  <-- BREAKING POINT")
			breakingPointFound = true
		}
		fmt.Println()

		if breakingPointFound {
			fmt.Println("\nBreaking point reached. System cannot sustain higher OPS within < 1ms p99 latency.")
			break
		}
		// Wait a bit between steps to let the system stabilize
		time.Sleep(2 * time.Second)
	}

	if !breakingPointFound {
		fmt.Println("\nBreaking point not found within target rates.")
	}
}
