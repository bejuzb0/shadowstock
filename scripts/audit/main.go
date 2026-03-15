// Package main implements Phase 4.3: Integrity Audit.
// It queries all nodes for GetStateSnapshot and verifies that TradeHistory
// and ActiveOrders are bit-for-bit identical across nodes (via deterministic hashes).
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"shadowexchange/pb"
)

func main() {
	host := flag.String("host", "localhost", "Host where nodes are reachable")
	flag.Parse()

	ports := []int{50051, 50052, 50053}

	type nodeState struct {
		port     int
		tradeHash string
		ordersHash string
	}
	var states []nodeState

	for _, port := range ports {
		addr := fmt.Sprintf("%s:%d", *host, port)
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Printf("Could not connect to %s: %v", addr, err)
			continue
		}
		client := pb.NewExchangeServiceClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		resp, err := client.GetStateSnapshot(ctx, &pb.StateSnapshotRequest{})
		cancel()
		conn.Close()
		if err != nil {
			log.Printf("GetStateSnapshot %s: %v", addr, err)
			continue
		}

		tradeHash := hashTrades(resp.GetTradeHistory())
		ordersHash := hashOrders(resp.GetActiveOrders())
		states = append(states, nodeState{port, tradeHash, ordersHash})
		log.Printf("node %s:%d  trade_history_hash=%s  active_orders_hash=%s  trades=%d  orders=%d",
			*host, port, tradeHash, ordersHash, len(resp.GetTradeHistory()), len(resp.GetActiveOrders()))
	}

	if len(states) < 2 {
		log.Fatal("Need at least 2 nodes to compare")
	}

	ref := states[0]
	for i := 1; i < len(states); i++ {
		if states[i].tradeHash != ref.tradeHash || states[i].ordersHash != ref.ordersHash {
			log.Fatalf("Integrity check FAILED: node :%d differs from :%d (trade_hash %s vs %s, orders_hash %s vs %s)",
				states[i].port, ref.port, states[i].tradeHash, ref.tradeHash, states[i].ordersHash, ref.ordersHash)
		}
	}
	log.Printf("Integrity check PASSED: all %d nodes have identical TradeHistory and ActiveOrders.", len(states))
}

func hashTrades(trades []*pb.Trade) string {
	// Deterministic: hash canonical representation
	h := sha256.New()
	for _, t := range trades {
		b, _ := proto.Marshal(t)
		h.Write(b)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func hashOrders(orders []*pb.Order) string {
	h := sha256.New()
	for _, o := range orders {
		b, _ := proto.Marshal(o)
		h.Write(b)
	}
	return hex.EncodeToString(h.Sum(nil))
}
