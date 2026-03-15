// Package main implements Phase 4.2: Fault injection — "Kill Primary" routine.
// It discovers the current Raft leader by trying PlaceOrder on each node,
// then runs `docker stop <leader-container>` so a new leader can be elected.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os/exec"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"shadowexchange/pb"
)

func main() {
	host := flag.String("host", "localhost", "Host where nodes are reachable")
	flag.Parse()

	ports := []int{50051, 50052, 50053}
	containerNames := map[int]string{50051: "shadow-node1", 50052: "shadow-node2", 50053: "shadow-node3"}

	var leaderPort int
	for _, port := range ports {
		addr := fmt.Sprintf("%s:%d", *host, port)
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Printf("Could not connect to %s: %v", addr, err)
			continue
		}
		client := pb.NewExchangeServiceClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := client.PlaceOrder(ctx, &pb.OrderRequest{
			UserId:   "killprimary-probe",
			Symbol:   "AAPL",
			Side:     pb.OrderSide_BUY,
			Type:     pb.OrderType_LIMIT,
			Quantity: 1,
			Price:    100,
		})
		cancel()
		conn.Close()
		if err != nil {
			log.Printf("PlaceOrder %s: %v", addr, err)
			continue
		}
		if resp.GetAccepted() {
			leaderPort = port
			log.Printf("Leader found at %s", addr)
			break
		}
	}

	if leaderPort == 0 {
		log.Fatal("Could not find leader (no node accepted PlaceOrder)")
	}

	container := containerNames[leaderPort]
	log.Printf("Stopping leader container: %s", container)
	cmd := exec.Command("docker", "stop", container)
	cmd.Stdout = nil
	cmd.Stderr = nil
	if err := cmd.Run(); err != nil {
		log.Fatalf("docker stop %s: %v", container, err)
	}
	log.Printf("Successfully stopped %s. A new leader should be elected.", container)
}
