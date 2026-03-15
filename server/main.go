package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"strings"

	"google.golang.org/grpc"

	"shadowexchange/core"
	"shadowexchange/pb"
)

type exchangeServer struct {
	pb.UnimplementedExchangeServiceServer
	node *core.RaftNode
	book *core.LimitOrderBook
}

// PlaceOrder endpoints allows a client to place an order
func (s *exchangeServer) PlaceOrder(ctx context.Context, req *pb.OrderRequest) (*pb.OrderResponse, error) {
	// 1. Check if we are the leader
	if s.node.GetState() != core.Leader {
		return &pb.OrderResponse{
			Accepted: false,
			ErrorMessage: "Not the leader",
			LeaderHint: "TODO: provide leader ID/address", 
		}, nil
	}

	// 2. Submit the order to Raft log for consensus replication
	// In a real implementation this would block until consensus is reached,
	// but for Phase 3 we'll simulate processing it immediately according to Phase 1.
	_, _, ok := s.node.SubmitOrder(req)
	
	if !ok {
		return &pb.OrderResponse{
			Accepted: false,
			ErrorMessage: "Failed to submit to Raft layer",
		}, nil
	}

	// 3. (Simulated) Apply to state machine (OrderBook)
	coreOrder := &core.Order{
		ID:       fmt.Sprintf("order-%s-%d", req.UserId, s.node.GetTerm()),
		UserID:   req.UserId,
		Symbol:   req.Symbol,
		Side:     req.Side,
		Type:     req.Type,
		Quantity: req.Quantity,
		Price:    req.Price,
		Status:   pb.OrderStatus_PENDING,
	}

	s.book.ProcessOrder(coreOrder)

	return &pb.OrderResponse{
		OrderId:  coreOrder.ID,
		Accepted: true,
	}, nil
}

// GetOrderBook returns a snapshot of the order book
func (s *exchangeServer) GetOrderBook(ctx context.Context, req *pb.OrderBookRequest) (*pb.OrderBookResponse, error) {
	bids, asks := s.book.GetSnapshot()
	
	bidsPb := make([]*pb.PriceLevel, 0)
	asksPb := make([]*pb.PriceLevel, 0)

	// Since GetSnapshot returns linear orders, we need to aggregate them by price level
	// A simpler approach for the gRPC return is just mapping each standing open order
	var lastPrice float64 = -1
	var lastLevel *pb.PriceLevel
	
	for _, b := range bids {
		if b.Price != lastPrice {
			lastLevel = &pb.PriceLevel{Price: b.Price, TotalQuantity: 0, OrderCount: 0}
			bidsPb = append(bidsPb, lastLevel)
			lastPrice = b.Price
		}
		lastLevel.TotalQuantity += b.Quantity
		lastLevel.OrderCount++
	}

	lastPrice = -1
	for _, a := range asks {
		if a.Price != lastPrice {
			lastLevel = &pb.PriceLevel{Price: a.Price, TotalQuantity: 0, OrderCount: 0}
			asksPb = append(asksPb, lastLevel)
			lastPrice = a.Price
		}
		lastLevel.TotalQuantity += a.Quantity
		lastLevel.OrderCount++
	}

	return &pb.OrderBookResponse{
		Symbol: req.Symbol,
		Bids: bidsPb,
		Asks: asksPb,
	}, nil
}

func main() {
	id := flag.String("id", "node1", "Node ID")
	port := flag.Int("port", 50051, "The server port")
	peersInput := flag.String("peers", "node2,node3", "Comma-separated peer IDs")
	flag.Parse()

	peersRaw := strings.Split(*peersInput, ",")
	var peers []string
	for _, p := range peersRaw {
		if strings.TrimSpace(p) != "" {
			peers = append(peers, strings.TrimSpace(p))
		}
	}

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	// Initialize the Raft Node
	raftNode := core.NewRaftNode(*id, peers)
	raftNode.Start()
	
	// Initialize the OrderBook (Assuming AAPL only for the simplified demo)
	orderBook := core.NewLimitOrderBook("AAPL")

	grpcServer := grpc.NewServer()
	exServer := &exchangeServer{
		node: raftNode,
		book: orderBook,
	}
	pb.RegisterExchangeServiceServer(grpcServer, exServer)

	log.Printf("server listening at %v", lis.Addr())
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
