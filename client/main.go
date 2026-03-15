package main

import (
	"context"
	"flag"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"shadowexchange/pb"
)

func main() {
	var addr = flag.String("addr", "localhost:50051", "the address to connect to")
	flag.Parse()

	log.Printf("Connecting to %s...", *addr)

	// Set up a connection to the server.
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("did not connect: %v", err)
	}
	defer conn.Close()
	c := pb.NewExchangeServiceClient(conn)

	// Contact the server and print out its response.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	
	r, err := c.PlaceOrder(ctx, &pb.OrderRequest{
		UserId: "client1",
		Symbol: "AAPL",
		Side: pb.OrderSide_BUY,
		Type: pb.OrderType_LIMIT,
		Quantity: 10,
		Price: 150.50,
	})
	
	if err != nil {
		log.Fatalf("could not place order: %v", err)
	}
	
	log.Printf("Response: Accepted=%v, OrderID=%s, Error=%s", r.GetAccepted(), r.GetOrderId(), r.GetErrorMessage())
}
