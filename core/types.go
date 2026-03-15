package core

import (
	"container/list"
	"shadowexchange/pb"
	"time"
)

// Order represents an active order in the matching engine.
type Order struct {
	ID        string
	UserID    string
	Symbol    string
	Side      pb.OrderSide
	Type      pb.OrderType
	Quantity  float64
	Price     float64
	CreatedAt time.Time
	Status    pb.OrderStatus
}

// PriceLevel represents a single price level in the order book.
type PriceLevel struct {
	Price         float64
	TotalQuantity float64
	Orders        *list.List // Doubly linked list of *Order
}

// Trade represents an execution between two orders.
type Trade struct {
	ID          string
	Symbol      string
	BuyOrderID  string
	SellOrderID string
	Quantity    float64
	Price       float64
	ExecutedAt  time.Time
}
