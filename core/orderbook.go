package core

import (
	"container/list"
	"fmt"
	"shadowexchange/pb"
	"sync"
	"time"

	"github.com/emirpasic/gods/trees/redblacktree"
)

// LimitOrderBook maintains the state of bids and asks for a specific symbol.
type LimitOrderBook struct {
	Symbol string

	// Bids are sorted descending (highest price first)
	Bids *redblacktree.Tree
	// Asks are sorted ascending (lowest price first)
	Asks *redblacktree.Tree

	// Map OrderID to list element for O(1) cancellation
	Orders map[string]*list.Element

	mu sync.RWMutex
}

// Float64ComparatorAsc compares two float64s in ascending order (for Asks: lowest price first).
func Float64ComparatorAsc(a, b interface{}) int {
	aAsserted := a.(float64)
	bAsserted := b.(float64)
	switch {
	case aAsserted > bAsserted:
		return 1
	case aAsserted < bAsserted:
		return -1
	default:
		return 0
	}
}

// Float64ComparatorDesc compares two float64s in descending order (for Bids: highest price first).
func Float64ComparatorDesc(a, b interface{}) int {
	aAsserted := a.(float64)
	bAsserted := b.(float64)
	switch {
	case aAsserted > bAsserted:
		return -1
	case aAsserted < bAsserted:
		return 1
	default:
		return 0
	}
}

// NewLimitOrderBook initializes a new LimitOrderBook for the given symbol.
func NewLimitOrderBook(symbol string) *LimitOrderBook {
	return &LimitOrderBook{
		Symbol: symbol,
		Bids:   redblacktree.NewWith(Float64ComparatorDesc),
		Asks:   redblacktree.NewWith(Float64ComparatorAsc),
		Orders: make(map[string]*list.Element),
	}
}

// AddOrder adds a new order to the order book without matching.
// Useful for initializing the book from a snapshot or log.
func (ob *LimitOrderBook) AddOrder(order *Order) {
	ob.mu.Lock()
	defer ob.mu.Unlock()
	ob.addOrderUnsafe(order)
}

// addOrderUnsafe adds an order without acquiring the lock.
func (ob *LimitOrderBook) addOrderUnsafe(order *Order) {
	var tree *redblacktree.Tree
	if order.Side == pb.OrderSide_BUY {
		tree = ob.Bids
	} else {
		tree = ob.Asks
	}

	var level *PriceLevel
	if node, found := tree.Get(order.Price); found {
		level = node.(*PriceLevel)
	} else {
		level = &PriceLevel{
			Price:         order.Price,
			TotalQuantity: 0,
			Orders:        list.New(),
		}
		tree.Put(order.Price, level)
	}

	// Add order to the end of the doubly linked list
	element := level.Orders.PushBack(order)
	level.TotalQuantity += order.Quantity

	// Store in map for fast cancellation
	ob.Orders[order.ID] = element
}

// CancelOrder removes an order from the order book by its ID.
func (ob *LimitOrderBook) CancelOrder(orderID string) bool {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	element, exists := ob.Orders[orderID]
	if !exists {
		return false
	}

	order := element.Value.(*Order)

	var tree *redblacktree.Tree
	if order.Side == pb.OrderSide_BUY {
		tree = ob.Bids
	} else {
		tree = ob.Asks
	}

	// Remove from list and update quantities
	if node, found := tree.Get(order.Price); found {
		level := node.(*PriceLevel)
		level.Orders.Remove(element)
		level.TotalQuantity -= order.Quantity

		// If level is empty, remove it from the tree
		if level.Orders.Len() == 0 {
			tree.Remove(order.Price)
		}
	}

	// Remove from map
	delete(ob.Orders, orderID)

	order.Status = pb.OrderStatus_CANCELLED
	return true
}

// ProcessOrder matches an incoming order against the opposite side of the book.
// If it is not fully filled, the remainder is added to the book.
// Returns a slice of executed trades.
func (ob *LimitOrderBook) ProcessOrder(order *Order) []*Trade {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	var trades []*Trade
	var oppositeTree *redblacktree.Tree

	if order.Side == pb.OrderSide_BUY {
		oppositeTree = ob.Asks
	} else {
		oppositeTree = ob.Bids
	}

	// Iterate through the opposite side to find matches
	for order.Quantity > 0 {
		var node *redblacktree.Node
		if oppositeTree.Size() == 0 {
			break
		}

		node = oppositeTree.Left()

		levelPrice := node.Key.(float64)
		level := node.Value.(*PriceLevel)

		// Check if the price overlaps
		if order.Side == pb.OrderSide_BUY && order.Price < levelPrice {
			break // Buy order price is lower than the lowest ask
		}
		if order.Side == pb.OrderSide_SELL && order.Price > levelPrice {
			break // Sell order price is higher than the highest bid
		}

		// Match against orders in this price level (FIFO)
		elem := level.Orders.Front()
		for elem != nil && order.Quantity > 0 {
			standingOrder := elem.Value.(*Order)

			// Determine trade quantity
			tradeQty := standingOrder.Quantity
			if order.Quantity < tradeQty {
				tradeQty = order.Quantity
			}

			// Create trade
			trade := &Trade{
				ID:         fmt.Sprintf("tr-%d-%s-%s", time.Now().UnixNano(), order.ID, standingOrder.ID),
				Symbol:     ob.Symbol,
				Quantity:   tradeQty,
				Price:      levelPrice, // Execution price is the standing limit price
				ExecutedAt: time.Now(),
			}

			if order.Side == pb.OrderSide_BUY {
				trade.BuyOrderID = order.ID
				trade.SellOrderID = standingOrder.ID
			} else {
				trade.BuyOrderID = standingOrder.ID
				trade.SellOrderID = order.ID
			}
			trades = append(trades, trade)

			// Update quantities
			standingOrder.Quantity -= tradeQty
			order.Quantity -= tradeQty
			level.TotalQuantity -= tradeQty

			nextElem := elem.Next()
			// If standing order is fully filled, remove it
			if standingOrder.Quantity == 0 {
				standingOrder.Status = pb.OrderStatus_FILLED
				level.Orders.Remove(elem)
				delete(ob.Orders, standingOrder.ID)
			} else {
				standingOrder.Status = pb.OrderStatus_PARTIALLY_FILLED
			}
			elem = nextElem
		}

		// Remove level if it's empty
		if level.Orders.Len() == 0 {
			oppositeTree.Remove(levelPrice)
		}
	}

	// If the incoming order still has quantity remaining, add to book
	if order.Quantity > 0 {
		order.Status = pb.OrderStatus_PENDING
		if len(trades) > 0 {
			order.Status = pb.OrderStatus_PARTIALLY_FILLED
		}
		ob.addOrderUnsafe(order)
	} else {
		order.Status = pb.OrderStatus_FILLED
	}

	return trades
}

// GetSnapshot returns a deep copy of current open orders for debugging or auditing.
func (ob *LimitOrderBook) GetSnapshot() ([]*Order, []*Order) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	var bids []*Order
	bidIt := ob.Bids.Iterator()
	for bidIt.Next() {
		level := bidIt.Value().(*PriceLevel)
		for e := level.Orders.Front(); e != nil; e = e.Next() {
			orderCopy := *(e.Value.(*Order))
			bids = append(bids, &orderCopy)
		}
	}

	var asks []*Order
	askIt := ob.Asks.Iterator()
	for askIt.Next() {
		level := askIt.Value().(*PriceLevel)
		for e := level.Orders.Front(); e != nil; e = e.Next() {
			orderCopy := *(e.Value.(*Order))
			asks = append(asks, &orderCopy)
		}
	}

	return bids, asks
}
