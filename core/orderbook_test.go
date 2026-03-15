package core_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"testing"
	"time"

	"shadowexchange/core"
)

// hashState creates a deterministic hash of the orderbook's current state
// to easily compare the final outcome across runs.
func hashState(ob *core.LimitOrderBook) string {
	bids, asks := ob.GetSnapshot()

	stateStr := ""
	for _, b := range bids {
		stateStr += fmt.Sprintf("B:%.2f:%.2f:", b.Price, b.Quantity)
	}
	stateStr += "|"
	for _, a := range asks {
		stateStr += fmt.Sprintf("A:%.2f:%.2f:", a.Price, a.Quantity)
	}

	hash := sha256.Sum256([]byte(stateStr))
	return hex.EncodeToString(hash[:])
}

// hashTrades creates a deterministic hash of the sequence of executed trades.
func hashTrades(trades []*core.Trade) string {
	stateStr := ""
	for _, t := range trades {
		stateStr += fmt.Sprintf("T:%.2f:%.2f:%s:%s:", t.Price, t.Quantity, t.BuyOrderID, t.SellOrderID)
	}

	hash := sha256.Sum256([]byte(stateStr))
	return hex.EncodeToString(hash[:])
}

func TestDeterministicMatching(t *testing.T) {
	// Read the pre-generated deterministic orders
	file, err := os.Open("testdata/orders.json")
	if err != nil {
		t.Fatalf("Failed to open test orders: %v", err)
	}
	defer file.Close()

	var originalOrders []core.Order
	if err := json.NewDecoder(file).Decode(&originalOrders); err != nil {
		t.Fatalf("Failed to parse test orders: %v", err)
	}

	// Group orders by symbol so we can process them into separate books
	ordersBySymbol := make(map[string][]*core.Order)
	for i := range originalOrders {
		order := &originalOrders[i]
		// reset timestamp so that our hash is perfectly deterministic based on sequence and not time
		order.CreatedAt = time.Time{}
		ordersBySymbol[order.Symbol] = append(ordersBySymbol[order.Symbol], order)
	}

	// Expected hashes for 10,000 orders (symbols processed in sorted order: AAPL, GOOG, TSLA).
	expectedBookHash := "7473d95597b58e2cc403c6438a0f5e1c2529aea4b1b153cc85e7847f492bd6e2"
	expectedTradeHash := "88466f1f52304b5312c08391bfbb90c94f0c1284a113742b6644a8689a2fd3c8"

	allTrades := make([]*core.Trade, 0)
	finalBookHashes := ""

	symbols := make([]string, 0, len(ordersBySymbol))
	for symbol := range ordersBySymbol {
		symbols = append(symbols, symbol)
	}
	sort.Strings(symbols)
	for _, symbol := range symbols {
		orders := ordersBySymbol[symbol]
		ob := core.NewLimitOrderBook(symbol)
		var symbolTrades []*core.Trade

		for _, o := range orders {
			executed := ob.ProcessOrder(o)
			// Nullify the ExecutedAt timestamps to ensure deterministic hashing
			for _, t := range executed {
				t.ExecutedAt = time.Time{}
				// Also nullify time-dependent ID
				t.ID = "deterministic-id"
			}
			symbolTrades = append(symbolTrades, executed...)
		}
		
		allTrades = append(allTrades, symbolTrades...)
		finalBookHashes += hashState(ob)
	}

	// Hash the combined final states
	bookHashBytes := sha256.Sum256([]byte(finalBookHashes))
	finalBookHash := hex.EncodeToString(bookHashBytes[:])
	
	finalTradeHash := hashTrades(allTrades)

	t.Logf("Final Book Hash:  %s", finalBookHash)
	t.Logf("Final Trade Hash: %s", finalTradeHash)

	// Since we are running this for the first time, let's just log them so we can hardcode them
	// If the user already provided them, we would assert them here.
	if expectedBookHash != "" && finalBookHash != expectedBookHash {
		t.Errorf("Deterministic failure! Book hash changed.\nExpected: %s\nActual:   %s", expectedBookHash, finalBookHash)
	}
	
	if expectedTradeHash != "" && finalTradeHash != expectedTradeHash {
		t.Errorf("Deterministic failure! Trade sequence changed.\nExpected: %s\nActual:   %s", expectedTradeHash, finalTradeHash)
	}
}
