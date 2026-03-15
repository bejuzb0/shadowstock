package main

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"time"

	"shadowexchange/core"
	"shadowexchange/pb"
)

func main() {
	// Use a fixed seed for determinism
	r := rand.New(rand.NewSource(42))

	var orders []core.Order
	
	symbols := []string{"AAPL", "GOOG", "TSLA"}
	
	basePrices := map[string]float64{
		"AAPL": 150.0,
		"GOOG": 2800.0,
		"TSLA": 900.0,
	}

	for i := 0; i < 10000; i++ {
		symbol := symbols[r.Intn(len(symbols))]
		basePrice := basePrices[symbol]
		
		// Random price +/- 5% of base price, rounded to 2 decimals
		priceChange := basePrice * 0.05 * (r.Float64()*2 - 1)
		price := float64(int((basePrice+priceChange)*100)) / 100.0
		
		// Random quantity between 1 and 100
		quantity := float64(r.Intn(100) + 1)
		
		side := pb.OrderSide_BUY
		if r.Intn(2) == 1 {
			side = pb.OrderSide_SELL
		}

		order := core.Order{
			ID:        fmt.Sprintf("order-%d", i),
			UserID:    fmt.Sprintf("user-%d", r.Intn(100)),
			Symbol:    symbol,
			Side:      side,
			Type:      pb.OrderType_LIMIT,
			Quantity:  quantity,
			Price:     price,
			CreatedAt: time.Now(),
			Status:    pb.OrderStatus_PENDING,
		}
		
		orders = append(orders, order)
	}

	outDir := "core/testdata"
	os.MkdirAll(outDir, 0755)
	
	outPath := filepath.Join(outDir, "orders.json")
	file, err := os.Create(outPath)
	if err != nil {
		panic(err)
	}
	defer file.Close()
	
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(orders); err != nil {
		panic(err)
	}
	
	fmt.Printf("Successfully generated 10,000 orders to %s\n", outPath)
}
