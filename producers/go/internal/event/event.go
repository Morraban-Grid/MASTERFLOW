// Package event defines the retail transaction event (contract v1) and its generator.
package event

import (
	"math/rand"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// Transaction is the v1 event contract (contracts/transaction.v1.schema.json).
type Transaction struct {
	EventID         string    `json:"event_id"`
	CustomerID      int       `json:"customer_id"`
	ProductID       string    `json:"product_id"`
	ProductCategory string    `json:"product_category"`
	Quantity        int       `json:"quantity"`
	Price           float64   `json:"price"`
	DiscountApplied float64   `json:"discount_applied"`
	PaymentMethod   string    `json:"payment_method"`
	StoreLocation   string    `json:"store_location"`
	TransactionDate time.Time `json:"transaction_date"`
}

// Violates reports whether the transaction breaks a Silver business rule
// (quantity > 0, price > 0, discount in [0, 100]).
func (t Transaction) Violates() bool {
	return t.Quantity <= 0 || t.Price <= 0 || t.DiscountApplied < 0 || t.DiscountApplied > 100
}

var (
	categories = []string{"Electronics", "Clothing", "Home", "Toys", "Groceries"}
	payments   = []string{"Credit Card", "Debit Card", "Cash", "PayPal"}
	locations  = []string{"New York", "Madrid", "Lima", "Berlin", "Tokyo"}
)

// Generator produces random transactions. It is not safe for concurrent use:
// give each goroutine its own Generator.
type Generator struct {
	rnd       *rand.Rand
	dirtyRate float64
	now       func() time.Time
}

// NewGenerator returns a Generator. dirtyRate is the probability (0..1) that an
// event intentionally violates a business rule.
func NewGenerator(seed int64, dirtyRate float64) *Generator {
	return &Generator{rnd: rand.New(rand.NewSource(seed)), dirtyRate: dirtyRate, now: time.Now}
}

// Next returns the next random transaction.
func (g *Generator) Next() Transaction {
	t := Transaction{
		EventID:         uuid.NewString(),
		CustomerID:      1 + g.rnd.Intn(5000),
		ProductID:       "P" + strconv.Itoa(1000+g.rnd.Intn(500)),
		ProductCategory: categories[g.rnd.Intn(len(categories))],
		Quantity:        1 + g.rnd.Intn(5),
		Price:           float64(500+g.rnd.Intn(50000)) / 100,
		DiscountApplied: float64(g.rnd.Intn(31)),
		PaymentMethod:   payments[g.rnd.Intn(len(payments))],
		StoreLocation:   locations[g.rnd.Intn(len(locations))],
		TransactionDate: g.now().UTC(),
	}
	if g.rnd.Float64() < g.dirtyRate {
		g.corrupt(&t)
	}
	return t
}

func (g *Generator) corrupt(t *Transaction) {
	switch g.rnd.Intn(4) {
	case 0:
		t.DiscountApplied = 101 + float64(g.rnd.Intn(100))
	case 1:
		t.DiscountApplied = -1 - float64(g.rnd.Intn(50))
	case 2:
		t.Quantity = -g.rnd.Intn(3) // 0, -1, -2
	default:
		t.Price = -float64(g.rnd.Intn(100)) // 0 or negative
	}
}
