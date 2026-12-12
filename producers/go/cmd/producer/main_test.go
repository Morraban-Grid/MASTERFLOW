package main

import (
	"math/rand"
	"testing"
)

func TestNewTransactionIsWellFormed(t *testing.T) {
	r := rand.New(rand.NewSource(42))
	for i := 0; i < 1000; i++ {
		tx := newTransaction(r)
		if tx.EventID == "" || tx.Quantity < 1 || tx.Price <= 0 {
			t.Fatalf("malformed transaction: %+v", tx)
		}
	}
}
