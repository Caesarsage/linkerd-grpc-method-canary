package main

import "testing"

func TestSeedsSurviveEviction(t *testing.T) {
	s := newServer("t")
	for i := 0; i < maxOrders*3; i++ {
		s.add("x", 1)
	}
	if len(s.orders) != maxOrders {
		t.Fatalf("len=%d want %d", len(s.orders), maxOrders)
	}
	for i, item := range seedItems {
		if s.orders[i].GetItem() != item {
			t.Fatalf("seed %d = %q", i, s.orders[i].GetItem())
		}
	}
	if s.orders[0].GetId() != "order-1" {
		t.Fatalf("first id %q", s.orders[0].GetId())
	}
	last := s.orders[len(s.orders)-1].GetId()
	if last != "order-3003" {
		t.Fatalf("last id %q", last)
	}
}
