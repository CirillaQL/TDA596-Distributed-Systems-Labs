package ring

import (
	"math/big"
	"testing"
)

func TestBetween(t *testing.T) {
	b := func(v int64) *big.Int { return big.NewInt(v) }

	tests := []struct {
		name      string
		val       int64
		start     int64
		end       int64
		inclusive bool
		want      bool
	}{
		// Normal arc (10, 20) / (10, 20]
		{"normal inside", 15, 10, 20, false, true},
		{"normal at start exclusive", 10, 10, 20, true, false},
		{"normal at end exclusive", 20, 10, 20, false, false},
		{"normal at end inclusive", 20, 10, 20, true, true},
		{"normal outside below", 5, 10, 20, true, false},
		{"normal outside above", 25, 10, 20, true, false},

		// Wrap-around arc (20, 10) / (20, 10]
		{"wrap above start", 25, 20, 10, false, true},
		{"wrap below end", 5, 20, 10, false, true},
		{"wrap at start exclusive", 20, 20, 10, true, false},
		{"wrap at end exclusive", 10, 20, 10, false, false},
		{"wrap at end inclusive", 10, 20, 10, true, true},
		{"wrap outside middle", 15, 20, 10, true, false},

		// Single-node ring: start == end
		{"equal endpoints inclusive same val", 10, 10, 10, true, true},
		{"equal endpoints inclusive other val", 15, 10, 10, true, true},
		{"equal endpoints exclusive same val", 10, 10, 10, false, false},
		{"equal endpoints exclusive other val", 15, 10, 10, false, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := Between(b(tc.val), b(tc.start), b(tc.end), tc.inclusive)
			if got != tc.want {
				t.Fatalf("Between(%d, %d, %d, %v) = %v, want %v",
					tc.val, tc.start, tc.end, tc.inclusive, got, tc.want)
			}
		})
	}
}

func TestJump(t *testing.T) {
	id := big.NewInt(10)
	if got := Jump(id, 1); got.Cmp(big.NewInt(11)) != 0 {
		t.Fatalf("Jump(10, 1) = %v, want 11", got)
	}
	if got := Jump(id, 4); got.Cmp(big.NewInt(18)) != 0 {
		t.Fatalf("Jump(10, 4) = %v, want 18", got)
	}

	// Wrap-around near 2^160 - 1
	maxID := new(big.Int).Sub(HashMod(), big.NewInt(1))
	if got := Jump(maxID, 1); got.Cmp(big.NewInt(0)) != 0 {
		t.Fatalf("Jump(2^160-1, 1) = %v, want 0", got)
	}
}

func TestXORDistanceAndClone(t *testing.T) {
	a := big.NewInt(0b1010)
	b := big.NewInt(0b1100)
	dist := XORDistance(a, b)
	if dist.Cmp(big.NewInt(0b0110)) != 0 {
		t.Fatalf("XORDistance = %b, want 0110", dist)
	}

	cloned := CloneID(a)
	cloned.SetInt64(999)
	if a.Int64() != 0b1010 {
		t.Fatalf("CloneID mutated original value")
	}
}
