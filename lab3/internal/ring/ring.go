package ring

import (
	"crypto/sha1"
	"fmt"
	"math/big"
)

const KeyBits = 160

var (
	two     = big.NewInt(2)
	hashMod = new(big.Int).Exp(two, big.NewInt(KeyBits), nil)
)

func HashMod() *big.Int {
	return new(big.Int).Set(hashMod)
}

func CloneID(id *big.Int) *big.Int {
	if id == nil {
		return nil
	}
	return new(big.Int).Set(id)
}

func HashString(input string) *big.Int {
	return HashBytes([]byte(input))
}

func HashBytes(data []byte) *big.Int {
	sum := sha1.Sum(data)
	return new(big.Int).SetBytes(sum[:])
}

func FormatID(id *big.Int) string {
	if id == nil {
		return "<nil>"
	}
	return fmt.Sprintf("%040x", id)
}

// Jump calculates (id + 2^(fingerEntry-1)) mod 2^160 (1-based indexing).
func Jump(id *big.Int, fingerEntry int) *big.Int {
	fingerEntryMinus1 := big.NewInt(int64(fingerEntry) - 1)
	offset := new(big.Int).Exp(two, fingerEntryMinus1, nil)
	sum := new(big.Int).Add(id, offset)
	return sum.Mod(sum, hashMod)
}

// Between tests whether value lies in (start, end] (inclusive) or (start, end) on the ring.
func Between(value, start, end *big.Int, inclusive bool) bool {
	if value == nil || start == nil || end == nil {
		return false
	}
	if end.Cmp(start) > 0 {
		return (start.Cmp(value) < 0 && value.Cmp(end) < 0) || (inclusive && value.Cmp(end) == 0)
	}
	return start.Cmp(value) < 0 || value.Cmp(end) < 0 || (inclusive && value.Cmp(end) == 0)
}

func XORDistance(a, b *big.Int) *big.Int {
	if a == nil || b == nil {
		return nil
	}
	return new(big.Int).Xor(a, b)
}
