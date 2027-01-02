package limitful_test

import (
	"math"
	"math/rand/v2"
	"testing"
)

// tape is the input of a fuzz target, read one decision at a time. A used up
// tape reads as zero, so every byte slice is a valid one.
type tape []byte

func (s *tape) next(below int) int {
	if len(*s) == 0 {
		return 0
	}
	b := (*s)[0]
	*s = (*s)[1:]
	return int(b) % below
}

// The values at which arithmetic goes wrong, apart from those that every
// constructor refuses, so that most of a configuration gets through.
var (
	rejectedEdges = [...]int64{math.MinInt64, -1, 0}
	usualEdges    = [...]int64{1, 2, 3, 1024, 1 << 31, 1 << 62, math.MaxInt64 - 1, math.MaxInt64}
)

// number is usually an accepted edge, sometimes a refused one or any value.
func (s *tape) number() int64 {
	switch s.next(10) {
	case 0:
		return rejectedEdges[s.next(len(rejectedEdges))]
	case 1:
		var n int64
		for range 8 {
			n = n<<8 | int64(s.next(256))
		}
		return n
	}
	return usualEdges[s.next(len(usualEdges))]
}

// seed adds reproducible tapes to the corpus.
func seed(f *testing.F, scripts, length int) {
	random := rand.New(rand.NewPCG(5, 6))
	for range scripts {
		data := make([]byte, 1+random.IntN(length))
		for i := range data {
			data[i] = byte(random.Uint32())
		}
		f.Add(data)
	}
}
