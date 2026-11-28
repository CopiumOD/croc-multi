package grouptransfer

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"golang.org/x/time/rate"
)

// ChunkSize is the plaintext payload croc puts in one data frame.
const ChunkSize = 32 * 1024

// ParseRate parses a byte rate such as "500k", "10M" or "1G" (bytes per
// second, powers of 1024, like croc's --throttleUpload). "" or "0" means
// unlimited and returns 0.
func ParseRate(value string) (int64, error) {
	v := strings.TrimSpace(value)
	if v == "" || v == "0" {
		return 0, nil
	}
	mult := int64(1)
	switch suffix := strings.ToLower(v[len(v)-1:]); suffix {
	case "k":
		mult = 1 << 10
	case "m":
		mult = 1 << 20
	case "g":
		mult = 1 << 30
	}
	if mult != 1 {
		v = v[:len(v)-1]
	}
	n, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid rate %q (examples: 500k, 10M)", value)
	}
	return int64(n * float64(mult)), nil
}

// tokenBucket is a byte-rate limiter that accepts requests larger than its
// burst by splitting them.
type tokenBucket struct {
	lim   *rate.Limiter
	burst int
}

func newTokenBucket(bytesPerSecond int64) *tokenBucket {
	if bytesPerSecond <= 0 {
		return nil
	}
	burst := int(bytesPerSecond / 20) // ~50 ms of traffic
	if burst < 2*ChunkSize {
		burst = 2 * ChunkSize
	}
	return &tokenBucket{lim: rate.NewLimiter(rate.Limit(bytesPerSecond), burst), burst: burst}
}

func (b *tokenBucket) wait(ctx context.Context, n int) error {
	if b == nil {
		return nil
	}
	for n > 0 {
		step := min(n, b.burst)
		if err := b.lim.WaitN(ctx, step); err != nil {
			return err
		}
		n -= step
	}
	return nil
}

func (b *tokenBucket) setRate(bytesPerSecond float64) {
	if b != nil {
		b.lim.SetLimit(rate.Limit(bytesPerSecond))
	}
}
