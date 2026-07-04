package mockchain

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"time"

	"tiprun-assignment/internal/schema"
)

// Client simulates a connection to a blockchain node for submitting settlement transactions.
type Client struct {
	failureRate float64
	minDelay    time.Duration
	maxDelay    time.Duration
	randGen     *rand.Rand
}

// NewClient returns a configured mock chain client.
// - failureRate: Probability of transaction failure (between 0.0 and 1.0)
// - minDelay: Minimum duration the submission call will block
// - maxDelay: Maximum duration the submission call will block
func NewClient(failureRate float64, minDelay, maxDelay time.Duration) *Client {
	return &Client{
		failureRate: failureRate,
		minDelay:    minDelay,
		maxDelay:    maxDelay,
		randGen:     rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// Named simulated blockchain errors
var (
	ErrNetworkTimeout  = errors.New("network timeout")
	ErrInsufficientGas = errors.New("insufficient gas")
	ErrNonceTooLow     = errors.New("nonce too low")
)

// Submit simulates sending a SettlementBatch on-chain.
// It will block for a random duration within [minDelay, maxDelay] and fails with the configured failureRate.
func (c *Client) Submit(ctx context.Context, batch schema.SettlementBatch) (string, error) {
	// Calculate delay
	var delay time.Duration
	if c.maxDelay > c.minDelay {
		diff := c.maxDelay - c.minDelay
		delay = c.minDelay + time.Duration(c.randGen.Int63n(int64(diff)))
	} else {
		delay = c.minDelay
	}

	// Block while respecting context cancellation
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-time.After(delay):
	}

	// Trigger simulated error
	if c.randGen.Float64() < c.failureRate {
		switch os.Getenv("MOCKCHAIN_FORCE_ERROR") {
		case "timeout":
			return "", ErrNetworkTimeout
		case "gas":
			return "", ErrInsufficientGas
		case "nonce":
			return "", ErrNonceTooLow
		default:
			errorsList := []error{ErrNetworkTimeout, ErrInsufficientGas, ErrNonceTooLow}
			chosenErr := errorsList[c.randGen.Intn(len(errorsList))]
			return "", chosenErr
		}
	}

	// Generate fake transaction hash using the batch checksum
	hashInput := fmt.Sprintf("%s-%d", batch.Checksum, time.Now().UnixNano())
	hashBytes := sha256.Sum256([]byte(hashInput))
	txHash := "0x" + hex.EncodeToString(hashBytes[:])

	return txHash, nil
}
