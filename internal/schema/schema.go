package schema

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// TradeEvent captures the metadata of a single trade event.
type TradeEvent struct {
	TradeID            string    `json:"trade_id"`
	Symbol             string    `json:"symbol"`
	Price              float64   `json:"price"`
	Size               float64   `json:"size"`
	Side               string    `json:"side"` // "buy" | "sell"
	ExchangeTimestamp  time.Time `json:"exchange_timestamp"`
	IngestionTimestamp time.Time `json:"ingestion_timestamp"`
	SequenceNumber     int64     `json:"sequence_number"` // For deduplication on reconnects
}

// SettlementBatch wraps a group of TradeEvents for batch processing and settlement.
type SettlementBatch struct {
	BatchID     string       `json:"batch_id"`
	Trades      []TradeEvent `json:"trades"`
	CreatedAt   time.Time    `json:"created_at"`
	FlushReason string       `json:"flush_reason"` // "size" | "timeout"
	Checksum    string       `json:"checksum"`     // For idempotency checks downstream
}

// NewBatch initializes a new SettlementBatch with a generated UUID.
func NewBatch() *SettlementBatch {
	return &SettlementBatch{
		BatchID:   uuid.New().String(),
		Trades:    make([]TradeEvent, 0),
		CreatedAt: time.Now(),
	}
}

// AddTrade appends a trade to the batch, updates the batch checksum,
// and returns true if the batch size has reached or exceeded the sizeThreshold.
func (b *SettlementBatch) AddTrade(trade TradeEvent, sizeThreshold int) bool {
	b.Trades = append(b.Trades, trade)
	b.Checksum = b.CalculateChecksum()
	return len(b.Trades) >= sizeThreshold
}

// CalculateChecksum computes a SHA-256 checksum representing the contents of the batch.
func (b *SettlementBatch) CalculateChecksum() string {
	h := sha256.New()
	h.Write([]byte(b.BatchID))
	for _, t := range b.Trades {
		h.Write([]byte(t.TradeID))
		h.Write([]byte(fmt.Sprintf(":%d", t.SequenceNumber)))
	}
	return hex.EncodeToString(h.Sum(nil))
}
