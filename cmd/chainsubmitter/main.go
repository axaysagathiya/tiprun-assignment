package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	internalKafka "tiprun-assignment/internal/kafka"
	"tiprun-assignment/internal/mockchain"
	"tiprun-assignment/internal/schema"
)

// DeadLetterMessage defines the payload structure for messages sent to the DLQ.
type DeadLetterMessage struct {
	Batch          schema.SettlementBatch `json:"batch"`
	Reason         string                 `json:"reason"`
	Attempts       int                    `json:"attempts"`
	AttemptHistory []string               `json:"attempt_history"`
	FailedAt       time.Time              `json:"failed_at"`
}

func main() {
	// Initialize structured JSON logger
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	slog.Info("Starting Chain Submitter process")

	// Write self PID file to guarantee exact process tracking
	_ = os.MkdirAll("logs", 0755)
	if err := os.WriteFile("logs/chainsubmitter.pid", []byte(strconv.Itoa(os.Getpid())), 0644); err != nil {
		slog.Error("Failed to write PID file", "error", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Capture termination signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Initialize Kafka Reader (Settlement Batches)
	reader := internalKafka.NewReader(internalKafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "settlement_batches",
		GroupID: "chainsubmitter",
	})
	defer func() {
		slog.Info("Closing Kafka reader")
		if err := reader.Close(); err != nil {
			slog.Error("Error closing Kafka reader", slog.String("error", err.Error()))
		}
	}()

	// Initialize Kafka DLQ Writer
	dlqWriter := internalKafka.NewWriter(internalKafka.WriterConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "dead_letter",
	})
	defer func() {
		slog.Info("Closing DLQ writer")
		if err := dlqWriter.Close(); err != nil {
			slog.Error("Error closing DLQ writer", slog.String("error", err.Error()))
		}
	}()

	// Initialize Mock Chain Client with environment variables
	failureRate := 0.20
	if val, ok := os.LookupEnv("MOCKCHAIN_FAILURE_RATE"); ok {
		if rate, err := strconv.ParseFloat(val, 64); err == nil {
			failureRate = rate
		}
	}
	minDelay := 200 * time.Millisecond
	if val, ok := os.LookupEnv("MOCKCHAIN_MIN_DELAY_MS"); ok {
		if ms, err := strconv.Atoi(val); err == nil {
			minDelay = time.Duration(ms) * time.Millisecond
		}
	}
	maxDelay := 2 * time.Second
	if val, ok := os.LookupEnv("MOCKCHAIN_MAX_DELAY_MS"); ok {
		if ms, err := strconv.Atoi(val); err == nil {
			maxDelay = time.Duration(ms) * time.Millisecond
		}
	}
	chainClient := mockchain.NewClient(failureRate, minDelay, maxDelay)

	// Read loop
	go func() {
		for {
			m, err := reader.FetchMessage(ctx)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					return
				}
				slog.Error("Kafka read error", slog.String("error", err.Error()))
				time.Sleep(1 * time.Second) // Prevent hot loop
				continue
			}

			// Process the fetched message
			processMessage(ctx, m, reader, dlqWriter, chainClient)
		}
	}()

	// Block until signal is received
	sig := <-sigChan
	slog.Info("Initiating graceful shutdown", slog.String("signal", sig.String()))
	cancel()
	slog.Info("Shutdown complete")
}

func processMessage(ctx context.Context, msg kafka.Message, reader *kafka.Reader, dlqWriter *kafka.Writer, chainClient *mockchain.Client) {
	var batch schema.SettlementBatch
	if err := json.Unmarshal(msg.Value, &batch); err != nil {
		slog.Error("Failed to parse settlement batch JSON. Routing directly to DLQ.",
			slog.String("error", err.Error()),
			slog.Int("partition", msg.Partition),
			slog.Int64("offset", msg.Offset),
		)
		
		// Create a mock batch with raw payload for the DLQ to avoid losing message trace
		mockBatch := schema.SettlementBatch{
			BatchID:   fmt.Sprintf("corrupted-offset-%d", msg.Offset),
			CreatedAt: time.Now(),
		}
		errHistory := []string{fmt.Sprintf("JSON parse error: %s", err.Error())}
		
		if dlqErr := publishToDLQ(ctx, dlqWriter, mockBatch, "JSON parse failure", 0, errHistory); dlqErr != nil {
			slog.Error("Failed to route corrupted JSON to DLQ. Offset will not be committed.", slog.String("error", dlqErr.Error()))
			return
		}
		
		// Commit offset only after routing corrupted message to DLQ
		_ = reader.CommitMessages(ctx, msg)
		return
	}

	slog.Info("Fetched settlement batch",
		slog.String("batch_id", batch.BatchID),
		slog.Int("trade_count", len(batch.Trades)),
		slog.String("flush_reason", batch.FlushReason),
	)

	// 1. Validate Batch
	if valErr := validateBatch(batch); valErr != nil {
		slog.Warn("Batch validation failed. Routing straight to DLQ.",
			slog.String("batch_id", batch.BatchID),
			slog.String("reason", valErr.Error()),
		)

		if dlqErr := publishToDLQ(ctx, dlqWriter, batch, valErr.Error(), 0, []string{valErr.Error()}); dlqErr != nil {
			slog.Error("Failed to write invalid batch to DLQ. Offset will not be committed.", slog.String("error", dlqErr.Error()))
			return
		}

		// Commit offset only after routing invalid batch to DLQ
		if commitErr := reader.CommitMessages(ctx, msg); commitErr != nil {
			slog.Error("Failed to commit offset after DLQ routing", slog.String("error", commitErr.Error()))
		}
		return
	}

	// 2. Submit with Retries
	const maxAttempts = 3
	const baseBackoff = 500 * time.Millisecond

	var attempts int
	var errHistory []string
	var success bool
	var txHash string
	var err error
	startTime := time.Now()

	for attempts < maxAttempts {
		attempts++
		slog.Info("Attempting mockchain submission",
			slog.String("batch_id", batch.BatchID),
			slog.Int("attempt", attempts),
		)

		txHash, err = chainClient.Submit(ctx, batch)
		if err == nil {
			success = true
			break
		}

		errHistory = append(errHistory, fmt.Sprintf("attempt %d: %s", attempts, err.Error()))
		slog.Warn("Mockchain submission failed",
			slog.String("batch_id", batch.BatchID),
			slog.Int("attempt", attempts),
			slog.String("error", err.Error()),
		)

		// Check if error is transient (network timeout) or permanent (nonce too low, gas limit)
		// We only retry on ErrNetworkTimeout
		if !errors.Is(err, mockchain.ErrNetworkTimeout) {
			slog.Error("Permanent mockchain error encountered. Aborting retries.",
				slog.String("batch_id", batch.BatchID),
				slog.String("error", err.Error()),
			)
			break
		}

		// Apply backoff if we have attempts left
		if attempts < maxAttempts {
			backoff := baseBackoff * time.Duration(math.Pow(2, float64(attempts-1)))
			slog.Info("Backing off before next submission retry",
				slog.String("batch_id", batch.BatchID),
				slog.Duration("backoff", backoff),
			)
			select {
			case <-ctx.Done():
				slog.Warn("Context cancelled during submission backoff", slog.String("batch_id", batch.BatchID))
				return
			case <-time.After(backoff):
			}
		}
	}

	latency := time.Since(startTime)

	// 3. Handle Outcome and Manual Commits
	if success {
		slog.Info("Successfully submitted settlement batch to chain",
			slog.String("batch_id", batch.BatchID),
			slog.String("tx_hash", txHash),
			slog.Int("trade_count", len(batch.Trades)),
			slog.Int("attempts", attempts),
			slog.Duration("latency", latency),
		)

		// TESTING BREAKPOINT: Inject delay before offset commit to allow manual process termination
		if delayStr := os.Getenv("TEST_COMMIT_DELAY_SEC"); delayStr != "" {
			if sec, err := strconv.Atoi(delayStr); err == nil && sec > 0 {
				slog.Info("TESTING: Ingesting delay before offset commit. Kill the process now!",
					slog.Int("delay_seconds", sec),
				)
				time.Sleep(time.Duration(sec) * time.Second)
			}
		}

		// MANUAL OFFSET COMMIT:
		// Committing the offset only AFTER a successful mockchain transaction receipt.
		//
		// GAP NOTICE (Exactly-Once is NOT guaranteed):
		// If mockchain.Submit() succeeds but the process crashes before executing reader.CommitMessages(),
		// the restarted consumer will consume and submit the batch again, causing duplicate settlement.
		// Idempotency requires the chain client/contract to check and deduplicate by batch.Checksum/ID.
		if commitErr := reader.CommitMessages(ctx, msg); commitErr != nil {
			slog.Error("Failed to commit offset after successful submission", slog.String("error", commitErr.Error()))
		} else {
			slog.Info("Offset committed after successful submission", slog.String("batch_id", batch.BatchID))
		}

	} else {
		slog.Error("All submission attempts exhausted. Routing batch to DLQ.",
			slog.String("batch_id", batch.BatchID),
			slog.Int("attempts", attempts),
			slog.Any("history", errHistory),
		)

		reason := "retry limit exceeded"
		if len(errHistory) > 0 {
			reason = errHistory[len(errHistory)-1]
		}

		// Publish to DLQ
		if dlqErr := publishToDLQ(ctx, dlqWriter, batch, reason, attempts, errHistory); dlqErr != nil {
			// Do NOT commit offsets if DLQ write fails, to prevent silently dropping messages
			slog.Error("Failed to write failed batch to DLQ. Offset will not be committed.",
				slog.String("batch_id", batch.BatchID),
				slog.String("error", dlqErr.Error()),
			)
			return
		}

		slog.Info("Failure successfully routed to DLQ. Committing offset.", slog.String("batch_id", batch.BatchID))

		// Commit offset to avoid partition head-of-line blocking
		if commitErr := reader.CommitMessages(ctx, msg); commitErr != nil {
			slog.Error("Failed to commit offset after DLQ routing", slog.String("error", commitErr.Error()))
		}
	}
}

// validateBatch runs business rules on incoming batches.
func validateBatch(batch schema.SettlementBatch) error {
	if len(batch.Trades) == 0 {
		return errors.New("batch contains 0 trades")
	}

	for _, t := range batch.Trades {
		if t.Price <= 0 {
			return fmt.Errorf("trade %s price is non-positive: %f", t.TradeID, t.Price)
		}
		if t.Size <= 0 {
			return fmt.Errorf("trade %s size is non-positive: %f", t.TradeID, t.Size)
		}
	}

	// Reject batches older than 5 minutes (staleness check)
	const maxAge = 5 * time.Minute
	if time.Since(batch.CreatedAt) > maxAge {
		return fmt.Errorf("batch is stale: created at %s, age %s exceeds max %s",
			batch.CreatedAt.Format(time.RFC3339),
			time.Since(batch.CreatedAt),
			maxAge,
		)
	}

	return nil
}

// publishToDLQ serializes and writes a DLQ wrap message to the dead_letter topic.
func publishToDLQ(ctx context.Context, writer *kafka.Writer, batch schema.SettlementBatch, reason string, attempts int, history []string) error {
	dlqMsg := DeadLetterMessage{
		Batch:          batch,
		Reason:         reason,
		Attempts:       attempts,
		AttemptHistory: history,
		FailedAt:       time.Now(),
	}

	bytes, err := json.Marshal(dlqMsg)
	if err != nil {
		return fmt.Errorf("failed to marshal DLQ message: %w", err)
	}

	return writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(batch.BatchID),
		Value: bytes,
	})
}
