package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	internalKafka "tiprun-assignment/internal/kafka"
	"tiprun-assignment/internal/schema"

	"github.com/segmentio/kafka-go"
)

func main() {
	// Initialize structured JSON logger
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	slog.Info("Starting Trade Ingestor + Batch Publisher process")

	// Write self PID file to guarantee exact process tracking
	_ = os.MkdirAll("logs", 0755)
	if err := os.WriteFile("logs/ingestor.pid", []byte(strconv.Itoa(os.Getpid())), 0644); err != nil {
		slog.Error("Failed to write PID file", "error", err)
	}

	// Parse batch config from environment
	batchSizeLimit := 10
	if val, ok := os.LookupEnv("BATCH_SIZE"); ok {
		if limit, err := strconv.Atoi(val); err == nil {
			batchSizeLimit = limit
		}
	}

	batchTimeout := 30 * time.Second
	if val, ok := os.LookupEnv("BATCH_TIMEOUT_SECONDS"); ok {
		if secs, err := strconv.Atoi(val); err == nil {
			batchTimeout = time.Duration(secs) * time.Second
		}
	}

	slog.Info("Configured batch settings",
		slog.Int("batch_size_limit", batchSizeLimit),
		slog.Duration("batch_timeout", batchTimeout),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Capture termination signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Initialize Kafka Reader and Writer
	reader := internalKafka.NewReader(internalKafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "trades",
		GroupID: "ingestor",
	})
	defer func() {
		slog.Info("Closing Kafka reader")
		if err := reader.Close(); err != nil {
			slog.Error("Error closing Kafka reader", slog.String("error", err.Error()))
		}
	}()

	writer := internalKafka.NewWriter(internalKafka.WriterConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "settlement_batches",
	})
	defer func() {
		slog.Info("Closing Kafka writer")
		if err := writer.Close(); err != nil {
			slog.Error("Error closing Kafka writer", slog.String("error", err.Error()))
		}
	}()

	// Channels for coordinator communication
	messageChan := make(chan kafka.Message, 100)
	doneChan := make(chan struct{})

	// 1. Consumer Goroutine: Fetches raw messages and forwards to batch coordinator
	go func() {
		for {
			m, err := reader.FetchMessage(ctx)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					return
				}
				slog.Error("Kafka read error", slog.String("error", err.Error()))
				time.Sleep(1 * time.Second) // Prevent hot loop on connection issues
				continue
			}
			select {
			case <-ctx.Done():
				return
			case messageChan <- m:
			}
		}
	}()

	// 2. Coordinator Goroutine: Manages thread-safe batch state and handles flushing
	go func() {
		defer close(doneChan)

		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		currentBatch := schema.NewBatch()
		var batchMessages []kafka.Message

		for {
			select {
			case <-ctx.Done():
				// Flush any remaining trades in the batch before exiting
				if len(currentBatch.Trades) > 0 {
					slog.Info("Flushing final partial batch on shutdown", "batch_id", currentBatch.BatchID, "size", len(currentBatch.Trades))
					flushCtx, flushCancel := context.WithTimeout(context.Background(), 5*time.Second)
					flushBatch(flushCtx, currentBatch, batchMessages, "shutdown", writer, reader)
					flushCancel()
				}
				return

			case msg := <-messageChan:
				var trade schema.TradeEvent
				if err := json.Unmarshal(msg.Value, &trade); err != nil {
					slog.Error("Failed to parse trade JSON. Committing offset to avoid blocking partition.",
						slog.String("error", err.Error()),
						slog.Int("partition", msg.Partition),
						slog.Int64("offset", msg.Offset),
					)
					// Commit poison message immediately to avoid head-of-line blocking
					_ = reader.CommitMessages(ctx, msg)
					continue
				}

				slog.Info("Trade added to batch",
					slog.String("trade_id", trade.TradeID),
					slog.String("symbol", trade.Symbol),
					slog.String("batch_id", currentBatch.BatchID),
					slog.Int("batch_size", len(currentBatch.Trades)+1),
				)

				// Start the batch time window when the first trade is added
				if len(currentBatch.Trades) == 0 {
					currentBatch.CreatedAt = time.Now()
				}

				batchMessages = append(batchMessages, msg)

				// Add trade to batch. If returns true, size threshold is reached.
				if currentBatch.AddTrade(trade, batchSizeLimit) {
					flushBatch(ctx, currentBatch, batchMessages, "size", writer, reader)
					currentBatch = schema.NewBatch()
					batchMessages = nil
				}

			case <-ticker.C:
				if len(currentBatch.Trades) > 0 && time.Since(currentBatch.CreatedAt) >= batchTimeout {
					flushBatch(ctx, currentBatch, batchMessages, "timeout", writer, reader)
					currentBatch = schema.NewBatch()
					batchMessages = nil
				}
			}
		}
	}()

	// Block until signal is received
	sig := <-sigChan
	slog.Info("Initiating graceful shutdown", slog.String("signal", sig.String()))
	cancel()

	// Wait for coordinator goroutine to flush and exit
	<-doneChan
	slog.Info("Shutdown complete")
}

// flushBatch serializes and publishes a SettlementBatch to Kafka, then commits the source trade offsets.
func flushBatch(ctx context.Context, batch *schema.SettlementBatch, msgs []kafka.Message, reason string, writer *kafka.Writer, reader *kafka.Reader) {
	batch.FlushReason = reason

	tradeIDs := make([]string, len(batch.Trades))
	for i, t := range batch.Trades {
		tradeIDs[i] = t.TradeID
	}

	slog.Info("Flushing batch",
		slog.String("batch_id", batch.BatchID),
		slog.Int("size", len(batch.Trades)),
		slog.String("reason", reason),
		slog.Any("trade_ids", tradeIDs),
	)

	batchBytes, err := json.Marshal(batch)
	if err != nil {
		slog.Error("Failed to marshal batch", slog.String("error", err.Error()))
		return
	}

	// Publish batch to Kafka
	// Message key is batch.BatchID to ensure partition hashing downstream
	err = writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(batch.BatchID),
		Value: batchBytes,
	})
	if err != nil {
		slog.Error("Failed to publish batch to Kafka. Offsets will not be committed.", slog.String("error", err.Error()))
		return
	}

	// MANUAL OFFSET COMMIT:
	// Offsets are committed only after we receive confirmation that the batch has been successfully
	// published to the downstream settlement_batches topic.
	// Trade-off: If the process crashes after publishing the batch but before committing offsets,
	// the broker will re-deliver the trades on restart, leading to duplicates. This ensures at-least-once delivery.
	err = reader.CommitMessages(ctx, msgs...)
	if err != nil {
		slog.Error("Failed to commit source offsets after batch publish", slog.String("error", err.Error()))
		return
	}

	slog.Info("Offsets committed successfully",
		slog.String("batch_id", batch.BatchID),
		slog.Int("committed_count", len(msgs)),
	)
}

// CRASH RECOVERY BEHAVIOR & LIMITATIONS:
//
// 1. Partially-Built Batch Loss:
//    When the process crashes (e.g. SIGKILL, out-of-memory, hardware fault), the un-flushed batch
//    stored in-memory is lost.
//
// 2. At-Least-Once Replay:
//    Because offsets are manually committed ONLY after the batch is successfully published to Kafka,
//    the restarted consumer group will resume from the last successfully committed offset. The broker
//    will replay all trades that were part of the lost in-flight batch.
//
// 3. Downstream Duplication & Idempotency:
//    Replayed trades will be grouped into a brand-new batch with a new BatchID. Downstream submitters
//    must expect duplicate trade elements across different batch IDs, and handle deduplication
//    idempotently using individual trade transaction hashes or batch checksums.
