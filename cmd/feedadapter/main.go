package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	"github.com/segmentio/kafka-go"
	"tiprun-assignment/internal/schema"
)

// Hyperliquid trade channel payload structures
type WSMessage struct {
	Channel string        `json:"channel"`
	Data    []WSTradeData `json:"data"`
}

type WSTradeData struct {
	Coin string `json:"coin"`
	Side string `json:"side"` // "A" (Ask/Sell) | "B" (Bid/Buy)
	Px   string `json:"px"`
	Sz   string `json:"sz"`
	Hash string `json:"hash"`
	Time int64  `json:"time"` // Milliseconds
}

func main() {
	// Initialize structured JSON logger
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	slog.Info("Starting Feed Adapter process")

	// Write self PID file to guarantee exact process tracking
	_ = os.MkdirAll("logs", 0755)
	if err := os.WriteFile("logs/feedadapter.pid", []byte(strconv.Itoa(os.Getpid())), 0644); err != nil {
		slog.Error("Failed to write PID file", "error", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Capture termination signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Initialize Kafka Writer
	kafkaWriter := &kafka.Writer{
		Addr:     kafka.TCP("localhost:9092"),
		Topic:    "trades",
		Balancer: &kafka.LeastBytes{},
		Completion: func(messages []kafka.Message, err error) {
			if err != nil {
				slog.Error("Kafka publish failed", slog.String("error", err.Error()))
				return
			}
			for _, m := range messages {
				var trade schema.TradeEvent
				if err := json.Unmarshal(m.Value, &trade); err == nil {
					slog.Info("Published trade to Kafka",
						slog.String("trade_id", trade.TradeID),
						slog.String("asset", trade.Symbol),
						slog.Int("partition", m.Partition),
						slog.Int64("offset", m.Offset),
					)
				}
			}
		},
	}

	// Channel to signal that processing loop has stopped
	doneChan := make(chan struct{})

	go func() {
		defer close(doneChan)

		wsURL := "wss://api.hyperliquid.xyz/ws"
		subMsg := map[string]interface{}{
			"method": "subscribe",
			"subscription": map[string]interface{}{
				"type": "trades",
				"coin": "BTC",
			},
		}

		baseBackoff := 100 * time.Millisecond
		maxBackoff := 10 * time.Second
		attempt := 0

		for {
			select {
			case <-ctx.Done():
				return
			default:
			}

			slog.Info("Connecting to WebSocket", slog.String("url", wsURL), slog.Int("attempt", attempt+1))
			
			// Dial with context to support shutdown mid-connection
			conn, _, err := websocket.DefaultDialer.DialContext(ctx, wsURL, nil)
			if err != nil {
				attempt++
				backoff := time.Duration(math.Min(float64(baseBackoff)*math.Pow(2, float64(attempt)), float64(maxBackoff)))
				slog.Error("WebSocket connection failed", slog.String("error", err.Error()), slog.Duration("backoff", backoff))
				
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
					continue
				}
			}

			slog.Info("Connected to WebSocket, sending subscription")
			if err := conn.WriteJSON(subMsg); err != nil {
				slog.Error("Failed to send subscribe message", slog.String("error", err.Error()))
				conn.Close()
				continue
			}

			// Connection established and subscribed; reset backoff
			attempt = 0
			var sequenceNumber int64 = 0

			// Monitor context in a separate goroutine to close connection on shutdown
			connCloseChan := make(chan struct{})
			go func() {
				select {
				case <-ctx.Done():
					slog.Info("Shutdown signal received, closing WS connection")
					conn.Close()
				case <-connCloseChan:
					// Read loop finished normally, exit goroutine
				}
			}()

			// Read loop
			for {
				_, msgBytes, err := conn.ReadMessage()
				if err != nil {
					slog.Error("WebSocket read error or connection disconnected", slog.String("error", err.Error()))
					conn.Close()
					break
				}

				var rawMsg map[string]interface{}
				if err := json.Unmarshal(msgBytes, &rawMsg); err != nil {
					slog.Warn("Failed to unmarshal raw JSON message", slog.String("error", err.Error()))
					continue
				}

				channel, _ := rawMsg["channel"].(string)
				if channel == "subscriptionResponse" {
					slog.Info("Subscription acknowledged by Hyperliquid WS")
					continue
				}

				if channel == "trades" {
					var wsMsg WSMessage
					if err := json.Unmarshal(msgBytes, &wsMsg); err != nil {
						slog.Warn("Failed to parse trade message details", slog.String("error", err.Error()))
						continue
					}

					for _, t := range wsMsg.Data {
						sequenceNumber++

						px, err := strconv.ParseFloat(t.Px, 64)
						if err != nil {
							slog.Warn("Failed to parse trade price", slog.String("px", t.Px), slog.String("error", err.Error()))
							continue
						}

						sz, err := strconv.ParseFloat(t.Sz, 64)
						if err != nil {
							slog.Warn("Failed to parse trade size", slog.String("sz", t.Sz), slog.String("error", err.Error()))
							continue
						}

						side := "sell"
						if t.Side == "B" {
							side = "buy"
						}

						tradeEvent := schema.TradeEvent{
							TradeID:            t.Hash,
							Symbol:             t.Coin,
							Price:              px,
							Size:               sz,
							Side:               side,
							ExchangeTimestamp:  time.UnixMilli(t.Time),
							IngestionTimestamp: time.Now(),
							SequenceNumber:     sequenceNumber,
						}

						tradeJSON, err := json.Marshal(tradeEvent)
						if err != nil {
							slog.Error("Failed to marshal trade event", slog.String("error", err.Error()))
							continue
						}

						err = kafkaWriter.WriteMessages(ctx, kafka.Message{
							Key:   []byte(tradeEvent.Symbol),
							Value: tradeJSON,
						})
						if err != nil {
							slog.Error("Failed to write to Kafka", slog.String("error", err.Error()))
						}
					}
				}
			}

			// Stop connection monitor goroutine
			close(connCloseChan)
			slog.Info("Reconnecting to WebSocket in 1 second")
			time.Sleep(1 * time.Second)
		}
	}()

	// Wait for OS signal
	sig := <-sigChan
	slog.Info("Initiating graceful shutdown", slog.String("signal", sig.String()))
	cancel()

	// Wait for processing goroutine to stop
	<-doneChan

	// Flush and close Kafka Writer
	slog.Info("Flushing and closing Kafka writer")
	if err := kafkaWriter.Close(); err != nil {
		slog.Error("Error closing Kafka writer", slog.String("error", err.Error()))
	}
	slog.Info("Shutdown complete")
}
