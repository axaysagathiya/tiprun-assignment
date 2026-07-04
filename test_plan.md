# Go Settlement Pipeline - Manual Test Plan

This document details the step-by-step test cases required to manually validate the behavior, delivery guarantees, and fault-tolerance of the Go/Redpanda settlement pipeline.

## Prerequisites & Tools
Ensure you have the following installed and running:
* **Docker & Docker Compose**
* **Go 1.21+**
* **rpk** (executed via local command or directly inside the container using `docker exec`)

We utilize the following Makefile commands for process management:
* `make up` - Start the Redpanda broker container.
* `make topics` - Create the `trades`, `settlement_batches`, and `dead_letter` topics.
* `make build` - Compile all Go binaries.
* `make run-all` - Launch the Feed Adapter, Ingestor, and Chain Submitter in the background (logs to `logs/`).
* `make stop-all` - Terminate background Go processes.

---

## Manual Test Cases

### 1. Happy Path (Size-Based Flush)
* **Objective:** Validate that live trades flow from Hyperliquid WS, are consumed and batched by size, published to `settlement_batches`, and submitted to the blockchain.
* **Setup:**
  * Ensure a clean Redpanda broker is running: `make down && make up && make topics`.
  * Ensure environment variables are at default: `BATCH_SIZE=10` and `BATCH_TIMEOUT_SECONDS=30`.
* **Action:**
  1. Compile and launch the pipeline:
     ```bash
     make build
     make run-all
     ```
  2. Monitor the Ingestor logs:
     ```bash
     tail -f logs/ingestor.log
     ```
  3. Inspect the `settlement_batches` topic to verify batches are successfully published:
     ```bash
     docker exec -it redpanda rpk topic consume settlement_batches -n 1
     ```
* **Expected Result:**
  * `feedadapter.log` logs successful websocket trades ingestion and publication.
  * `ingestor.log` prints `"Trade added to batch"` and then `"Flushing batch"` with `reason="size"` every time 10 trades accumulate.
  * `chainsubmitter.log` prints `"Successfully submitted settlement batch to chain"` with transaction hashes and offsets committing.
* **Pass/Fail Criteria:**
  * **Pass:** Batches of size 10 are flushed, published, and successfully settled. Offsets commit on completion.
  * **Fail:** Batches are flushed with sizes other than 10, or offsets commit before publication confirms.

---

### 2. Time-Based Flush
* **Objective:** Validate that if the batch size limit is not met, the batch flushes via the timeout path instead.
* **Setup:**
  * Stop background processes: `make stop-all`.
  * Set `BATCH_SIZE=1000` (so it cannot be met quickly) and `BATCH_TIMEOUT_SECONDS=10` (to trigger timeout).
* **Action:**
  1. Start the services with config overrides:
     ```bash
     BATCH_SIZE=1000 BATCH_TIMEOUT_SECONDS=10 make run-all
     ```
  2. Tail the Ingestor logs:
     ```bash
     tail -f logs/ingestor.log
     ```
* **Expected Result:**
  * Ingestor receives trades and adds them to the current batch.
  * After exactly 10 seconds, the logs print `"Flushing batch"` with `reason="timeout"` and the batch is published to `settlement_batches`.
* **Pass/Fail Criteria:**
  * **Pass:** Batch flushes with `reason="timeout"`, and the timestamp difference between the first trade and flush is ~10s.
  * **Fail:** Batch does not flush, flushes before 10 seconds, or logs `reason="size"`.

---

### 3. Restart Resilience

#### A. Feed Adapter Restart
* **Objective:** Verify that killing `feedadapter` mid-stream doesn't cause consumer-side gaps and that sequence numbers reset correctly.
* **Setup:**
  * Running pipeline.
* **Action:**
  1. Abruptly kill the feedadapter process:
     ```bash
     kill $(cat logs/feedadapter.pid)
     ```
  2. Verify logs record the disconnect/shutdown.
  3. Restart the feedadapter:
     ```bash
     ./bin/feedadapter > logs/feedadapter.log 2>&1 & echo $! > logs/feedadapter.pid
     ```
  4. Inspect logs:
     ```bash
     grep "Published trade to Kafka" logs/feedadapter.log
     ```
* **Expected Result:**
  * Feedadapter prints reconnection attempts and successfully resumes.
  * Sequence numbers in the logs reset back to `1` on connection establishment.
* **Pass/Fail Criteria:**
  * **Pass:** Websocket reconnects and resumes publication with sequence resetting to `1`.
  * **Fail:** Feed Adapter hangs, fails to reconnect, or duplicate sequence IDs overlap.

#### B. Ingestor Crash Mid-Batch
* **Objective:** Validate that if the ingestor crashes with trades in-memory, those trades are re-delivered on restart and not lost.
* **Setup:**
  * Stop processes: `make stop-all`.
  * Set `BATCH_SIZE=1000` to accumulate trades in-memory.
* **Action:**
  1. Run the pipeline:
     ```bash
     BATCH_SIZE=1000 make run-all
     ```
  2. Wait until ~20 trades are added to the batch (check `logs/ingestor.log`).
  3. Abruptly kill the Ingestor (using `kill -9` to prevent graceful shutdown flush):
     ```bash
     kill -9 $(cat logs/ingestor.pid)
     ```
  4. Note the trade IDs that were added to the batch in `logs/ingestor.log` before the crash.
  5. Restart the Ingestor:
     ```bash
     BATCH_SIZE=1000 ./bin/ingestor > logs/ingestor.log 2>&1 & echo $! > logs/ingestor.pid
     ```
  6. Inspect the new log output.
* **Expected Result:**
  * Because offsets were not committed, Redpanda replays those uncommitted trade messages upon restart.
  * The restarted Ingestor logs the addition of the *same* trade IDs to the new batch.
* **Pass/Fail Criteria:**
  * **Pass:** The re-started ingestor re-consumes and batches the pre-crash trade IDs.
  * **Fail:** Pre-crash trades are skipped, causing data loss.

#### C. Chain Submitter Crash (At-Least-Once Demo)
* **Objective:** Force a crash between a successful mockchain submit and offset commit, confirming duplicate submission occurs on restart.
* **Setup:**
  * Use the built-in testing breakpoint `TEST_COMMIT_DELAY_SEC=15` to inject a 15-second delay between the successful submission and the offset commit.
* **Action:**
  1. Stop background processes: `make stop-all`.
  2. Start the pipeline with the testing breakpoint:
     ```bash
     TEST_COMMIT_DELAY_SEC=15 make run-all
     ```
  3. Tail the Chain Submitter logs:
     ```bash
     tail -f logs/chainsubmitter.log
     ```
  4. Wait for a batch to process. As soon as you see the log containing `"TESTING: Ingesting delay before offset commit. Kill the process now!"`, execute the kill command (you have a 15-second window):
     ```bash
     kill -9 $(cat logs/chainsubmitter.pid)
     ```
  5. Restart the Submitter normally (which will rebuild all processes):
     ```bash
     make run-all
     ```
* **Expected Result:**
  * On restart, the same batch is re-consumed and submitted to the mockchain a second time (producing a new transaction hash).
* **Pass/Fail Criteria:**
  * **Pass:** Duplicate submission occurs (verifying at-least-once guarantee).
  * **Fail:** The batch is skipped on restart (data loss risk).

#### D. Redpanda Broker Outage
* **Objective:** Verify Go clients automatically reconnect when Redpanda restarts.
* **Setup:**
  * Pipeline running.
* **Action:**
  1. Restart the Redpanda docker container:
     ```bash
     docker restart redpanda
     ```
  2. Monitor all logs (`logs/*.log`) for reconnection events.
* **Expected Result:**
  * Go clients log connection errors while Redpanda is restarting, then resume normal operations once the broker is back online.
* **Pass/Fail Criteria:**
  * **Pass:** Go binaries remain running and recover automatically.
  * **Fail:** Go processes crash (panic/exit) due to broker unavailability.

---

### 4. Invalid Data / Dead Letter Path (DLQ)
* **Objective:** Validate validation checks and verify stale/invalid batches land in the DLQ.
* **Setup:**
  * Running pipeline.
* **Action:**
  1. Produce an invalid batch (zero price trade) directly onto the `settlement_batches` topic:
     ```bash
     docker exec -i redpanda rpk topic produce settlement_batches <<EOF
     {"batch_id":"invalid-batch-1","trades":[{"trade_id":"T1","symbol":"BTC","price":0.0,"size":1.0}],"created_at":"$(date -u +"%Y-%m-%dT%H:%M:%SZ")"}
     EOF
     ```
  2. Produce a stale batch (created >5 mins ago) onto the topic:
     ```bash
     docker exec -i redpanda rpk topic produce settlement_batches <<EOF
     {"batch_id":"stale-batch-2","trades":[{"trade_id":"T2","symbol":"BTC","price":90000.0,"size":1.0}],"created_at":"2020-01-01T00:00:00Z"}
     EOF
     ```
  3. Inspect the `dead_letter` topic to see the rejected messages:
     ```bash
     docker exec -it redpanda rpk topic consume dead_letter -n 2
     ```
* **Expected Result:**
  * Submitter logs validation errors for both batches.
  * Both batches land in the `dead_letter` topic wrapped in `DeadLetterMessage`.
  * Offsets for both messages are successfully committed.
* **Pass/Fail Criteria:**
  * **Pass:** Both messages land in the `dead_letter` topic, and the consumer group offsets are committed (no head-of-line blocking).
  * **Fail:** Messages are ignored, processor panics, or the partition freezes.

---

### 5. Retry Path (Transient Error Backoff)
* **Objective:** Validate that transient network timeout errors prompt 3 submission attempts with exponential backoff before routing to DLQ.
* **Setup:**
  * Stop pipeline: `make stop-all`.
  * Set environment variables to force 100% failure rate with network timeouts.
* **Action:**
  1. Restart services:
     ```bash
     MOCKCHAIN_FAILURE_RATE=1.0 MOCKCHAIN_FORCE_ERROR=timeout make run-all
     ```
  2. Monitor the Submitter logs:
     ```bash
     tail -f logs/chainsubmitter.log
     ```
  3. Inspect the `dead_letter` topic:
     ```bash
     docker exec -it redpanda rpk topic consume dead_letter -n 1
     ```
* **Expected Result:**
  * Submitter logs 3 distinct submission attempts.
  * Backoff timing grows exponentially: attempt 1 -> 500ms sleep -> attempt 2 -> 1s sleep -> attempt 3.
  * Batch lands in `dead_letter` with `"retry limit exceeded"`, then offset commits.
* **Pass/Fail Criteria:**
  * **Pass:** Submitter retries exactly 3 times with exponential backoff before sending to the DLQ.
  * **Fail:** Submitter retries more/less than 3 times, backoffs are flat, or offset commits without DLQ write.
