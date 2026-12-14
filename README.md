# market-radar

Live crypto market analytics on a real big data stack. C# + SQL. The JVM engines (Flink, Trino, Spark) are used through SQL only.
All code is written by hand; Claude explains, reviews and helps debug.

## End goal: whale and anomaly radar

Watch the top 10-20 Binance pairs live and answer:

1. What's happening now: live price, volume, VWAP, 1-minute candles.
2. Is something unusual happening: whale trades, volume spikes, sharp moves -> alerts to ntfy.
3. Did it mean anything: store every trade, query history with Trino (e.g. price 5 min after a whale buy).

## Architecture

```
Binance WS ──> Collector (C#)
                  │  parse + validate, NO business logic
                  v
           [trades] topic   (raw typed trades, keyed by symbol)
                  │
   ┌──────────────┼──────────────────┬──────────────────┐
   v              v                  v                  v
Archiver      Candle builder     Anomaly detector    (future consumers)
   │              │                  │
   v              v                  v
Iceberg       [candles-1m] topic   [alerts] topic
(all trades)  + Iceberg table        │
                                     v
                                  Notifier ──> ntfy (phone)

Trino over Iceberg  ──>  history questions, backtests
Dashboard / market-terminal  <── candles + alerts topics

data.binance.vision ──> backfill job (Spark SQL or DuckDB) ──> Iceberg (history before the collector ran)
```

All Kafka parts run on Redpanda (Kafka-compatible). Iceberg tables live on MinIO (local S3).

### Design rules

- **Raw facts in, derived topics out.** The collector only parses, validates and drops garbage.
  It never filters by business rules (like "only trades over $X"); anything dropped there is gone forever.
- **`trades` is the source of truth.** Every consumer decides for itself what it cares about.
  A new idea later = a new consumer that can reread the whole history.
- **Key by symbol.** All trades for one pair land in the same partition, so they stay in order.
- **Derived topics** (`candles-1m`, `alerts`) are produced by consumers and can be consumed by others.

### Topics

| Topic | Producer | Contents | Key |
|---|---|---|---|
| `trades` | Collector | every trade: symbol, price, quantity, trade time, buyer-is-maker, trade id | symbol |
| `candles-1m` | Candle builder | 1-minute OHLCV per symbol | symbol |
| `alerts` | Anomaly detector | whale trade / volume spike / sharp move events | symbol |

### Components and what each one teaches

| Component | Does | Concepts |
|---|---|---|
| Collector | Binance websocket -> `trades` | producers, keys and partitions, reconnecting |
| Archiver | `trades` -> Iceberg | consumer groups, offsets, batching writes |
| Candle builder | `trades` -> `candles-1m` | time windows, event time vs arrival time, late trades |
| Anomaly detector | `trades` -> `alerts` | state between events (rolling baseline per symbol), later Flink |
| Notifier | `alerts` -> ntfy | at-least-once delivery, no duplicate alerts after a restart |
| Backfill | data.binance.vision -> Iceberg | batch processing with Spark |
| Trino | SQL over Iceberg | querying history at scale |

## Limits

- Disk budget: 100 GB. All data lives under `./data` (never /tmp, it's RAM on this PC).
- RAM: every container gets a hard memory limit; whole stack about 11-17 GB at peak.
- Redpanda retention: a few days. Older data lives in Iceberg.

## Stages

1. Collector: Binance trades -> `trades`, plus a throwaway consumer that just prints
2. Archiver: `trades` -> Iceberg on MinIO, queried with Trino
3. Candle builder: `trades` -> `candles-1m`
4. Anomaly detector + notifier: `alerts` -> ntfy
5. Backfill from data.binance.vision with Spark, and history questions ("what happens after a whale trade")
6. Front end: dashboard or market-terminal screens

## Stage 1 checklist

- [x] Create the .NET solution (`MarketRadar.slnx`, `src/MarketRadar.Collector`)
- [x] Run Redpanda in Docker Compose (single node, memory limit, data under ./data)
- [x] Create a `trades` topic and check it with `rpk`
- [ ] Connect to the Binance trade stream for one pair and print trades
- [ ] Parse each trade into a typed record
- [ ] Produce trades to Redpanda, keyed by symbol
- [ ] Consume them back with `rpk topic consume` to confirm
- [ ] Add more pairs (combined stream)
- [ ] Handle disconnects: reconnect with backoff, don't lose the producer

## Layout

```
MarketRadar.slnx
docker-compose.yml                 Redpanda (localhost:19092), Schema Registry (localhost:18081), topic init, Console UI (localhost:8080)
src/MarketRadar.Collector/         Worker Service: Binance websocket -> trades topic
  Program.cs                       Generic Host setup, registers the hosted services
  Worker.cs                        BackgroundService (template sample, to be replaced)
  appsettings.json                 config: logging, later Kafka and Binance settings
  Binance/BinanceCollector.cs
  Binance/Models/Trade.cs          one Binance trade (System.Text.Json)
  Collectors/ICollector.cs
src/MarketRadar.Candles/           Worker Service: trades topic -> candles-1m topic
src/MarketRadar.Contracts/         class library: shared models (Trade, later Candle, Alert)
tests/MarketRadar.Candles.Tests/   xUnit v3 + NSubstitute tests for the candle service (`dotnet test`)
tests/MarketRadar.Collector.Tests/ xUnit v3 + NSubstitute tests for the collector and Binance JSON parsing
global.json                        opts `dotnet test` into Microsoft.Testing.Platform (needed by xUnit v3)
data/                              Redpanda, MinIO, samples (git-ignored)
```

More projects (consumers) get added to the solution under `src/` as the stages go.
