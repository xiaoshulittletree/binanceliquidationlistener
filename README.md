# Binance Futures Liquidation Listener

This project provides a real-time listener for Binance futures liquidation events using WebSocket streams. It monitors both USD-M and COIN-M futures markets simultaneously and logs all liquidations to CSV files.

## Features

- 🔥 Real-time liquidation event monitoring for **both USD-M and COIN-M futures**
- 📡 Dual stream connections (fstream.binance.com & dstream.binance.com)
- 🔄 Automatic reconnection with exponential backoff for each stream
- 📊 CSV logging with date-based filenames (`liquidations_YYYY-MM-DD.csv`)
- 🕐 UTC-based file splitting (new file created at midnight UTC)
- 📝 Detailed liquidation data including market type, timestamps, symbols, and execution details
- 🛑 Graceful shutdown handling

## Files

- `binance_liquidation_listener.py` - Main liquidation listener script
- `test_connection.py` - Simple connection test script
- `requirements.txt` - Python dependencies

## Installation

1. Install the required dependencies:
```bash
pip install -r requirements.txt
```

## Usage

### Test Connection First

Before running the main listener, test your connection to both streams:

```bash
python test_connection.py
```

This will test:
- Basic WebSocket connection using a ticker stream
- USD-M futures liquidation stream
- COIN-M futures liquidation stream

### Run Liquidation Listener

Start monitoring for liquidation events:

```bash
python binance_liquidation_listener.py
```

The script will:
- Connect to **both** Binance USD-M and COIN-M futures WebSocket streams
- Listen for liquidation events on the `!forceOrder@arr` stream from both markets
- Log all liquidations to date-based CSV files
- Automatically reconnect if either connection drops
- Create a new CSV file each day at midnight UTC

### Stop the Listener

Press `Ctrl+C` to gracefully stop the listener.

## Output

### Console Logs

When liquidations are detected, you'll see concise log messages:

```
🔥 [USD-M] Liquidation logged: BTCUSDT SELL 0.001 @ 43250.50 -> liquidations_2025-10-15.csv
🔥 [COIN-M] Liquidation logged: BTCUSD_PERP BUY 100 @ 45000 -> liquidations_2025-10-15.csv
```

### CSV Files

Liquidations are logged to CSV files named `liquidations_YYYY-MM-DD.csv` (based on trade UTC date).

**CSV Columns:**
- `market_type` - USD-M or COIN-M
- `event_time` - Event timestamp (milliseconds)
- `trade_time` - Trade execution timestamp (milliseconds)
- `symbol` - Trading pair symbol
- `side` - BUY or SELL
- `order_type` - Order type (e.g., LIMIT, MARKET)
- `time_in_force` - Time in force (e.g., IOC)
- `quantity` - Original order quantity
- `price` - Order price
- `average_price` - Average execution price
- `order_status` - Order status (e.g., FILLED)
- `last_filled_quantity` - Last filled quantity
- `filled_accumulated_quantity` - Total filled quantity
- `last_filled_price` - Last fill price (if available)
- `commission` - Commission amount (if available)
- `commission_asset` - Commission currency (if available)

**Example CSV row:**
```csv
USD-M,1729000000000,1729000000000,BTCUSDT,SELL,LIMIT,IOC,0.001,0,43250.50,FILLED,0.001,0.001,43250.50,,
```

## Stream Details

### USD-M Futures
- **Stream**: `!forceOrder@arr`
- **Endpoint**: `wss://fstream.binance.com/ws/!forceOrder@arr`
- **Description**: Real-time liquidation events for all USD-M futures symbols (USDT-margined)

### COIN-M Futures
- **Stream**: `!forceOrder@arr`
- **Endpoint**: `wss://dstream.binance.com/ws/!forceOrder@arr`
- **Description**: Real-time liquidation events for all COIN-M futures symbols (coin-margined)

## Error Handling

The script includes:
- Independent automatic reconnection for each stream (USD-M and COIN-M)
- Exponential backoff for reconnection attempts (per stream)
- Graceful error handling and logging with market type labels
- Signal handling for clean shutdown (Ctrl+C)
- CSV file error handling with proper resource cleanup

## Requirements

- Python 3.7+
- `aiohttp` library (for async WebSocket connections)
- Internet connection to Binance

## Notes

- Liquidations may be infrequent during normal market conditions
- Each stream operates independently - if one fails, the other continues
- CSV files are created automatically with headers on first run
- New CSV file is created automatically at midnight UTC
- Timestamps in CSV are in milliseconds (Unix epoch)
- No API keys required for public liquidation streams
- CSV files append data without loading into memory (efficient for long-running sessions)
