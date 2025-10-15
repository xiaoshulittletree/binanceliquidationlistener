#!/usr/bin/env python3
"""
Binance Futures Liquidation Listener

This script connects to Binance's WebSocket streams for liquidation events
and logs real-time liquidation information to a CSV file using aiohttp.

Streams:
- USD-M Futures: fstream.binance.com/ws/!forceOrder@arr
- COIN-M Futures: dstream.binance.com/ws/!forceOrder@arr
"""

import asyncio
import json
import logging
import time
import random
import signal
import sys
import csv
import os
from datetime import datetime
import aiohttp
from aiohttp import ClientSession, WSMsgType, ClientConnectorError, WSServerHandshakeError

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

# Constants
RECONNECT_DELAY_MIN = 5
RECONNECT_DELAY_MAX = 15
CONNECT_TIMEOUT = 30
HEARTBEAT_INTERVAL = 30
RECEIVE_TIMEOUT = 60
CSV_PREFIX = "liquidations"

# Stream URLs
USDM_STREAM_URL = "wss://fstream.binance.com/ws/!forceOrder@arr"
COINM_STREAM_URL = "wss://dstream.binance.com/ws/!forceOrder@arr"

class BinanceLiquidationListener:
    def __init__(self, csv_prefix=CSV_PREFIX):
        self.session = None
        self.ws_usdm = None
        self.ws_coinm = None
        self.running = False
        self.reconnect_attempts_usdm = 0
        self.reconnect_attempts_coinm = 0
        self.max_reconnect_attempts = 10
        self.csv_prefix = csv_prefix
        self.csv_headers = [
            'market_type', 'event_time', 'trade_time', 'symbol', 'side', 'order_type', 
            'time_in_force', 'quantity', 'price', 'average_price', 
            'order_status', 'last_filled_quantity', 'filled_accumulated_quantity',
            'last_filled_price', 'commission', 'commission_asset'
        ]
        self.current_csv_date = None
        self.current_csv_file = None
    
    def _get_csv_filename(self, trade_timestamp_ms):
        """Generate CSV filename based on trade UTC date"""
        trade_date = datetime.utcfromtimestamp(trade_timestamp_ms / 1000).strftime('%Y-%m-%d')
        return f"{self.csv_prefix}_{trade_date}.csv"
    
    def _ensure_csv_file(self, csv_filename):
        """Ensure CSV file exists with headers"""
        file_exists = os.path.isfile(csv_filename)
        
        if not file_exists:
            try:
                with open(csv_filename, 'w', newline='') as csvfile:
                    writer = csv.DictWriter(csvfile, fieldnames=self.csv_headers)
                    writer.writeheader()
                logging.info(f"Created new CSV file: {csv_filename}")
            except Exception as e:
                logging.error(f"Error creating CSV file: {e}")
        
    async def initialize_session(self):
        """Initialize aiohttp session"""
        if self.session is None or self.session.closed:
            logging.info("Initializing aiohttp session...")
            connector = aiohttp.TCPConnector(ssl=False, limit=100)
            timeout = aiohttp.ClientTimeout(total=CONNECT_TIMEOUT)
            self.session = aiohttp.ClientSession(
                connector=connector, timeout=timeout
            )
            logging.info("aiohttp session initialized.")
        return self.session
    
    def log_liquidation_event(self, data, market_type):
        """Log liquidation event to CSV file"""
        try:
            trade_time_ms = data['o']['T']
            event_time_ms = data['E']
            
            # Get CSV filename based on trade date (UTC)
            csv_filename = self._get_csv_filename(trade_time_ms)
            
            # Check if we need to create a new file (new day or first run)
            if csv_filename != self.current_csv_file:
                self._ensure_csv_file(csv_filename)
                self.current_csv_file = csv_filename
            
            # Prepare row data
            row_data = {
                'market_type': market_type,
                'event_time': event_time_ms,
                'trade_time': trade_time_ms,
                'symbol': data['o']['s'],
                'side': data['o']['S'],
                'order_type': data['o']['o'],
                'time_in_force': data['o']['f'],
                'quantity': data['o']['q'],
                'price': data['o']['p'],
                'average_price': data['o']['ap'],
                'order_status': data['o']['X'],
                'last_filled_quantity': data['o']['l'],
                'filled_accumulated_quantity': data['o']['z'],
                'last_filled_price': data['o'].get('L', ''),
                'commission': data['o'].get('n', ''),
                'commission_asset': data['o'].get('N', '')
            }
            
            # Write to CSV
            with open(csv_filename, 'a', newline='') as csvfile:
                writer = csv.DictWriter(csvfile, fieldnames=self.csv_headers)
                writer.writerow(row_data)
            
            logging.info(f"🔥 [{market_type}] Liquidation logged: {data['o']['s']} {data['o']['S']} {data['o']['q']} @ {data['o']['ap']} -> {csv_filename}")
            
        except KeyError as e:
            logging.error(f"Missing key in liquidation data: {e}")
            logging.error(f"Raw data: {data}")
        except Exception as e:
            logging.error(f"Error logging liquidation event: {e}")
            logging.error(f"Raw data: {data}")
    
    async def handle_message(self, msg, market_type):
        """Handle incoming WebSocket messages"""
        try:
            if msg.type == WSMsgType.TEXT:
                data = json.loads(msg.data)
                
                # Check if this is a liquidation event
                if 'e' in data and data['e'] == 'forceOrder':
                    self.log_liquidation_event(data, market_type)
                else:
                    # Print other message types for debugging
                    logging.debug(f"Received message: {data}")
                    
            elif msg.type == WSMsgType.PING:
                logging.debug("Received PING, aiohttp will handle PONG automatically")
            elif msg.type == WSMsgType.PONG:
                logging.debug("Received PONG")
            elif msg.type == WSMsgType.ERROR:
                logging.error(f"WebSocket error: {self.ws.exception()}")
            elif msg.type == WSMsgType.CLOSE:
                logging.warning(f"WebSocket close frame: Code={msg.data}, Extra={msg.extra}")
            elif msg.type == WSMsgType.CLOSED:
                logging.warning("WebSocket connection closed unexpectedly by peer")
                
        except json.JSONDecodeError as e:
            logging.error(f"Error decoding JSON: {e}")
            logging.error(f"Raw message: {msg.data}")
        except Exception as e:
            logging.error(f"Error processing message: {e}", exc_info=True)
    
    async def connect_and_listen(self, stream_url, market_type):
        """Establish WebSocket connection and listen for messages"""
        ws_attr = 'ws_usdm' if market_type == 'USD-M' else 'ws_coinm'
        reconnect_attr = 'reconnect_attempts_usdm' if market_type == 'USD-M' else 'reconnect_attempts_coinm'
        
        try:
            logging.info(f"[{market_type}] Connecting to: {stream_url}")
            
            async with self.session.ws_connect(
                stream_url,
                heartbeat=HEARTBEAT_INTERVAL,
                receive_timeout=RECEIVE_TIMEOUT,
                ssl=False
            ) as ws:
                setattr(self, ws_attr, ws)
                logging.info(f"✅ [{market_type}] Connected to Binance WebSocket stream")
                logging.info(f"📡 [{market_type}] Listening for liquidation events...")
                
                # Reset reconnect attempts on successful connection
                setattr(self, reconnect_attr, 0)
                
                # Listen for messages
                async for msg in ws:
                    if not self.running:
                        break
                    await self.handle_message(msg, market_type)
                    
        except ClientConnectorError as e:
            logging.error(f"[{market_type}] Connection failed: {e}")
        except WSServerHandshakeError as e:
            logging.error(f"[{market_type}] WebSocket handshake failed: {e}")
        except Exception as e:
            logging.error(f"[{market_type}] Unexpected error in connection: {e}", exc_info=True)
        finally:
            if getattr(self, ws_attr):
                setattr(self, ws_attr, None)
    
    async def reconnect(self, stream_url, market_type):
        """Attempt to reconnect with exponential backoff"""
        if not self.running:
            return
            
        reconnect_attr = 'reconnect_attempts_usdm' if market_type == 'USD-M' else 'reconnect_attempts_coinm'
        reconnect_attempts = getattr(self, reconnect_attr)
        
        reconnect_attempts += 1
        setattr(self, reconnect_attr, reconnect_attempts)
        
        if reconnect_attempts > self.max_reconnect_attempts:
            logging.error(f"[{market_type}] Max reconnection attempts reached. Stopping this stream...")
            return
            
        delay = random.uniform(RECONNECT_DELAY_MIN, RECONNECT_DELAY_MAX)
        delay = min(delay * (2 ** (reconnect_attempts - 1)), 60)  # Cap at 60 seconds
        
        logging.info(f"[{market_type}] Reconnection attempt {reconnect_attempts}/{self.max_reconnect_attempts} in {delay:.2f} seconds...")
        await asyncio.sleep(delay)
        
        try:
            await self.connect_and_listen(stream_url, market_type)
        except Exception as e:
            logging.error(f"[{market_type}] Reconnection failed: {e}")
            if self.running:
                await self.reconnect(stream_url, market_type)
    
    async def stream_handler(self, stream_url, market_type):
        """Handle connection and reconnection for a single stream"""
        while self.running:
            try:
                await self.connect_and_listen(stream_url, market_type)
                
                if self.running:
                    await self.reconnect(stream_url, market_type)
                    
            except asyncio.CancelledError:
                logging.info(f"[{market_type}] Connection task cancelled.")
                break
    
    async def start(self):
        """Start the liquidation listener"""
        self.running = True
        logging.info("🚀 Starting Binance Liquidation Listener...")
        logging.info("This will monitor USD-M and COIN-M futures for liquidation events")
        logging.info(f"📊 Logging liquidations to: {self.csv_prefix}_YYYY-MM-DD.csv (based on trade UTC date)")
        print("Press Ctrl+C to stop\n")
        
        try:
            await self.initialize_session()
            
            # Create tasks for both streams
            usdm_task = asyncio.create_task(self.stream_handler(USDM_STREAM_URL, 'USD-M'))
            coinm_task = asyncio.create_task(self.stream_handler(COINM_STREAM_URL, 'COIN-M'))
            
            # Wait for both tasks
            await asyncio.gather(usdm_task, coinm_task, return_exceptions=True)
                    
        except Exception as e:
            logging.error(f"Unexpected error in start loop: {e}", exc_info=True)
        finally:
            await self.cleanup()
    
    async def cleanup(self):
        """Clean up resources"""
        logging.info("Cleaning up resources...")
        
        if self.ws_usdm and not self.ws_usdm.closed:
            await self.ws_usdm.close()
            self.ws_usdm = None
        
        if self.ws_coinm and not self.ws_coinm.closed:
            await self.ws_coinm.close()
            self.ws_coinm = None
            
        if self.session and not self.session.closed:
            await self.session.close()
            self.session = None
            
        logging.info("✅ Cleanup completed")
    
    def stop(self):
        """Stop the liquidation listener"""
        logging.info("⏹️  Stopping liquidation listener...")
        self.running = False

async def main():
    """Main function"""
    listener = BinanceLiquidationListener()
    
    # Set up signal handling
    def signal_handler(signum, frame):
        logging.info("🛑 Received interrupt signal. Shutting down...")
        listener.stop()
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        await listener.start()
    except KeyboardInterrupt:
        logging.info("⏹️  Stopping liquidation listener...")
        listener.stop()
    except Exception as e:
        logging.error(f"Unexpected error: {e}", exc_info=True)
        listener.stop()

if __name__ == "__main__":
    asyncio.run(main())
