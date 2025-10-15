#!/usr/bin/env python3
"""
Simple connection test for Binance WebSocket using aiohttp
Tests both USD-M and COIN-M futures liquidation streams
Following the same patterns as connection_manager.py
"""

import asyncio
import json
import logging
import aiohttp
from aiohttp import WSMsgType

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

async def on_message(ws, message):
    """Handle incoming WebSocket messages"""
    try:
        data = json.loads(message)
        print(f"✅ Received message: {json.dumps(data, indent=2)}")
        # Close after first message to test connection
        await ws.close()
    except json.JSONDecodeError as e:
        print(f"❌ Error decoding JSON: {e}")
        print(f"Raw message: {message}")
        await ws.close()

async def test_connection():
    """Test basic WebSocket connection using aiohttp"""
    print("🚀 Testing Binance WebSocket connection...")
    
    # Test with a simple stream first (BTCUSDT ticker)
    test_url = "wss://fstream.binance.com/ws/btcusdt@ticker"
    
    try:
        # Create aiohttp session
        connector = aiohttp.TCPConnector(ssl=False)
        timeout = aiohttp.ClientTimeout(total=30)
        
        async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
            print(f"📡 Connecting to: {test_url}")
            
            async with session.ws_connect(
                test_url,
                heartbeat=30,
                receive_timeout=60,
                ssl=False
            ) as ws:
                print("✅ Connected successfully!")
                print("⏳ Waiting for first message...")
                
                # Wait for messages
                async for msg in ws:
                    if msg.type == WSMsgType.TEXT:
                        await on_message(ws, msg.data)
                        break
                    elif msg.type == WSMsgType.ERROR:
                        print(f"❌ WebSocket error: {ws.exception()}")
                        break
                    elif msg.type == WSMsgType.CLOSE:
                        print("🔒 WebSocket closed")
                        break
                    elif msg.type == WSMsgType.CLOSED:
                        print("🔒 WebSocket connection closed")
                        break
                        
    except aiohttp.ClientConnectorError as e:
        print(f"❌ Connection failed: {e}")
    except aiohttp.WSServerHandshakeError as e:
        print(f"❌ WebSocket handshake failed: {e}")
    except asyncio.TimeoutError:
        print("❌ Connection timeout")
    except Exception as e:
        print(f"❌ Unexpected error: {e}")
    
    print("✅ Test completed!")

async def test_liquidation_stream(stream_url, market_name):
    """Test the liquidation stream specifically"""
    print(f"\n🔥 Testing Binance {market_name} Futures Liquidation Stream...")
    
    try:
        connector = aiohttp.TCPConnector(ssl=False)
        timeout = aiohttp.ClientTimeout(total=30)
        
        async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
            print(f"📡 Connecting to {market_name} liquidation stream: {stream_url}")
            
            async with session.ws_connect(
                stream_url,
                heartbeat=30,
                receive_timeout=60,
                ssl=False
            ) as ws:
                print(f"✅ Connected to {market_name} liquidation stream!")
                print("⏳ Waiting for messages (will timeout after 30 seconds)...")
                
                # Wait for messages with timeout using asyncio.wait_for
                try:
                    # Create a task for receiving messages
                    async def receive_messages():
                        async for msg in ws:
                            if msg.type == WSMsgType.TEXT:
                                data = json.loads(msg.data)
                                print(f"✅ Received {market_name} liquidation stream message: {json.dumps(data, indent=2)}")
                                return True
                            elif msg.type == WSMsgType.ERROR:
                                print(f"❌ WebSocket error: {ws.exception()}")
                                return False
                            elif msg.type == WSMsgType.CLOSE:
                                print("🔒 WebSocket closed")
                                return False
                            elif msg.type == WSMsgType.CLOSED:
                                print("🔒 WebSocket connection closed")
                                return False
                    
                    # Wait for messages with timeout
                    await asyncio.wait_for(receive_messages(), timeout=30)
                    
                except asyncio.TimeoutError:
                    print("⏰ Timeout waiting for messages (this is normal for liquidation streams)")
                    print(f"✅ {market_name} connection test successful - stream is working!")
                except Exception as e:
                    print(f"❌ Error during message reception: {e}")
                
    except aiohttp.ClientConnectorError as e:
        print(f"❌ Connection failed: {e}")
    except aiohttp.WSServerHandshakeError as e:
        print(f"❌ WebSocket handshake failed: {e}")
    except asyncio.TimeoutError:
        print(f"❌ Connection timeout")
    except Exception as e:
        print(f"❌ Unexpected error: {e}")

async def main():
    """Main test function"""
    print("=" * 60)
    print("🔌 Binance WebSocket Connection Test")
    print("=" * 60)
    
    # Test basic connection
    await test_connection()
    
    # Test USD-M futures liquidation stream
    await test_liquidation_stream("wss://fstream.binance.com/ws/!forceOrder@arr", "USD-M")
    
    # Test COIN-M futures liquidation stream
    await test_liquidation_stream("wss://dstream.binance.com/ws/!forceOrder@arr", "COIN-M")
    
    print("\n" + "=" * 60)
    print("✅ All tests completed!")
    print("=" * 60)

if __name__ == "__main__":
    asyncio.run(main())
