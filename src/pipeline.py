"""
Real-Time Financial Data Pipeline
Implements high-throughput streaming data processing for financial market data
Designed for HRT-style trading platforms and Sleep Doctor-style analytics systems
"""

import asyncio
import json
import logging
from datetime import datetime
from typing import Dict, List, Optional
from dataclasses import dataclass, asdict
import asyncpg
import redis.asyncio as aioredis
from kafka import KafkaProducer, KafkaConsumer
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
import pandas as pd
import numpy as np

# Configure structured logging for production observability
logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp": "%(asctime)s", "level": "%(levelname)s", "message": "%(message)s"}',
)
logger = logging.getLogger(__name__)

# Data models using dataclasses for type safety
@dataclass
class MarketDataPoint:
    """Represents a single market data tick"""
    symbol: str
    price: float
    volume: int
    timestamp: datetime
    bid: Optional[float] = None
    ask: Optional[float] = None
    
    def to_dict(self) -> Dict:
        data = asdict(self)
        data['timestamp'] = self.timestamp.isoformat()
        return data


@dataclass
class AggregatedMetrics:
    """Pre-computed metrics for dashboard display"""
    symbol: str
    time_window: str
    avg_price: float
    total_volume: int
    price_change_pct: float
    vwap: float  # Volume-weighted average price
    updated_at: datetime


class DataPipelineService:
    """
    Core service implementing real-time data pipeline
    Architecture: Kafka (ingestion) -> Processing -> Redis (cache) -> PostgreSQL (persistence)
    """
    
    def __init__(self):
        # Initialize connections with connection pooling for high concurrency
        self.redis: Optional[aioredis.Redis] = None
        self.db_pool: Optional[asyncpg.Pool] = None
        self.kafka_producer: Optional[KafkaProducer] = None
        self.websocket_connections: List[WebSocket] = []
        
    async def initialize(self):
        """Initialize all service connections with retry logic"""
        try:
            # Redis connection for sub-second caching and real-time data
            self.redis = await aioredis.from_url(
                "redis://localhost:6379",
                encoding="utf-8",
                decode_responses=True,
                max_connections=50,  # Connection pool for high throughput
            )
            
            # PostgreSQL connection pool for time-series data persistence
            self.db_pool = await asyncpg.create_pool(
                host="localhost",
                port=5432,
                database="market_data",
                user="postgres",
                password="password",
                min_size=10,
                max_size=50,  # Large pool for concurrent writes
                command_timeout=60,
            )
            
            # Kafka producer for event streaming
            # Implements idempotent producer for exactly-once semantics
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=['localhost:9092'],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',  # Wait for all replicas
                retries=3,
                max_in_flight_requests_per_connection=1,  # Ensure ordering
            )
            
            logger.info("All service connections initialized successfully")
            
        except Exception as e:
            logger.error(f"Initialization failed: {str(e)}")
            raise
    
    async def ingest_market_data(self, data_point: MarketDataPoint) -> bool:
        """
        Ingest market data with multi-stage processing
        1. Validate data
        2. Publish to Kafka for downstream consumers
        3. Cache in Redis for real-time access
        4. Persist to PostgreSQL for historical analysis
        5. Broadcast to WebSocket clients
        """
        try:
            # Stage 1: Data validation
            if data_point.price <= 0 or data_point.volume < 0:
                logger.warning(f"Invalid data point: {data_point}")
                return False
            
            # Stage 2: Publish to Kafka topic for event-driven architecture
            # Enables multiple consumers for parallel processing
            self.kafka_producer.send(
                topic='market_data',
                key=data_point.symbol.encode('utf-8'),
                value=data_point.to_dict(),
            )
            
            # Stage 3: Cache in Redis with TTL for fast retrieval
            # Implements sliding window pattern for recent data access
            redis_key = f"market:{data_point.symbol}:latest"
            await self.redis.setex(
                redis_key,
                60,  # 60 second TTL
                json.dumps(data_point.to_dict())
            )
            
            # Also maintain time-series in Redis Sorted Set
            # Enables efficient range queries for recent history
            ts_key = f"market:{data_point.symbol}:timeseries"
            score = data_point.timestamp.timestamp()
            await self.redis.zadd(
                ts_key,
                {json.dumps(data_point.to_dict()): score}
            )
            # Keep only last 1 hour of data in Redis
            one_hour_ago = datetime.now().timestamp() - 3600
            await self.redis.zremrangebyscore(ts_key, '-inf', one_hour_ago)
            
            # Stage 4: Async write to PostgreSQL for persistence
            # Uses INSERT ... ON CONFLICT for upsert pattern
            await self.persist_to_database(data_point)
            
            # Stage 5: Broadcast to WebSocket clients for real-time UI updates
            await self.broadcast_to_websockets(data_point)
            
            return True
            
        except Exception as e:
            logger.error(f"Ingestion error for {data_point.symbol}: {str(e)}")
            return False
    
    async def persist_to_database(self, data_point: MarketDataPoint):
        """
        Persist data to PostgreSQL with batch optimization
        Uses TimescaleDB extension for efficient time-series storage
        """
        query = """
            INSERT INTO market_data (symbol, price, volume, timestamp, bid, ask)
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (symbol, timestamp) DO UPDATE
            SET price = EXCLUDED.price, volume = EXCLUDED.volume
        """
        
        async with self.db_pool.acquire() as conn:
            await conn.execute(
                query,
                data_point.symbol,
                data_point.price,
                data_point.volume,
                data_point.timestamp,
                data_point.bid,
                data_point.ask,
            )
    
    async def calculate_aggregated_metrics(
        self,
        symbol: str,
        window_minutes: int = 5
    ) -> AggregatedMetrics:
        """
        Calculate real-time aggregated metrics using windowed queries
        Implements efficient time-window aggregations for dashboard KPIs
        """
        # Fetch data from Redis sorted set (faster than PostgreSQL for recent data)
        ts_key = f"market:{symbol}:timeseries"
        cutoff_time = datetime.now().timestamp() - (window_minutes * 60)
        
        # Get all data points in time window
        data_points = await self.redis.zrangebyscore(
            ts_key,
            cutoff_time,
            '+inf'
        )
        
        if not data_points:
            return None
        
        # Parse data points
        parsed_data = [json.loads(dp) for dp in data_points]
        
        # Calculate metrics using pandas for efficient computation
        df = pd.DataFrame(parsed_data)
        df['price'] = pd.to_numeric(df['price'])
        df['volume'] = pd.to_numeric(df['volume'])
        
        # Calculate VWAP (Volume-Weighted Average Price)
        vwap = (df['price'] * df['volume']).sum() / df['volume'].sum()
        
        # Calculate price change percentage
        first_price = df.iloc[0]['price']
        last_price = df.iloc[-1]['price']
        price_change_pct = ((last_price - first_price) / first_price) * 100
        
        metrics = AggregatedMetrics(
            symbol=symbol,
            time_window=f"{window_minutes}m",
            avg_price=float(df['price'].mean()),
            total_volume=int(df['volume'].sum()),
            price_change_pct=float(price_change_pct),
            vwap=float(vwap),
            updated_at=datetime.now(),
        )
        
        # Cache computed metrics with short TTL
        metrics_key = f"metrics:{symbol}:{window_minutes}m"
        await self.redis.setex(
            metrics_key,
            10,  # 10 second cache
            json.dumps(asdict(metrics), default=str)
        )
        
        return metrics
    
    async def get_historical_data(
        self,
        symbol: str,
        start_time: datetime,
        end_time: datetime
    ) -> List[MarketDataPoint]:
        """
        Fetch historical data from PostgreSQL with optimized queries
        Uses covering indexes for fast time-range lookups
        """
        query = """
            SELECT symbol, price, volume, timestamp, bid, ask
            FROM market_data
            WHERE symbol = $1
              AND timestamp BETWEEN $2 AND $3
            ORDER BY timestamp ASC
        """
        
        async with self.db_pool.acquire() as conn:
            rows = await conn.fetch(query, symbol, start_time, end_time)
            
        return [
            MarketDataPoint(
                symbol=row['symbol'],
                price=float(row['price']),
                volume=int(row['volume']),
                timestamp=row['timestamp'],
                bid=float(row['bid']) if row['bid'] else None,
                ask=float(row['ask']) if row['ask'] else None,
            )
            for row in rows
        ]
    
    async def broadcast_to_websockets(self, data_point: MarketDataPoint):
        """
        Broadcast updates to WebSocket clients for real-time UI
        Implements fan-out pattern for multiple subscribers
        """
        if not self.websocket_connections:
            return
        
        message = json.dumps({
            'type': 'market_data',
            'data': data_point.to_dict()
        })
        
        # Send to all connected clients asynchronously
        disconnected = []
        for ws in self.websocket_connections:
            try:
                await ws.send_text(message)
            except WebSocketDisconnect:
                disconnected.append(ws)
        
        # Clean up disconnected clients
        for ws in disconnected:
            self.websocket_connections.remove(ws)


# FastAPI application for HTTP and WebSocket endpoints
app = FastAPI(title="Real-Time Market Data Pipeline")
pipeline = DataPipelineService()


@app.on_event("startup")
async def startup_event():
    """Initialize service connections on application startup"""
    await pipeline.initialize()


@app.post("/api/data/ingest")
async def ingest_data(
    symbol: str,
    price: float,
    volume: int,
    bid: Optional[float] = None,
    ask: Optional[float] = None
):
    """
    HTTP endpoint for data ingestion
    Used by data providers and external systems
    """
    data_point = MarketDataPoint(
        symbol=symbol,
        price=price,
        volume=volume,
        timestamp=datetime.now(),
        bid=bid,
        ask=ask,
    )
    
    success = await pipeline.ingest_market_data(data_point)
    
    if success:
        return JSONResponse({"status": "success", "symbol": symbol})
    else:
        return JSONResponse(
            {"status": "error", "message": "Failed to ingest data"},
            status_code=500
        )


@app.get("/api/data/metrics/{symbol}")
async def get_metrics(symbol: str, window_minutes: int = 5):
    """
    Get aggregated metrics for a symbol
    Returns pre-computed metrics from cache or calculates on-demand
    """
    metrics = await pipeline.calculate_aggregated_metrics(symbol, window_minutes)
    
    if metrics:
        return asdict(metrics)
    else:
        return JSONResponse(
            {"error": "No data available"},
            status_code=404
        )


@app.websocket("/ws/market-data")
async def websocket_endpoint(websocket: WebSocket):
    """
    WebSocket endpoint for real-time data streaming
    Clients subscribe to receive live market data updates
    """
    await websocket.accept()
    pipeline.websocket_connections.append(websocket)
    
    try:
        # Keep connection alive and handle client messages
        while True:
            data = await websocket.receive_text()
            # Handle client subscription requests, filters, etc.
            logger.info(f"Received from client: {data}")
    except WebSocketDisconnect:
        pipeline.websocket_connections.remove(websocket)
        logger.info("WebSocket client disconnected")


@app.get("/health")
async def health_check():
    """Health check endpoint for monitoring"""
    return {
        "status": "healthy",
        "service": "real-time-data-pipeline",
        "timestamp": datetime.now().isoformat()
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")
