#!/usr/bin/env python3
"""
AeroDispatch Event Firehose Producer
Generates high-volume mock events (1000+ events/sec) for order and rider location streams.

This simulator produces:
- OrderCreated events with geospatial coordinates and item details
- RiderLocationUpdate events with GPS pings and availability status
- FulfillmentAnomaly events for AI agent testing

Designed for load testing the matching engine with realistic quick-commerce patterns.
"""

import json
import time
import random
import uuid
import argparse
import threading
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional
from dataclasses import dataclass, asdict
from enum import Enum

from kafka import KafkaProducer
from faker import Faker
from geopy.distance import geodesic
import h3

# Initialize Faker for realistic data generation
fake = Faker()
Faker.seed(42)


class EventType(Enum):
    ORDER_CREATED = "OrderCreated"
    RIDER_LOCATION_UPDATE = "RiderLocationUpdate"
    FULFILLMENT_ANOMALY = "FulfillmentAnomaly"


@dataclass
class OrderEvent:
    """Represents an order creation event in the quick-commerce system."""
    event_id: str
    event_type: str
    timestamp: str
    order_id: str
    customer_id: str
    store_id: str
    items: List[Dict[str, Any]]
    total_value: float
    delivery_address: Dict[str, float]
    h3_index: str
    priority: str
    expected_delivery_minutes: int
    
    def to_json(self) -> str:
        return json.dumps(asdict(self))


@dataclass
class RiderLocationEvent:
    """Represents a rider GPS ping event."""
    event_id: str
    event_type: str
    timestamp: str
    rider_id: str
    latitude: float
    longitude: float
    speed_kmph: float
    heading_degrees: int
    availability_status: str
    current_order_id: Optional[str]
    h3_index: str
    battery_level: int
    
    def to_json(self) -> str:
        return json.dumps(asdict(self))


@dataclass
class FulfillmentAnomalyEvent:
    """Represents a fulfillment issue requiring AI resolution."""
    event_id: str
    event_type: str
    timestamp: str
    anomaly_id: str
    order_id: str
    rider_id: str
    store_id: str
    anomaly_type: str
    description: str
    affected_items: List[str]
    customer_impact: str
    suggested_actions: List[str]
    
    def to_json(self) -> str:
        return json.dumps(asdict(self))


class GeoSpatialGenerator:
    """Generates realistic geospatial coordinates for Bangalore metro area."""
    
    # Bangalore city center coordinates
    BANGALORE_CENTER = (12.9716, 77.5946)
    
    # Major tech hubs and residential areas in Bangalore
    HOTSPOTS = [
        (12.9352, 77.6245),   # Koramangala
        (12.9716, 77.6412),   # Indiranagar
        (12.9698, 77.7499),   # Whitefield
        (12.9341, 77.6270),   # BTM Layout
        (12.9141, 77.6411),   # JP Nagar
        (12.9762, 77.6033),   # MG Road
        (12.9897, 77.6482),   # RT Nagar
        (12.9279, 77.6271),   # HSR Layout
        (12.9081, 77.6476),   # Bannerghatta
        (12.9539, 77.6347),   # Richmond Town
    ]
    
    STORE_LOCATIONS = {
        "STORE_001": (12.9352, 77.6245),  # Koramangala
        "STORE_002": (12.9716, 77.6412),  # Indiranagar
    }
    
    @classmethod
    def generate_customer_location(cls, radius_km: float = 3.0) -> tuple:
        """Generate a random customer location within radius of a hotspot."""
        hotspot = random.choice(cls.HOTSPOTS)
        bearing = random.uniform(0, 360)
        distance = random.uniform(0.5, radius_km)
        
        destination = geodesic(kilometers=distance).destination(
            point=hotspot, 
            bearing=bearing
        )
        
        return (destination.latitude, destination.longitude)
    
    @classmethod
    def generate_rider_location(cls, store_id: str = None) -> tuple:
        """Generate rider location near a store or random hotspot."""
        if store_id and store_id in cls.STORE_LOCATIONS:
            base_loc = cls.STORE_LOCATIONS[store_id]
        else:
            base_loc = random.choice(cls.HOTSPOTS)
        
        # Riders typically within 2km of their assigned area
        bearing = random.uniform(0, 360)
        distance = random.uniform(0.1, 2.0)
        
        destination = geodesic(kilometers=distance).destination(
            point=base_loc,
            bearing=bearing
        )
        
        return (destination.latitude, destination.longitude)
    
    @classmethod
    def get_h3_index(cls, lat: float, lng: float, resolution: int = 9) -> str:
        """Convert lat/lng to H3 index for geospatial indexing."""
        return h3.geo_to_h3(lat, lng, resolution)
    
    @classmethod
    def get_nearby_h3_indices(cls, lat: float, lng: float, resolution: int = 9, k_ring: int = 1) -> List[str]:
        """Get H3 indices in k-ring neighborhood for spatial queries."""
        base_index = cls.get_h3_index(lat, lng, resolution)
        return list(h3.k_ring(base_index, k_ring))


class OrderGenerator:
    """Generates realistic order data for quick-commerce scenarios."""
    
    ITEM_CATALOG = [
        {"sku": "APPLE_001", "name": "Fresh Apples - 1kg", "price": 180, "category": "fruits"},
        {"sku": "BANANA_001", "name": "Premium Bananas - 1 dozen", "price": 60, "category": "fruits"},
        {"sku": "MILK_001", "name": "Amul Full Cream Milk - 1L", "price": 65, "category": "dairy"},
        {"sku": "BREAD_001", "name": "Harvest Gold White Bread", "price": 40, "category": "bakery"},
        {"sku": "EGGS_001", "name": "Farm Fresh Eggs - 6 pack", "price": 42, "category": "dairy"},
        {"sku": "COKE_001", "name": "Coca Cola - 750ml", "price": 40, "category": "beverages"},
        {"sku": "CHIPS_001", "name": "Lays Classic Chips", "price": 20, "category": "snacks"},
        {"sku": "RICE_001", "name": "Basmati Rice - 5kg", "price": 450, "category": "staples"},
        {"sku": "OIL_001", "name": "Sunflower Oil - 1L", "price": 120, "category": "staples"},
        {"sku": "SUGAR_001", "name": "White Sugar - 1kg", "price": 45, "category": "staples"},
    ]
    
    STORE_IDS = ["STORE_001", "STORE_002"]
    CUSTOMER_TIERS = ["platinum", "gold", "silver", "bronze"]
    
    @classmethod
    def generate_items(cls, min_items: int = 1, max_items: int = 8) -> List[Dict[str, Any]]:
        """Generate a random basket of items."""
        num_items = random.randint(min_items, max_items)
        items = []
        
        selected_skus = random.sample(
            [item["sku"] for item in cls.ITEM_CATALOG], 
            min(num_items, len(cls.ITEM_CATALOG))
        )
        
        for sku in selected_skus:
            item_template = next(i for i in cls.ITEM_CATALOG if i["sku"] == sku)
            quantity = random.randint(1, 3)
            
            items.append({
                "sku": sku,
                "name": item_template["name"],
                "price": item_template["price"],
                "quantity": quantity,
                "category": item_template["category"],
                "subtotal": item_template["price"] * quantity
            })
        
        return items
    
    @classmethod
    def generate_order(cls) -> OrderEvent:
        """Generate a complete order event."""
        items = cls.generate_items()
        total_value = sum(item["subtotal"] for item in items)
        
        lat, lng = GeoSpatialGenerator.generate_customer_location()
        h3_index = GeoSpatialGenerator.get_h3_index(lat, lng)
        
        # Priority based on order value and customer tier
        if total_value > 500:
            priority = "high"
        elif total_value > 200:
            priority = "medium"
        else:
            priority = "normal"
        
        return OrderEvent(
            event_id=str(uuid.uuid4()),
            event_type=EventType.ORDER_CREATED.value,
            timestamp=datetime.utcnow().isoformat() + "Z",
            order_id=f"ORD_{uuid.uuid4().hex[:12].upper()}",
            customer_id=f"CUST_{uuid.uuid4().hex[:8].upper()}",
            store_id=random.choice(cls.STORE_IDS),
            items=items,
            total_value=round(total_value, 2),
            delivery_address={"lat": lat, "lng": lng},
            h3_index=h3_index,
            priority=priority,
            expected_delivery_minutes=random.choice([10, 15, 20, 30])
        )


class RiderGenerator:
    """Generates realistic rider location and status updates."""
    
    AVAILABILITY_STATUSES = ["available", "busy", "offline", "break"]
    
    @classmethod
    def generate_rider_update(cls, rider_id: str = None) -> RiderLocationEvent:
        """Generate a rider location update event."""
        if rider_id is None:
            rider_id = f"RIDER_{uuid.uuid4().hex[:6].upper()}"
        
        lat, lng = GeoSpatialGenerator.generate_rider_location()
        h3_index = GeoSpatialGenerator.get_h3_index(lat, lng)
        
        # Speed varies based on status
        availability = random.choices(
            cls.AVAILABILITY_STATUSES,
            weights=[0.6, 0.3, 0.05, 0.05]  # Mostly available
        )[0]
        
        if availability == "busy":
            speed = random.uniform(25, 45)  # kmph when delivering
            current_order = f"ORD_{uuid.uuid4().hex[:12].upper()}"
        else:
            speed = random.uniform(0, 15)  # Slow or stationary
            current_order = None
        
        return RiderLocationEvent(
            event_id=str(uuid.uuid4()),
            event_type=EventType.RIDER_LOCATION_UPDATE.value,
            timestamp=datetime.utcnow().isoformat() + "Z",
            rider_id=rider_id,
            latitude=round(lat, 6),
            longitude=round(lng, 6),
            speed_kmph=round(speed, 1),
            heading_degrees=random.randint(0, 359),
            availability_status=availability,
            current_order_id=current_order,
            h3_index=h3_index,
            battery_level=random.randint(20, 100)
        )


class AnomalyGenerator:
    """Generates fulfillment anomaly events for AI agent testing."""
    
    ANOMALY_TYPES = [
        {
            "type": "ITEM_MISSING",
            "description": "Rider reports item unavailable at store",
            "impact": "partial_fulfillment",
            "actions": ["substitute_item", "partial_refund", "cancel_item"]
        },
        {
            "type": "ITEM_DAMAGED",
            "description": "Item damaged during pickup or transit",
            "impact": "quality_issue",
            "actions": ["replacement", "full_refund", "credit_note"]
        },
        {
            "type": "WRONG_ITEM_DELIVERED",
            "description": "Customer received incorrect item",
            "impact": "fulfillment_error",
            "actions": ["return_pickup", "refund", "send_correct_item"]
        },
        {
            "type": "CUSTOMER_UNAVAILABLE",
            "description": "Customer not reachable at delivery address",
            "impact": "delivery_failed",
            "actions": ["retry_delivery", "return_to_store", "safe_drop"]
        },
        {
            "type": "ADDRESS_MISMATCH",
            "description": "Delivery address doesn't match order location",
            "impact": "logistics_issue",
            "actions": ["verify_address", "reroute_rider", "contact_customer"]
        }
    ]
    
    @classmethod
    def generate_anomaly(cls, order_id: str = None, rider_id: str = None) -> FulfillmentAnomalyEvent:
        """Generate a fulfillment anomaly event."""
        anomaly_template = random.choice(cls.ANOMALY_TYPES)
        
        return FulfillmentAnomalyEvent(
            event_id=str(uuid.uuid4()),
            event_type=EventType.FULFILLMENT_ANOMALY.value,
            timestamp=datetime.utcnow().isoformat() + "Z",
            anomaly_id=f"ANOM_{uuid.uuid4().hex[:10].upper()}",
            order_id=order_id or f"ORD_{uuid.uuid4().hex[:12].upper()}",
            rider_id=rider_id or f"RIDER_{uuid.uuid4().hex[:6].upper()}",
            store_id=random.choice(["STORE_001", "STORE_002"]),
            anomaly_type=anomaly_template["type"],
            description=anomaly_template["description"],
            affected_items=[f"SKU_{uuid.uuid4().hex[:6].upper()}" for _ in range(random.randint(1, 3))],
            customer_impact=anomaly_template["impact"],
            suggested_actions=anomaly_template["actions"]
        )


class FirehoseProducer:
    """
    High-performance event producer that blasts events to Kafka topics.
    
    Features:
    - Configurable event rate (events/second)
    - Multi-threaded production for maximum throughput
    - Realistic event mix (orders vs rider updates)
    - Batch production for efficiency
    - Metrics tracking and logging
    """
    
    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        target_rate: int = 1000,
        batch_size: int = 100,
        compression: str = "lz4"
    ):
        self.bootstrap_servers = bootstrap_servers
        self.target_rate = target_rate
        self.batch_size = batch_size
        
        # Initialize Kafka producer with optimized settings
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: v.encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            batch_size=batch_size * 1024,  # bytes
            linger_ms=10,  # Wait up to 10ms to batch messages
            buffer_memory=33554432,  # 32MB buffer
            compression_type=compression,
            acks=1,  # Wait for leader acknowledgment
            retries=3,
            retry_backoff_ms=100,
            max_in_flight_requests_per_connection=5,
            request_timeout_ms=30000,
            delivery_timeout_ms=120000
        )
        
        # Topics
        self.order_topic = "order-created"
        self.rider_topic = "rider-location-update"
        self.anomaly_topic = "fulfillment-anomaly"
        
        # Metrics
        self.stats = {
            "orders_produced": 0,
            "rider_updates_produced": 0,
            "anomalies_produced": 0,
            "total_events": 0,
            "start_time": None,
            "errors": 0
        }
        
        self.running = False
        self.lock = threading.Lock()
    
    def _produce_event(self, topic: str, event: Any, key: str = None):
        """Produce a single event to Kafka with error handling."""
        try:
            future = self.producer.send(topic, value=event.to_json(), key=key)
            
            # Callback for success/failure
            def on_send_success(record_metadata):
                with self.lock:
                    self.stats["total_events"] += 1
                    if event.event_type == EventType.ORDER_CREATED.value:
                        self.stats["orders_produced"] += 1
                    elif event.event_type == EventType.RIDER_LOCATION_UPDATE.value:
                        self.stats["rider_updates_produced"] += 1
                    elif event.event_type == EventType.FULFILLMENT_ANOMALY.value:
                        self.stats["anomalies_produced"] += 1
            
            def on_send_error(excpn):
                with self.lock:
                    self.stats["errors"] += 1
                print(f"Error producing event: {excpn}")
            
            future.add_callback(on_send_success)
            future.add_errback(on_send_error)
            
        except Exception as e:
            with self.lock:
                self.stats["errors"] += 1
            print(f"Producer error: {e}")
    
    def _event_loop(self, duration_seconds: int):
        """Main event generation loop."""
        start_time = time.time()
        end_time = start_time + duration_seconds
        
        # Calculate sleep interval for target rate
        interval = 1.0 / self.target_rate if self.target_rate > 0 else 0
        
        # Track actual rate
        events_this_second = 0
        second_start = start_time
        
        print(f"Starting firehose: {self.target_rate} events/sec for {duration_seconds}s")
        print(f"Topics: {self.order_topic}, {self.rider_topic}, {self.anomaly_topic}")
        
        while self.running and time.time() < end_time:
            # Generate event based on realistic distribution
            # 40% orders, 55% rider updates, 5% anomalies
            rand = random.random()
            
            if rand < 0.40:
                event = OrderGenerator.generate_order()
                topic = self.order_topic
                key = event.order_id
            elif rand < 0.95:
                event = RiderGenerator.generate_rider_update()
                topic = self.rider_topic
                key = event.rider_id
            else:
                # Occasionally generate anomalies
                event = AnomalyGenerator.generate_anomaly()
                topic = self.anomaly_topic
                key = event.order_id
            
            # Produce event
            self._produce_event(topic, event, key)
            
            # Rate limiting
            if interval > 0:
                elapsed = time.time() - start_time
                expected_events = elapsed * self.target_rate
                actual_events = self.stats["total_events"]
                
                if actual_events >= expected_events:
                    time.sleep(interval * 0.8)  # Slight buffer
            
            # Log progress every second
            current_time = time.time()
            if current_time - second_start >= 1.0:
                events_this_second = self.stats["total_events"] - (
                    self.stats.get("last_logged_total", 0)
                )
                self.stats["last_logged_total"] = self.stats["total_events"]
                
                elapsed = current_time - start_time
                actual_rate = self.stats["total_events"] / elapsed if elapsed > 0 else 0
                
                print(f"[{elapsed:.1f}s] Rate: {events_this_second}/s (actual: {actual_rate:.1f}/s) | "
                      f"Orders: {self.stats['orders_produced']} | "
                      f"Riders: {self.stats['rider_updates_produced']} | "
                      f"Anomalies: {self.stats['anomalies_produced']} | "
                      f"Errors: {self.stats['errors']}")
                
                second_start = current_time
        
        # Flush remaining messages
        print("\nFlushing producer...")
        self.producer.flush(timeout=30)
    
    def start(self, duration_seconds: int = 60):
        """Start the firehose producer."""
        self.running = True
        self.stats["start_time"] = time.time()
        
        try:
            self._event_loop(duration_seconds)
        except KeyboardInterrupt:
            print("\nInterrupted by user")
        finally:
            self.stop()
    
    def stop(self):
        """Stop the producer and cleanup resources."""
        self.running = False
        
        if self.producer:
            print("Closing Kafka producer...")
            self.producer.close(timeout=10)
        
        # Print final stats
        total_time = time.time() - self.stats["start_time"] if self.stats["start_time"] else 0
        print("\n" + "="*60)
        print("FIREHOSE PRODUCER - FINAL STATISTICS")
        print("="*60)
        print(f"Total Duration: {total_time:.2f} seconds")
        print(f"Total Events Produced: {self.stats['total_events']}")
        print(f"  - Orders: {self.stats['orders_produced']} ({self.stats['orders_produced']/max(total_time,1)*1:.1f}/s)")
        print(f"  - Rider Updates: {self.stats['rider_updates_produced']} ({self.stats['rider_updates_produced']/max(total_time,1)*1:.1f}/s)")
        print(f"  - Anomalies: {self.stats['anomalies_produced']} ({self.stats['anomalies_produced']/max(total_time,1)*2:.1f}/s)")
        print(f"Errors: {self.stats['errors']}")
        if total_time > 0:
            print(f"Average Throughput: {self.stats['total_events']/total_time:.2f} events/second")
        print("="*60)


def main():
    parser = argparse.ArgumentParser(
        description="AeroDispatch Event Firehose Producer",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    
    parser.add_argument(
        "--rate", "-r",
        type=int,
        default=1000,
        help="Target events per second"
    )
    
    parser.add_argument(
        "--duration", "-d",
        type=int,
        default=60,
        help="Duration in seconds"
    )
    
    parser.add_argument(
        "--bootstrap", "-b",
        type=str,
        default="localhost:9092",
        help="Kafka bootstrap servers"
    )
    
    parser.add_argument(
        "--batch-size",
        type=int,
        default=100,
        help="Batch size for Kafka producer"
    )
    
    args = parser.parse_args()
    
    print("="*60)
    print("AERODISPATCH EVENT FIREHOSE PRODUCER")
    print("="*60)
    print(f"Configuration:")
    print(f"  Target Rate: {args.rate} events/second")
    print(f"  Duration: {args.duration} seconds")
    print(f"  Kafka Bootstrap: {args.bootstrap}")
    print(f"  Batch Size: {args.batch_size}")
    print("="*60)
    
    # Create and start producer
    producer = FirehoseProducer(
        bootstrap_servers=args.bootstrap,
        target_rate=args.rate,
        batch_size=args.batch_size
    )
    
    producer.start(duration_seconds=args.duration)


if __name__ == "__main__":
    main()
