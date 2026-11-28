
#!/usr/bin/env python3
"""
Kafka Consumer for Leaf Image Management System - Fixed Version
"""

import json
import logging
import os
import time
import signal
from datetime import datetime
from typing import Optional

from fastapi import FastAPI, HTTPException
from pymongo import MongoClient
from confluent_kafka import Consumer, KafkaError


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

app = FastAPI(title="Kafka Consumer API", version="1.0")

class KafkaImageConsumer:
    def __init__(self):
        # Kafka configuration
        self.kafka_config = {
            'bootstrap.servers': os.getenv('KAFKA_SERVER', 'kafka-service.leaf-image-management-system.svc.cluster.local:9092'),
            'group.id': 'assignment2-consumer-group',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,
            'session.timeout.ms': 10000,
        }
        
        # MongoDB configuration
        mongo_host = os.getenv('MONGODB_HOST', 'mongodb-consumer.leaf-image-management-system.svc.cluster.local')
        mongo_port = os.getenv('MONGODB_PORT', '27017')
        self.mongo_uri = f"mongodb://{mongo_host}:{mongo_port}"
        
        self.topics = ["potato", "tomato", "pepper"]
        self.consumer = None
        self.mongo_client = None
        self.db = None
        self.running = True
        
        # Connect immediately
        self.connect_mongo()
    
    def connect_mongo(self):
        """Connect to MongoDB"""
        try:
            client = MongoClient(self.mongo_uri, serverSelectionTimeoutMS=5000)
            client.server_info()  # Test connection
            self.db = client['imagedbplantconsumer']
            self.mongo_client = client
            logger.info(" Connected to MongoDB")
            return True
        except Exception as e:
            logger.error(f" MongoDB connection failed: {e}")
            return False
    
    def connect_kafka(self):
        """Connect to Kafka"""
        try:
            consumer = Consumer(self.kafka_config)
            consumer.subscribe(self.topics)
            self.consumer = consumer
            logger.info(f" Subscribed to Kafka topics: {self.topics}")
            return True
        except Exception as e:
            logger.error(f" Kafka connection failed: {e}")
            return False
    
    def consume_messages(self):
        """Consume messages from Kafka"""
        if not self.connect_kafka():
            return
            
        logger.info(" Starting to consume messages...")
        
        try:
            while self.running:
                msg = self.consumer.poll(1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error(f"Kafka error: {msg.error()}")
                    continue
                
                try:
                    plant = msg.topic()
                    data = json.loads(msg.value().decode('utf-8'))
                    
                    collection = self.db[f"imagecolplant{plant}"]
                    result = collection.update_one(
                        {"id": data["id"]},
                        {"$set": data},
                        upsert=True
                    )
                    
                    action = "Updated" if result.matched_count > 0 else "Inserted"
                    logger.info(f" {action} {plant} image {data['id']}")
                    
                    # Commit offset
                    self.consumer.commit(message=msg, asynchronous=False)
                    
                except Exception as e:
                    logger.error(f" Error processing message: {e}")
                    
        except Exception as e:
            logger.error(f" Fatal error in consumer: {e}")
        finally:
            if self.consumer:
                self.consumer.close()
            logger.info("Consumer stopped")
    
    def stop(self):
        """Stop the consumer"""
        self.running = False

# consumer instance
consumer = KafkaImageConsumer()

import threading
consumer_thread = threading.Thread(target=consumer.consume_messages, daemon=True)
consumer_thread.start()

# REST API Endpoints
@app.get("/")
async def root():
    return {
        "service": "Leaf Image Kafka Consumer",
        "status": "running",
        "timestamp": datetime.utcnow().isoformat()
    }

@app.get("/health")
async def health_check():
    """Health check endpoint"""
    try:
        # Check MongoDB
        if consumer.db is not None:
            try:
                consumer.db.command('ping')
                mongo_ok = True
            except Exception:
                mongo_ok = False
        else:
            mongo_ok = False
        
       
        kafka_ok = consumer.consumer is not None
        
        status = "healthy" if mongo_ok and kafka_ok else "degraded"
        
        return {
            "status": status,
            "timestamp": datetime.utcnow().isoformat(),
            "mongo_connected": mongo_ok,
            "kafka_connected": kafka_ok,
            "consumer_thread_alive": consumer_thread.is_alive()
        }
    except Exception as e:
        return {
            "status": "unhealthy",
            "error": str(e),
            "timestamp": datetime.utcnow().isoformat()
        }

@app.get("/image-plant/{plant_type}/total")
async def get_total(plant_type: str):
    if plant_type not in ["potato", "tomato", "pepper"]:
        raise HTTPException(400, "Invalid plant type")
    
    if consumer.db is None:
        raise HTTPException(503, "Database not connected")
    
    try:
        collection = consumer.db[f"imagecolplant{plant_type}"]
        count = collection.count_documents({})
        
        return {
            "plant_type": plant_type,
            "total_images": count,
            "timestamp": datetime.utcnow().isoformat()
        }
    except Exception as e:
        raise HTTPException(500, f"Error: {str(e)}")

@app.get("/image-plant/{plant_type}/{image_id}")
async def get_image(plant_type: str, image_id: int):
    if plant_type not in ["potato", "tomato", "pepper"]:
        raise HTTPException(400, "Invalid plant type")
    
    if consumer.db is None:
        raise HTTPException(503, "Database not connected")
    
    try:
        collection = consumer.db[f"imagecolplant{plant_type}"]
        image = collection.find_one({"id": image_id}, {"_id": 0})
        
        if not image:
            raise HTTPException(404, f"Image {image_id} not found")
        
        # Handle Binary data 
        if image.get("data"):
            if isinstance(image["data"], bytes):
                image["data"] = image["data"].hex()
           
        return image
    except Exception as e:
        import traceback
        logger.error(f"Error in get_image: {str(e)}\n{traceback.format_exc()}")
        raise HTTPException(500, f"Error: {str(e)}")


def keep_alive():
    """Keep the main thread running"""
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        consumer.stop()
        logger.info("Shutting down...")

if __name__ == "__main__":
    import uvicorn
    import threading
    
    keep_alive_thread = threading.Thread(target=keep_alive, daemon=True)
    keep_alive_thread.start()
    
    logger.info(" Starting Kafka Consumer API on port 8080")
    uvicorn.run(app, host="0.0.0.0", port=8080, log_level="info")
