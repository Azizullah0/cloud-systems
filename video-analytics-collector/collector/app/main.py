from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import List, Optional
from pymongo import MongoClient
import httpx
import datetime
import os
import base64

class Person(BaseModel):
    age: str
    gender: str

class KnownPerson(BaseModel):
    name: str

class Frame(BaseModel):
    timestamp: str
    image: str
    section: int
    event: str
    frame_uuid: str
    destination: Optional[str] = None
    extra_info: Optional[str] = None

    class Config:
        fields = {
            'extra_info': 'extra-info'
        }
        allow_population_by_field_name = True

# Your service URLs
IMAGE_ANALYSIS_URL = "http://image-analysis/frame"
FACE_RECOGNITION_URL = "http://face-recognition/frame" 
SECTION_URL = "http://section/persons"
ALERT_URL = "http://alert/alerts"

app = FastAPI()

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


client = None
frames_collection = None

try:
    mongodb_url = os.getenv("MONGODB_URL", "mongodb://mongo:27017")
    client = MongoClient(mongodb_url)
    db = client[os.getenv("MONGODB_DB", "collector_db")]
    frames_collection = db[os.getenv("MONGODB_COLLECTION", "frames")]
    print(" Connected to MongoDB successfully")
except Exception as e:
    print(f" Failed to connect to MongoDB: {e}")
    # Continue without MongoDB for testing

def validate_base64_image(image_data: str) -> bool:
    """Validate if the image data is proper base64"""
    try:
        # Add padding if needed
        padding = 4 - len(image_data) % 4
        if padding != 4:
            image_data += "=" * padding
        base64.b64decode(image_data)
        return True
    except Exception:
        return False

async def process_frame(frame: Frame):
    """Process frame through image analysis and face recognition"""
    results = {}
    
    if not validate_base64_image(frame.image):
        print(" Warning: Invalid base64 image data received")
    
    # Prepare frame data for services
    frame_data = frame.dict()
    
    if frame_data.get('destination') is None:
        frame_data.pop('destination', None)
    
    print(f" Processing frame - Section: {frame.section}, Event: {frame.event}")

    # Process Image Analysis
    async with httpx.AsyncClient(timeout=30.0) as client:
        try:
            print(f" Sending to Image Analysis: {IMAGE_ANALYSIS_URL}")
            
            image_analysis_response = await client.post(
                IMAGE_ANALYSIS_URL,
                json=frame_data,
                headers={'Content-Type': 'application/json'}
            )
            
            print(f" Image Analysis response: {image_analysis_response.status_code}")
            
            if image_analysis_response.status_code == 200:
                analysis_result = image_analysis_response.json()
                results["image_analysis"] = analysis_result
                print(f" Image Analysis result: {analysis_result}")
                
                # Send to Section service if persons detected
                if analysis_result.get("persons"):
                    print(f" Sending to Section service: {SECTION_URL}")
                    section_response = await client.post(SECTION_URL, json=analysis_result)
                    print(f" Section service response: {section_response.status_code}")
            else:
                results["image_analysis"] = {
                    "error": f"Status {image_analysis_response.status_code}",
                    "detail": image_analysis_response.text
                }
                print(f" Image Analysis error: {image_analysis_response.text}")

        except httpx.RequestError as e:
            error_msg = f" Image Analysis request error: {e}"
            print(error_msg)
            results["image_analysis"] = {"error": error_msg}

    # Process Face Recognition
    async with httpx.AsyncClient(timeout=30.0) as client:
        try:
            print(f" Sending to Face Recognition: {FACE_RECOGNITION_URL}")
            
            face_recognition_response = await client.post(
                FACE_RECOGNITION_URL,
                json=frame_data
            )
            
            print(f" Face Recognition response: {face_recognition_response.status_code}")
            
            if face_recognition_response.status_code == 200:
                face_result = face_recognition_response.json()
                results["face_recognition"] = face_result
                print(f" Face Recognition result: {face_result}")
                
                # Send to Alert service if known persons detected
                if face_result.get("known-persons"):
                    print(f" Sending to Alert service: {ALERT_URL}")
                    alert_response = await client.post(ALERT_URL, json=face_result)
                    print(f" Alert service response: {alert_response.status_code}")
                    
            elif face_recognition_response.status_code == 204:
                results["face_recognition"] = {"message": "No known persons detected"}
                print(" No known persons detected in Face Recognition")
            else:
                results["face_recognition"] = {
                    "error": f"Status {face_recognition_response.status_code}",
                    "detail": face_recognition_response.text
                }
                print(f" Face Recognition error: {face_recognition_response.text}")

        except httpx.RequestError as e:
            error_msg = f" Face Recognition request error: {e}"
            print(error_msg)
            results["face_recognition"] = {"error": error_msg}

    return results

@app.post("/frame")
async def receive_frame(frame: Frame):
    try:
        print(f"🎬 Received frame: section={frame.section}, event={frame.event}, uuid={frame.frame_uuid}")
        
        # Store frame in MongoDB if connected
        if frames_collection is not None:
            try:
                frame_dict = frame.dict()
                frame_dict["received_at"] = datetime.datetime.utcnow().isoformat()
                frames_collection.insert_one(frame_dict)
                print(" Frame stored in MongoDB")
            except Exception as e:
                print(f" MongoDB storage failed: {e}")

        # Process frame through services
        result = await process_frame(frame)
        
        # If destination is provided, forward result
        if frame.destination:
            async with httpx.AsyncClient() as client:
                try:
                    await client.post(frame.destination, json=result)
                    return {"status": "Frame processed and forwarded to destination"}
                except Exception as e:
                    return {"status": f"Frame processed but forwarding failed: {str(e)}"}
        
        return result

    except Exception as e:
        print(f" Error processing frame: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/readinessProbe")
async def readiness_probe():
    """Readiness probe - check if service is ready to receive traffic"""
    try:
        # Check MongoDB connection for readiness
        if client:
            client.admin.command('ismaster')
            return {"status": "ready", "database": "connected"}
        else:
            return {"status": "ready", "database": "not_connected"}
    except Exception as e:
        print(f"💥 Readiness probe failed: {e}")
        raise HTTPException(status_code=503, detail="Service not ready")

@app.get("/livenessProbe") 
async def liveness_probe():
    """Liveness probe - check if service is still alive"""
    return {"status": "alive"}

@app.get("/healthz")
async def health_check():
    """Legacy health check endpoint"""
    return await readiness_probe()

@app.get("/probe")
async def probe():
    return {"status": "ok"}

@app.get("/test-services")
async def test_services():
    """Test connectivity to all services"""
    services = {
        "image_analysis": "http://image-analysis/readinessProbe",
        "face_recognition": "http://face-recognition/readinessProbe", 
        "section": "http://section/readinessProbe",
        "alert": "http://alert/readinessProbe"
    }
    
    results = {}
    async with httpx.AsyncClient() as client:
        for name, url in services.items():
            try:
                response = await client.get(url, timeout=10.0)
                results[name] = {
                    "status": "reachable",
                    "code": response.status_code
                }
                print(f" {name}: {response.status_code}")
            except Exception as e:
                results[name] = {
                    "status": "unreachable", 
                    "error": str(e)
                }
                print(f" {name}: {e}")
    
    return results

@app.get("/test")
async def test_endpoint():
    return {
        "message": "Collector service is running",
        "timestamp": datetime.datetime.utcnow().isoformat(),
        "services": {
            "image_analysis": IMAGE_ANALYSIS_URL,
            "face_recognition": FACE_RECOGNITION_URL,
            "section": SECTION_URL,
            "alert": ALERT_URL
        }
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)