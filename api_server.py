#!/usr/bin/env python3

"""
FastAPI Server for Document Processing Pipeline

UPDATED FEATURES:
1. User-based data fetching for Usage API (/files/user-files)
2. Unique request_id generation for each OCR request (/process/file)
3. FIXED: Extract and store request_id from OCR result
4. ?? NEW: Document Types and Schemas management endpoints
5. ? REMOVED: document_type parameter from file processing endpoints
6. ?? NEW: Document type/schema lookup from database
7. ?? NEW: File storage (local/S3) with timestamped filenames
8. ?? NEW: file_path column support in database
"""

import asyncio
import json
import logging
import tempfile
import time
import secrets
import base64
import shutil
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Any
import uuid
import os
import boto3
from botocore.exceptions import ClientError
from fastapi import FastAPI, HTTPException, UploadFile, File, BackgroundTasks, Depends, Query, Form
from fastapi.responses import JSONResponse, FileResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from pydantic import BaseModel, Field, EmailStr
import uvicorn
import psycopg2
from psycopg2.extras import RealDictCursor

from document_pipeline import DocumentProcessor, ConfigManager, FileTracker, ProcessingStatus, FileRecord
from ocr_processor import DeepSeekOCRProcessor

# Import authentication modules
from auth import (
    AuthManager, UserSignUpRequest, UserSignInRequest,
    ForgotPasswordRequest, ResetPasswordRequest, AuthResponse
)

from email_service import EmailService

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Global authentication manager
auth_manager: Optional[AuthManager] = None
email_service: Optional[EmailService] = None

# ============================================================================
# HELPER FUNCTIONS FOR NEW FEATURES
# ============================================================================

def generate_unique_request_id() -> str:
    """
    Generate a unique random alphanumeric request ID
    Format: 22 characters (URL-safe base64 encoded)
    Example: vdnk3K0tYnnFu7XVd4HRKQ
    """
    # Generate 16 random bytes and encode to base64 (URL-safe)
    random_bytes = secrets.token_bytes(16)
    request_id = base64.urlsafe_b64encode(random_bytes).decode('utf-8').rstrip('=')
    return request_id

def generate_timestamped_filename(original_filename: str) -> str:
    """
    ?? NEW: Generate filename with timestamp
    
    Args:
        original_filename: Original file name (e.g., invoice.pdf)
    
    Returns:
        Filename with timestamp (e.g., invoice_143052.pdf)
    """
    path = Path(original_filename)
    stem = path.stem
    extension = path.suffix
    timestamp = datetime.now().strftime('%H%M%S')
    return f"{stem}_{timestamp}{extension}"

# ============================================================================
# ?? STORAGE MANAGER CLASS
# ============================================================================
class StorageManager:
    """
    ?? NEW: Storage manager for handling local and S3 file storage
    """
    
    def __init__(self, config_manager: ConfigManager):
        self.config = config_manager
        self.storage_type = config_manager.get('storage.storage_type', 'local')
        
        # Local storage configuration
        self.local_base_path = Path(config_manager.get('storage.local_storage.base_path', './stored_pdfs/'))
        self.create_date_folders = config_manager.get('storage.local_storage.create_date_folders', True)
        
        # S3 storage configuration
        if self.storage_type == 's3':
            self.s3_client = boto3.client(
                's3',
                aws_access_key_id=config_manager.get('storage.s3_storage.aws_access_key_id'),
                aws_secret_access_key=config_manager.get('storage.s3_storage.aws_secret_access_key'),
                region_name=config_manager.get('storage.s3_storage.aws_region', 'us-east-1')
            )
            self.bucket_name = config_manager.get('storage.s3_storage.bucket_name')
            self.bucket_prefix = config_manager.get('storage.s3_storage.bucket_prefix', '')
        
        logger.info(f"?? Storage Manager initialized: {self.storage_type.upper()} storage")
    
    def store_file(self, source_path: Path, filename_with_timestamp: str) -> Optional[str]:
        """
        Store file to local or S3 storage
        
        Args:
            source_path: Path to source file
            filename_with_timestamp: Filename with timestamp (e.g., invoice_143052.pdf)
        
        Returns:
            Storage path (local absolute path or S3 URI) or None on failure
        """
        try:
            if self.storage_type == 'local':
                return self._store_local(source_path, filename_with_timestamp)
            elif self.storage_type == 's3':
                return self._store_s3(source_path, filename_with_timestamp)
            else:
                logger.error(f"? Unknown storage type: {self.storage_type}")
                return None
        except Exception as e:
            logger.error(f"? Storage error: {e}")
            return None
    
    def _store_local(self, source_path: Path, filename_with_timestamp: str) -> Optional[str]:
        """
        Store file to local filesystem
        
        Returns:
            Absolute local path (e.g., /home/mineru_project/stored_documents/invoice_143052.pdf)
        """
        try:
            # Create base directory
            base_dir = self.local_base_path
            base_dir.mkdir(parents=True, exist_ok=True)
            
            # Optionally create date-based subdirectories
            if self.create_date_folders:
                date_folder = datetime.now().strftime('%Y-%m-%d')
                storage_dir = base_dir / date_folder
                storage_dir.mkdir(parents=True, exist_ok=True)
            else:
                storage_dir = base_dir
            
            # Copy file to storage location
            dest_path = storage_dir / filename_with_timestamp
            shutil.copy2(source_path, dest_path)
            
            # ?? Return relative path (without base_path)
            if self.create_date_folders:
                date_folder = datetime.now().strftime('%Y-%m-%d')
                relative_path = f"/{date_folder}/{filename_with_timestamp}"
            else:
                relative_path = f"/{filename_with_timestamp}"

            absolute_path = str(dest_path.resolve())
            logger.info(f"? File stored locally: {absolute_path}")
            logger.info(f"?? Relative path for DB: {relative_path}")
            return relative_path  # Return relative path instead of absolute
            
        except Exception as e:
            logger.error(f"? Local storage error: {e}")
            return None
    
    def _store_s3(self, source_path: Path, filename_with_timestamp: str) -> Optional[str]:
        """
        Store file to S3
        
        Returns:
            S3 URI (e.g., s3://bucket-name/path/to/invoice_143052.pdf)
        """
        try:
            # Build S3 key
            s3_key = self.bucket_prefix.rstrip('/') + '/'
            
            if self.create_date_folders:
                date_folder = datetime.now().strftime('%Y-%m-%d')
                s3_key += date_folder + '/'
            
            s3_key += filename_with_timestamp
            
            # Upload to S3
            self.s3_client.upload_file(
                str(source_path),
                self.bucket_name,
                s3_key,
                ExtraArgs={
                    'ServerSideEncryption': self.config.get('storage.s3_storage.server_side_encryption', 'AES256'),
                    'ACL': self.config.get('storage.s3_storage.acl', 'private')
                }
            )
            
            # Return S3 URI
            s3_uri = f"s3://{self.bucket_name}/{s3_key}"
            logger.info(f"? File stored in S3: {s3_uri}")
            return s3_uri
            
        except ClientError as e:
            logger.error(f"? S3 storage error: {e}")
            return None

# ============================================================================
# ?? DATABASE HELPER FUNCTIONS FOR DOCUMENT TYPES AND SCHEMAS
# ============================================================================

def get_db_connection():
    """Get database connection from config"""
    config_manager = ConfigManager("config.yaml")
    pg_config = config_manager.config.get('postgres', {})
    
    conn = psycopg2.connect(
        host=pg_config.get('host', 'localhost'),
        port=pg_config.get('port', 5432),
        database=pg_config.get('database', 'document_pipeline'),
        user=pg_config.get('user'),
        password=pg_config.get('password')
    )
    return conn

# ============================================================================
# PYDANTIC MODELS
# ============================================================================

class PipelineStatus(BaseModel):
    status: str
    uptime_seconds: float
    total_files_processed: int
    files_in_queue: int
    active_processing: int
    last_activity: Optional[str]
    api_health: Dict[str, Any]

# ?? NEW: Document Type Models
class DocumentTypeCreate(BaseModel):
    document_type: str = Field(..., min_length=1, max_length=255, description="Document type name")

class DocumentTypeResponse(BaseModel):
    doc_type_id: int
    document_type: str
    user_id: int
    created_at: str
    updated_at: str

# ?? NEW: Document Schema Models
class DocumentSchemaCreate(BaseModel):
    doc_type_id: int = Field(..., description="Document type ID")
    schema_json: Dict[str, Any] = Field(..., description="JSON schema for extraction")

class DocumentSchemaResponse(BaseModel):
    id: int
    doc_type_id: int
    schema_json: Dict[str, Any]
    user_id: int
    created_at: str
    updated_at: str

class FileProcessingRequest(BaseModel):
    # ? REMOVED: document_type parameter
    custom_prompt: Optional[str] = Field(default=None, description="Custom OCR prompt")
    priority: Optional[int] = Field(default=5, ge=1, le=10, description="Processing priority (1-10)")
    user_id: Optional[int] = Field(default=None, description="User ID for tracking (optional)")
    # ?? NEW: Optional schema_json for dynamic extraction
    schema_json: Optional[Dict[str, Any]] = Field(default=None, description="Optional JSON schema for extraction")

class FileProcessingResponse(BaseModel):
    success: bool
    job_id: str
    request_id: str
    filename: str
    # ? REMOVED: document_type from response
    status: str
    message: Optional[str] = None
    ocr_output_path: Optional[str] = None
    json_output_path: Optional[str] = None
    processing_time_seconds: Optional[float] = None
    file_path: Optional[str] = None  # ?? NEW: File storage path

class BatchProcessingRequest(BaseModel):
    file_ids: List[str]
    # ? REMOVED: document_type parameter
    custom_prompt: Optional[str] = None
    priority: Optional[int] = 5
    user_id: Optional[int] = None
    schema_json: Optional[Dict[str, Any]] = None

class PipelineConfig(BaseModel):
    max_concurrent_files: int
    polling_interval_minutes: int
    supported_extensions: List[str]
    auto_retry_failed: bool
    max_retries: int

class FileStatistics(BaseModel):
    total_files: int
    completed: int
    failed: int
    pending: int
    processing: int
    average_processing_time_minutes: float
    success_rate_percent: float

class JobStatus(BaseModel):
    job_id: str
    request_id: Optional[str] = None
    filename: str
    # ? REMOVED: document_type from JobStatus
    status: str
    created_at: str
    updated_at: str
    progress_percent: int
    error_message: Optional[str] = None
    result_urls: Optional[Dict[str, str]] = None
    file_path: Optional[str] = None  # ?? NEW: File storage path

app_start_time = time.time()
pipeline_processor: Optional[DocumentProcessor] = None
storage_manager: Optional[StorageManager] = None  # ?? NEW: Global storage manager
background_tasks_active = set()

security = HTTPBearer(auto_error=False)

def get_current_user(credentials: HTTPAuthorizationCredentials = Depends(security)):
    """Verify JWT token and get current user"""
    if not auth_manager:
        raise HTTPException(status_code=503, detail="Authentication service not initialized")
    
    if not credentials:
        raise HTTPException(status_code=401, detail="Not authenticated")
    
    token = credentials.credentials
    token_data = auth_manager.verify_token(token)
    
    if not token_data:
        raise HTTPException(status_code=401, detail="Invalid or expired token")
    
    return token_data

app = FastAPI(
    title="Document Processing Pipeline API",
    description="REST API for automated document processing with DeepSeek OCR and Gemini AI",
    version="3.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.on_event("startup")
async def startup_event():
    global pipeline_processor, auth_manager, email_service, storage_manager
    
    try:
        # Load configuration
        config_manager = ConfigManager("config.yaml")
        config = config_manager.config
        
        # Initialize pipeline
        pipeline_processor = DocumentProcessor("config.yaml")
        logger.info("? Document processing pipeline initialized successfully")
        
        # ?? Initialize storage manager
        storage_manager = StorageManager(config_manager)
        logger.info(f"?? Storage manager initialized: {storage_manager.storage_type.upper()}")
        
        # Initialize authentication manager
        db_config = config.get('postgres', {})
        jwt_secret = config.get('security', {}).get('jwt_secret_key', 'your-secret-key-change-this-in-production')
        auth_manager = AuthManager(db_config, jwt_secret)
        logger.info("? Authentication manager initialized successfully")
        
        # Initialize email service
        email_config = config.get('email', {})
        email_service = EmailService(email_config)
        logger.info("? Email service initialized successfully")
        
        logger.info("?????? NEW FEATURES ENABLED:")
        logger.info("   - User-based data fetching with user_id")
        logger.info("   - Unique request_id generation for OCR requests")
        logger.info("   - Request_id extraction and storage from OCR results")
        logger.info("   ?? Document Types and Schemas management API")
        logger.info("   ? Removed mandatory document_type from file processing")
        logger.info("   ?? Schema lookup from database or dynamic parameter")
        logger.info("   ?? File storage (local/S3) with timestamped filenames")
        logger.info("   ?? file_path column support in database")
        
    except Exception as e:
        logger.error(f"Failed to initialize services: {e}")
        raise

@app.on_event("shutdown")
async def shutdown_event():
    global background_tasks_active
    logger.info("Shutting down API server...")
    for task in background_tasks_active:
        if not task.done():
            task.cancel()

@app.get("/", tags=["Health"])
async def root():
    return {
        "message": "Document Processing Pipeline API",
        "version": "3.0.0",
        "status": "healthy",
        "uptime_seconds": time.time() - app_start_time,
        "new_features": [
            "User-based data filtering (user_id)",
            "Unique request_id for each OCR request",
            "Request_id extraction and storage",
            "?? Document Types CRUD API",
            "?? Document Schemas CRUD API",
            "? Removed mandatory document_type from file upload",
            "?? File storage (local/S3) with timestamped filenames",
            "?? file_path column in database"
        ],
        "storage_type": storage_manager.storage_type.upper() if storage_manager else "Unknown",
        "endpoints": {
            "health": "/health",
            "docs": "/docs",
            "pipeline_status": "/pipeline/status",
            "process_file": "/process/file",
            "user_files": "/files/user-files",
            "document_types": "/document-types",
            "document_schemas": "/document-schemas",
            "monitor": "/monitor/dashboard"
        }
    }

@app.get("/health", tags=["Health"])
async def health_check():
    try:
        if not pipeline_processor:
            raise HTTPException(status_code=503, detail="Pipeline not initialized")
        
        status = pipeline_processor.get_processing_status()
        ocr_healthy = status.get("ocr_api_status", {}).get("status") == "healthy"
        gemini_healthy = status.get("gemini_api_status") == "healthy"
        overall_health = "healthy" if (ocr_healthy and gemini_healthy) else "degraded"
        
        return {
            "status": overall_health,
            "timestamp": datetime.now().isoformat(),
            "uptime_seconds": time.time() - app_start_time,
            "pipeline_status": status,
            "dependencies": {
                "mineru_project": "healthy" if ocr_healthy else "unhealthy",
                "gemini_api": "healthy" if gemini_healthy else "unhealthy",
                "database": "healthy",
                "sftp": "unknown",
                "storage": storage_manager.storage_type.upper() if storage_manager else "Unknown"
            },
            "new_features": {
                "user_based_filtering": "enabled",
                "request_id_tracking": "enabled",
                "request_id_extraction": "enabled",
                "document_types_api": "enabled",
                "document_schemas_api": "enabled",
                "file_storage": "enabled",
                "timestamped_filenames": "enabled",
                "file_path_column": "enabled"
            }
        }
    
    except Exception as e:
        logger.error(f"Health check failed: {e}")
        raise HTTPException(status_code=503, detail=f"Health check failed: {str(e)}")

# ==================== AUTHENTICATION ENDPOINTS (Unchanged) ====================

@app.post("/auth/signup", tags=["Authentication"], response_model=AuthResponse)
async def sign_up(request: UserSignUpRequest):
    """Register a new user"""
    try:
        if not auth_manager:
            raise HTTPException(status_code=503, detail="Authentication service not initialized")
        
        result = auth_manager.sign_up(request.name, request.email, request.password)
        
        if result.success and email_service and result.user:
            try:
                email_service.send_welcome_email(result.user.email, result.user.name)
            except Exception as e:
                logger.warning(f"Failed to send welcome email: {e}")
        
        if not result.success:
            raise HTTPException(status_code=400, detail=result.message)
        
        return result
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Sign up error: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Registration failed: {str(e)}")

@app.post("/auth/signin", tags=["Authentication"], response_model=AuthResponse)
async def sign_in(request: UserSignInRequest):
    """Authenticate user and get access token"""
    try:
        if not auth_manager:
            raise HTTPException(status_code=503, detail="Authentication service not initialized")
        
        result = auth_manager.sign_in(request.email, request.password)
        
        if not result.success:
            raise HTTPException(status_code=401, detail=result.message)
        
        return result
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Sign in error: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Authentication failed: {str(e)}")

@app.post("/auth/forgot-password", tags=["Authentication"])
async def forgot_password(request: ForgotPasswordRequest):
    """Request password reset"""
    try:
        if not auth_manager:
            raise HTTPException(status_code=503, detail="Authentication service not initialized")
        
        success, message = auth_manager.request_password_reset(request.email)
        
        if success and email_service:
            try:
                conn = auth_manager._get_db_connection()
                cursor = conn.cursor()
                cursor.execute(
                    "SELECT name FROM users WHERE email = %s",
                    (request.email.lower(),)
                )
                user = cursor.fetchone()
                cursor.close()
                conn.close()
                
                if user:
                    user_name = user[0]
                    config_manager = ConfigManager("config.yaml")
                    config = config_manager.config
                    reset_url = config.get('email', {}).get('reset_password_url', 'http://localhost:3000/reset-password')
                    
                    email_sent = email_service.send_password_reset_email(
                        request.email,
                        user_name,
                        reset_url_base=reset_url
                    )
                    
                    if email_sent:
                        message = "Password reset email sent successfully"
                    else:
                        logger.warning("Failed to send reset email")
            
            except Exception as e:
                logger.error(f"Failed to send reset email: {e}")
        
        return {
            "success": success,
            "message": message
        }
    
    except Exception as e:
        logger.error(f"Forgot password error: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Password reset request failed: {str(e)}")

@app.post("/auth/reset-password", tags=["Authentication"])
async def reset_password(request: ResetPasswordRequest):
    """Reset password using email"""
    try:
        if not auth_manager:
            raise HTTPException(status_code=503, detail="Authentication service not initialized")
        
        success, message = auth_manager.reset_password(request.email, request.new_password)
        
        if not success:
            raise HTTPException(status_code=400, detail=message)
        
        return {
            "success": True,
            "message": message
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Reset password error: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Password reset failed: {str(e)}")

@app.post("/auth/signup/send-otp", tags=["Authentication"])
async def send_signup_otp(request: UserSignUpRequest):
    """
    Send OTP for email verification (Step 1 of signup)
    
    Args:
        request: User signup details (name, email, password)
    
    Returns:
        Success message with OTP (for testing if email not configured)
    """
    try:
        if not auth_manager:
            raise HTTPException(status_code=503, detail="Authentication service not initialized")
        
        success, message, otp = auth_manager.generate_signup_otp(
            request.name,
            request.email,
            request.password
        )
        
        if not success:
            raise HTTPException(status_code=400, detail=message)
        
        # ?? ADDED: Send OTP email if email service is configured
        if success and email_service:
            try:
                email_sent = email_service.send_signup_otp_email(
                    request.email,
                    request.name,
                    otp
                )
                if email_sent:
                    logger.info(f"? OTP email sent successfully to {request.email}")
                else:
                    logger.warning(f"?? Failed to send OTP email to {request.email}")
            except Exception as e:
                logger.error(f"? Email sending error: {e}", exc_info=True)
        
        return {
            "success": success,
            "message": message,
            "otp": otp  # ? Always return OTP for testing
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Send OTP error: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to send OTP: {str(e)}")

@app.post("/auth/signup/verify-otp", tags=["Authentication"])
async def verify_signup_otp(email: EmailStr = Form(...), otp: str = Form(...)):
    """
    Verify OTP and complete signup (Step 2 of signup)
    
    Args:
        email: User's email
        otp: 5-digit OTP received in email
    
    Returns:
        Access token and user details
    """
    try:
        if not auth_manager:
            raise HTTPException(status_code=503, detail="Authentication service not initialized")
        
        response = auth_manager.verify_signup_otp(email, otp)
        
        if not response.success:
            raise HTTPException(status_code=400, detail=response.message)
        
        return response
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Verify OTP error: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Verification failed: {str(e)}")

@app.get("/auth/me", tags=["Authentication"])
async def get_current_user_info(current_user = Depends(get_current_user)):
    """Get current authenticated user information"""
    try:
        if not auth_manager:
            raise HTTPException(status_code=503, detail="Authentication service not initialized")
        
        user_id = current_user.get('user_id')
        if not user_id:
            raise HTTPException(status_code=401, detail="Invalid token data")
        
        user = auth_manager.get_user_by_id(user_id)
        if not user:
            raise HTTPException(status_code=404, detail="User not found")
        
        return {
            "success": True,
            "user": user
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Get user info error: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to get user info: {str(e)}")

# ==================== ?? NEW: DOCUMENT TYPES ENDPOINTS ====================

@app.post("/document-types", tags=["Document Types"], response_model=DocumentTypeResponse)
async def create_document_type(
    request: DocumentTypeCreate,
    current_user = Depends(get_current_user)
):
    """
    ?? Create a new document type for the authenticated user
    """
    conn = None
    try:
        user_id = current_user.get('user_id')
        if not user_id:
            raise HTTPException(status_code=401, detail="User ID not found in token")
        
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        
        # Check if document type already exists for this user
        cursor.execute("""
            SELECT doc_type_id FROM document_types
            WHERE document_type = %s AND user_id = %s
        """, (request.document_type.lower(), user_id))
        
        existing = cursor.fetchone()
        if existing:
            cursor.close()
            conn.close()
            raise HTTPException(
                status_code=400,
                detail=f"Document type '{request.document_type}' already exists for this user"
            )
        
        # Insert new document type
        cursor.execute("""
            INSERT INTO document_types (document_type, user_id)
            VALUES (%s, %s)
            RETURNING doc_type_id, document_type, user_id, created_at, updated_at
        """, (request.document_type.lower(), user_id))
        
        result = cursor.fetchone()
        conn.commit()
        cursor.close()
        conn.close()
        
        logger.info(f"? Created document type: {request.document_type} for user_id: {user_id}")
        
        return DocumentTypeResponse(
            doc_type_id=result['doc_type_id'],
            document_type=result['document_type'],
            user_id=result['user_id'],
            created_at=result['created_at'].isoformat(),
            updated_at=result['updated_at'].isoformat()
        )
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error creating document type: {e}", exc_info=True)
        if conn:
            conn.rollback()
            conn.close()
        raise HTTPException(status_code=500, detail=f"Failed to create document type: {str(e)}")

@app.get("/document-types", tags=["Document Types"])
async def list_document_types(current_user = Depends(get_current_user)):
    """
    ?? List all document types for the authenticated user
    """
    conn = None
    try:
        user_id = current_user.get('user_id')
        if not user_id:
            raise HTTPException(status_code=401, detail="User ID not found in token")
        
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        
        cursor.execute("""
            SELECT doc_type_id, document_type, user_id, created_at, updated_at
            FROM document_types
            WHERE user_id = %s
            ORDER BY created_at DESC
        """, (user_id,))
        
        results = cursor.fetchall()
        cursor.close()
        conn.close()
        
        document_types = [
            {
                "doc_type_id": row['doc_type_id'],
                "document_type": row['document_type'],
                "user_id": row['user_id'],
                "created_at": row['created_at'].isoformat(),
                "updated_at": row['updated_at'].isoformat()
            }
            for row in results
        ]
        
        return {
            "success": True,
            "document_types": document_types,
            "total": len(document_types)
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error listing document types: {e}", exc_info=True)
        if conn:
            conn.close()
        raise HTTPException(status_code=500, detail=f"Failed to list document types: {str(e)}")

@app.get("/document-types/{doc_type_id}", tags=["Document Types"])
async def get_document_type(
    doc_type_id: int,
    current_user = Depends(get_current_user)
):
    """
    ?? Get a specific document type by ID
    """
    conn = None
    try:
        user_id = current_user.get('user_id')
        if not user_id:
            raise HTTPException(status_code=401, detail="User ID not found in token")
        
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        
        cursor.execute("""
            SELECT doc_type_id, document_type, user_id, created_at, updated_at
            FROM document_types
            WHERE doc_type_id = %s AND user_id = %s
        """, (doc_type_id, user_id))
        
        result = cursor.fetchone()
        cursor.close()
        conn.close()
        
        if not result:
            raise HTTPException(status_code=404, detail="Document type not found")
        
        return {
            "success": True,
            "document_type": {
                "doc_type_id": result['doc_type_id'],
                "document_type": result['document_type'],
                "user_id": result['user_id'],
                "created_at": result['created_at'].isoformat(),
                "updated_at": result['updated_at'].isoformat()
            }
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting document type: {e}", exc_info=True)
        if conn:
            conn.close()
        raise HTTPException(status_code=500, detail=f"Failed to get document type: {str(e)}")

@app.put("/document-types/{doc_type_id}", tags=["Document Types"])
async def update_document_type(
    doc_type_id: int,
    request: DocumentTypeCreate,
    current_user = Depends(get_current_user)
):
    """
    ?? Update a document type
    """
    conn = None
    try:
        user_id = current_user.get('user_id')
        if not user_id:
            raise HTTPException(status_code=401, detail="User ID not found in token")
        
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        
        # Check if document type exists and belongs to user
        cursor.execute("""
            SELECT doc_type_id FROM document_types
            WHERE doc_type_id = %s AND user_id = %s
        """, (doc_type_id, user_id))
        
        if not cursor.fetchone():
            cursor.close()
            conn.close()
            raise HTTPException(status_code=404, detail="Document type not found")
        
        # Update document type
        cursor.execute("""
            UPDATE document_types
            SET document_type = %s, updated_at = CURRENT_TIMESTAMP
            WHERE doc_type_id = %s AND user_id = %s
            RETURNING doc_type_id, document_type, user_id, created_at, updated_at
        """, (request.document_type.lower(), doc_type_id, user_id))
        
        result = cursor.fetchone()
        conn.commit()
        cursor.close()
        conn.close()
        
        logger.info(f"? Updated document type ID {doc_type_id} for user_id: {user_id}")
        
        return {
            "success": True,
            "document_type": {
                "doc_type_id": result['doc_type_id'],
                "document_type": result['document_type'],
                "user_id": result['user_id'],
                "created_at": result['created_at'].isoformat(),
                "updated_at": result['updated_at'].isoformat()
            }
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error updating document type: {e}", exc_info=True)
        if conn:
            conn.rollback()
            conn.close()
        raise HTTPException(status_code=500, detail=f"Failed to update document type: {str(e)}")

@app.delete("/document-types/{doc_type_id}", tags=["Document Types"])
async def delete_document_type(
    doc_type_id: int,
    current_user = Depends(get_current_user)
):
    """
    ?? Delete a document type
    """
    conn = None
    try:
        user_id = current_user.get('user_id')
        if not user_id:
            raise HTTPException(status_code=401, detail="User ID not found in token")
        
        conn = get_db_connection()
        cursor = conn.cursor()
        
        # Check if document type exists and belongs to user
        cursor.execute("""
            SELECT doc_type_id FROM document_types
            WHERE doc_type_id = %s AND user_id = %s
        """, (doc_type_id, user_id))
        
        if not cursor.fetchone():
            cursor.close()
            conn.close()
            raise HTTPException(status_code=404, detail="Document type not found")
        
        # Delete document type (will cascade delete schemas)
        cursor.execute("""
            DELETE FROM document_types
            WHERE doc_type_id = %s AND user_id = %s
        """, (doc_type_id, user_id))
        
        conn.commit()
        cursor.close()
        conn.close()
        
        logger.info(f"? Deleted document type ID {doc_type_id} for user_id: {user_id}")
        
        return {
            "success": True,
            "message": f"Document type {doc_type_id} deleted successfully"
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error deleting document type: {e}", exc_info=True)
        if conn:
            conn.rollback()
            conn.close()
        raise HTTPException(status_code=500, detail=f"Failed to delete document type: {str(e)}")

# ==================== ?? NEW: DOCUMENT SCHEMAS ENDPOINTS ====================

@app.post("/document-schemas", tags=["Document Schemas"], response_model=DocumentSchemaResponse)
async def create_document_schema(
    request: DocumentSchemaCreate,
    current_user = Depends(get_current_user)
):
    """
    ?? Create a new document schema for a document type
    """
    conn = None
    try:
        user_id = current_user.get('user_id')
        if not user_id:
            raise HTTPException(status_code=401, detail="User ID not found in token")
        
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        
        # Verify doc_type_id belongs to user
        cursor.execute("""
            SELECT doc_type_id FROM document_types
            WHERE doc_type_id = %s AND user_id = %s
        """, (request.doc_type_id, user_id))
        
        if not cursor.fetchone():
            cursor.close()
            conn.close()
            raise HTTPException(
                status_code=404,
                detail=f"Document type {request.doc_type_id} not found or doesn't belong to you"
            )
        
        # Check if schema already exists for this doc_type
        cursor.execute("""
            SELECT id FROM document_schemas
            WHERE doc_type_id = %s
        """, (request.doc_type_id,))
        
        existing = cursor.fetchone()
        if existing:
            cursor.close()
            conn.close()
            raise HTTPException(
                status_code=400,
                detail=f"Schema already exists for document type {request.doc_type_id}. Use PUT to update."
            )
        
        # Insert new schema
        cursor.execute("""
            INSERT INTO document_schemas (doc_type_id, schema_json, user_id)
            VALUES (%s, %s, %s)
            RETURNING id, doc_type_id, schema_json, user_id, created_at, updated_at
        """, (request.doc_type_id, json.dumps(request.schema_json), user_id))
        
        result = cursor.fetchone()
        conn.commit()
        cursor.close()
        conn.close()
        
        logger.info(f"? Created schema for doc_type_id: {request.doc_type_id}, user_id: {user_id}")
        
        return DocumentSchemaResponse(
            id=result['id'],
            doc_type_id=result['doc_type_id'],
            schema_json=result['schema_json'],
            user_id=result['user_id'],
            created_at=result['created_at'].isoformat(),
            updated_at=result['updated_at'].isoformat()
        )
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error creating document schema: {e}", exc_info=True)
        if conn:
            conn.rollback()
            conn.close()
        raise HTTPException(status_code=500, detail=f"Failed to create document schema: {str(e)}")

@app.get("/document-schemas", tags=["Document Schemas"])
async def list_document_schemas(current_user = Depends(get_current_user)):
    """
    ?? List all document schemas for the authenticated user
    """
    conn = None
    try:
        user_id = current_user.get('user_id')
        if not user_id:
            raise HTTPException(status_code=401, detail="User ID not found in token")
        
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        
        cursor.execute("""
            SELECT ds.id, ds.doc_type_id, ds.schema_json, ds.user_id, 
                   ds.created_at, ds.updated_at, dt.document_type
            FROM document_schemas ds
            JOIN document_types dt ON ds.doc_type_id = dt.doc_type_id
            WHERE ds.user_id = %s
            ORDER BY ds.created_at DESC
        """, (user_id,))
        
        results = cursor.fetchall()
        cursor.close()
        conn.close()
        
        schemas = [
            {
                "id": row['id'],
                "doc_type_id": row['doc_type_id'],
                "document_type": row['document_type'],
                "schema_json": row['schema_json'],
                "user_id": row['user_id'],
                "created_at": row['created_at'].isoformat(),
                "updated_at": row['updated_at'].isoformat()
            }
            for row in results
        ]
        
        return {
            "success": True,
            "schemas": schemas,
            "total": len(schemas)
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error listing document schemas: {e}", exc_info=True)
        if conn:
            conn.close()
        raise HTTPException(status_code=500, detail=f"Failed to list document schemas: {str(e)}")

@app.get("/document-schemas/{doc_type_id}", tags=["Document Schemas"])
async def get_document_schema_by_type(
    doc_type_id: int,
    current_user = Depends(get_current_user)
):
    """
    ?? Get document schema for a specific document type
    """
    conn = None
    try:
        user_id = current_user.get('user_id')
        if not user_id:
            raise HTTPException(status_code=401, detail="User ID not found in token")
        
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        
        cursor.execute("""
            SELECT ds.id, ds.doc_type_id, ds.schema_json, ds.user_id,
                   ds.created_at, ds.updated_at, dt.document_type
            FROM document_schemas ds
            JOIN document_types dt ON ds.doc_type_id = dt.doc_type_id
            WHERE ds.doc_type_id = %s AND ds.user_id = %s
        """, (doc_type_id, user_id))
        
        result = cursor.fetchone()
        cursor.close()
        conn.close()
        
        if not result:
            raise HTTPException(status_code=404, detail="Schema not found for this document type")
        
        return {
            "success": True,
            "schema": {
                "id": result['id'],
                "doc_type_id": result['doc_type_id'],
                "document_type": result['document_type'],
                "schema_json": result['schema_json'],
                "user_id": result['user_id'],
                "created_at": result['created_at'].isoformat(),
                "updated_at": result['updated_at'].isoformat()
            }
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting document schema: {e}", exc_info=True)
        if conn:
            conn.close()
        raise HTTPException(status_code=500, detail=f"Failed to get document schema: {str(e)}")

@app.put("/document-schemas/{schema_id}", tags=["Document Schemas"])
async def update_document_schema(
    schema_id: int,
    request: DocumentSchemaCreate,
    current_user = Depends(get_current_user)
):
    """
    ?? Update a document schema
    """
    conn = None
    try:
        user_id = current_user.get('user_id')
        if not user_id:
            raise HTTPException(status_code=401, detail="User ID not found in token")
        
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        
        # Check if schema exists and belongs to user
        cursor.execute("""
            SELECT id FROM document_schemas
            WHERE id = %s AND user_id = %s
        """, (schema_id, user_id))
        
        if not cursor.fetchone():
            cursor.close()
            conn.close()
            raise HTTPException(status_code=404, detail="Schema not found")
        
        # Update schema
        cursor.execute("""
            UPDATE document_schemas
            SET schema_json = %s, updated_at = CURRENT_TIMESTAMP
            WHERE id = %s AND user_id = %s
            RETURNING id, doc_type_id, schema_json, user_id, created_at, updated_at
        """, (json.dumps(request.schema_json), schema_id, user_id))
        
        result = cursor.fetchone()
        conn.commit()
        cursor.close()
        conn.close()
        
        logger.info(f"? Updated schema ID {schema_id} for user_id: {user_id}")
        
        return {
            "success": True,
            "schema": {
                "id": result['id'],
                "doc_type_id": result['doc_type_id'],
                "schema_json": result['schema_json'],
                "user_id": result['user_id'],
                "created_at": result['created_at'].isoformat(),
                "updated_at": result['updated_at'].isoformat()
            }
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error updating document schema: {e}", exc_info=True)
        if conn:
            conn.rollback()
            conn.close()
        raise HTTPException(status_code=500, detail=f"Failed to update document schema: {str(e)}")

@app.delete("/document-schemas/{schema_id}", tags=["Document Schemas"])
async def delete_document_schema(
    schema_id: int,
    current_user = Depends(get_current_user)
):
    """
    ?? Delete a document schema
    """
    conn = None
    try:
        user_id = current_user.get('user_id')
        if not user_id:
            raise HTTPException(status_code=401, detail="User ID not found in token")
        
        conn = get_db_connection()
        cursor = conn.cursor()
        
        # Check if schema exists and belongs to user
        cursor.execute("""
            SELECT id FROM document_schemas
            WHERE id = %s AND user_id = %s
        """, (schema_id, user_id))
        
        if not cursor.fetchone():
            cursor.close()
            conn.close()
            raise HTTPException(status_code=404, detail="Schema not found")
        
        # Delete schema
        cursor.execute("""
            DELETE FROM document_schemas
            WHERE id = %s AND user_id = %s
        """, (schema_id, user_id))
        
        conn.commit()
        cursor.close()
        conn.close()
        
        logger.info(f"? Deleted schema ID {schema_id} for user_id: {user_id}")
        
        return {
            "success": True,
            "message": f"Schema {schema_id} deleted successfully"
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error deleting document schema: {e}", exc_info=True)
        if conn:
            conn.rollback()
            conn.close()
        raise HTTPException(status_code=500, detail=f"Failed to delete document schema: {str(e)}")

# ==================== UPDATED: USER-BASED FILES ENDPOINT ====================

@app.get("/files/file-details/{file_id}", tags=["Files"])
async def get_file_details_by_id(
    file_id: int,
    credentials: HTTPAuthorizationCredentials = Depends(security)
):
    """
    ?? Get file markdown and JSON content by file_id
    
    Args:
        file_id: The file ID to fetch
        
    Returns:
        Markdown and JSON content only
        
    Example:
        GET /files/file-details/123
    """
    try:
        # ? FIX: Get user_id from JWT token
        user_data = get_current_user(credentials)
        user_id = user_data.get('user_id') if isinstance(user_data, dict) else user_data
        
        logger.info(f"?? Fetching file content for file_id: {file_id}, user_id: {user_id}")
        
        # Get database connection
        conn = get_db_connection()
        if not conn:
            raise HTTPException(status_code=503, detail="Database connection failed")
        
        try:
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            
            # Query markdown, JSON, and file_path
            cursor.execute(
                """
                SELECT 
                    markdown_output,
                    json_output,
                    file_path
                FROM processed_files
                WHERE file_id = %s AND user_id = %s
                """,
                (file_id, user_id)
            )
            
            result = cursor.fetchone()
            
            if not result:
                raise HTTPException(
                    status_code=404, 
                    detail=f"File with ID {file_id} not found or you don't have access"
                )
           
            return {
                "success": True,
                "markdown": result['markdown_output'],
                "json": result['json_output'],
                "file_path": result.get('file_path')
            }
            
        finally:
            cursor.close()
            conn.close()
            
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"? Error fetching file content: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to fetch file content: {str(e)}")


@app.get("/files/user-files", tags=["Files"])
async def get_user_processed_files(
    user_id: Optional[int] = Query(None, description="User ID to fetch files for"),
    email: Optional[str] = Query(None, description="User email to fetch files for"),
    status: Optional[str] = Query(None, description="Filter by processing status"),
    limit: int = Query(50, ge=1, le=100, description="Maximum number of files to return"),
    offset: int = Query(0, ge=0, description="Offset for pagination")
):
    """
    ? UPDATED: Get processed files for a specific user with user_id filtering
    ? REMOVED: document_type filter (no longer in processed_files table)
    ?? NEW: Returns file_path for each file
    
    Fetch processed files from the database for a user identified by either:
    - user_id: The user's ID from the users table
    - email: The user's email address
    
    Returns only files that belong to the specified user (user_id match in processed_files table).
    Returns file information with relative timestamps (e.g., "2 days ago")
    
    At least one of user_id or email must be provided.
    """
    conn = None
    try:
        if not pipeline_processor:
            raise HTTPException(status_code=503, detail="Pipeline not initialized")
        
        # Validate that at least one identifier is provided
        if not user_id and not email:
            raise HTTPException(
                status_code=400,
                detail="Either user_id or email must be provided"
            )
        
        # If email provided, get user_id from users table
        if email:
            if not auth_manager:
                raise HTTPException(status_code=503, detail="Authentication service not initialized")
            
            auth_conn = auth_manager._get_db_connection()
            auth_cursor = auth_conn.cursor()
            auth_cursor.execute(
                "SELECT user_id FROM users WHERE email = %s",
                (email.lower(),)
            )
            user_result = auth_cursor.fetchone()
            auth_cursor.close()
            auth_conn.close()
            
            if not user_result:
                raise HTTPException(status_code=404, detail="User not found")
            
            user_id = user_result[0]
        
        elif user_id:
            # Verify user_id exists
            if not auth_manager:
                raise HTTPException(status_code=503, detail="Authentication service not initialized")
            
            user = auth_manager.get_user_by_id(user_id)
            if not user:
                raise HTTPException(status_code=404, detail="User not found")
        
        # Helper function to calculate relative time
        def get_relative_time(timestamp):
            if not timestamp:
                return "Unknown"
            
            from datetime import datetime, timezone
            now = datetime.now(timezone.utc)
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=timezone.utc)
            
            diff = now - timestamp
            seconds = diff.total_seconds()
            minutes = seconds / 60
            hours = minutes / 60
            days = hours / 24
            weeks = days / 7
            months = days / 30
            years = days / 365
            
            if seconds < 60:
                return "Just now"
            elif minutes < 60:
                m = int(minutes)
                return f"{m} minute{'s' if m != 1 else ''} ago"
            elif hours < 24:
                h = int(hours)
                return f"{h} hour{'s' if h != 1 else ''} ago"
            elif days < 7:
                d = int(days)
                return f"{d} day{'s' if d != 1 else ''} ago"
            elif weeks < 4:
                w = int(weeks)
                return f"{w} week{'s' if w != 1 else ''} ago"
            elif months < 12:
                m = int(months)
                return f"{m} month{'s' if m != 1 else ''} ago"
            else:
                y = int(years)
                return f"{y} year{'s' if y != 1 else ''} ago"
        
        # ? UPDATED QUERY: Filter by user_id only (removed document_type)
        conn = pipeline_processor.file_tracker._get_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        
        # Build query with user_id filter
        query = "SELECT * FROM processed_files WHERE user_id = %s"
        params = [user_id]
        
        if status:
            query += " AND processing_status = %s"
            params.append(status)
        
        query += " ORDER BY created_on DESC LIMIT %s OFFSET %s"
        params.extend([limit, offset])
        
        cursor.execute(query, params)
        
        files = []
        for row in cursor.fetchall():
            files.append({
                "id": row['file_id'],
                "file_name": row['file_name'],
                "pages": row['page_count'] if row['page_count'] else 0,
                "status": row['processing_status'],
                "created_at": get_relative_time(row['created_on']),
                "created_on_absolute": row['created_on'].isoformat() if row['created_on'] else None,
                "processed_on": row['processed_on'].isoformat() if row['processed_on'] else None,
                "processing_duration": row['processing_duration'],
                "token_usage": row['token_usage'],
                "unique_id": row['unique_id'],
                "error_details": row['error_details'],
                "request_id": row.get('request_id'),
                "user_id": row.get('user_id'),
                "file_path": row.get('file_path')  # ?? NEW: Include file_path
                # ? REMOVED: document_type (no longer in database)
            })
        
        cursor.close()
        
        return {
            "success": True,
            "user_id": user_id,
            "files": files,
            "total": len(files),
            "limit": limit,
            "offset": offset,
            "filtered_by_status": status,
            "filtering": "user_based"
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to fetch user files: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to fetch user files: {str(e)}")
    finally:
        if conn:
            pipeline_processor.file_tracker._put_connection(conn)

# ==================== ? UPDATED: FILE PROCESSING WITHOUT DOCUMENT_TYPE ====================

@app.post("/process/file", response_model=FileProcessingResponse, tags=["Processing"])
async def process_uploaded_file(
    background_tasks: BackgroundTasks,
    file: UploadFile = File(...),
    document_type: str = Form(...),
    schema_json: Optional[str] = Form(None),
    custom_prompt: Optional[str] = Form(None),
    priority: int = Form(5),
    user_id: Optional[int] = Form(None),
    user=Depends(get_current_user)
):
    """
    ? UPDATED: Process uploaded file WITH document_type (for schema lookup)
    ?? NEW: Store file to local/S3 storage with timestamped filename
    ?? NEW: Return file_path in response
    
    Mandatory Parameters:
    - file: PDF file to process
    - document_type: Document type name (for schema lookup in database)
    
    Optional Parameters:
    - schema_json: Dynamic JSON schema (if not in database)
    - custom_prompt: Custom OCR prompt
    - priority: Processing priority (1-10)
    - user_id: User ID (auto-extracted from JWT if not provided)
    
    New features:
    - Generates unique request_id for each request
    - Links file to user_id if provided or extracted from JWT
    - Stores request_id in database
    - ? Does NOT store document_type in processed_files table
    - ?? Stores file to local/S3 storage with timestamped filename
    - ?? Stores file_path in database
    """
    try:
        if not pipeline_processor:
            raise HTTPException(status_code=503, detail="Pipeline not initialized")
        
        if not storage_manager:
            raise HTTPException(status_code=503, detail="Storage manager not initialized")
        
        # Validate document_type
        if not document_type or not document_type.strip():
            raise HTTPException(status_code=400, detail="document_type is required and cannot be empty")
        
        document_type = document_type.lower()  # ? NEW - Convert to lowercase

        file_extension = Path(file.filename).suffix.lower()

        # ? NEW: Validate PDF or image file
        supported_formats = {'.pdf', '.jpg', '.jpeg', '.png', '.webp', '.bmp'}
        if file_extension not in supported_formats:
            raise HTTPException(
                status_code=400, 
                detail="Unsupported file format. Supported: PDF, JPG, JPEG, PNG, WEBP, BMP"
            )

        # ?? Generate unique request ID
        request_id = generate_unique_request_id()
        logger.info(f"?? Generated request_id: {request_id}")
        
        # ?? Generate timestamped filename
        timestamped_filename = generate_timestamped_filename(file.filename)
        logger.info(f"?? Generated timestamped filename: {file.filename} ? {timestamped_filename}")
        
        job_id = str(uuid.uuid4())
        
        # Extract user_id from token if not provided in form
        if not user_id:
            user_id = user.get('user_id')
        
        logger.info(f"?? Processing file for user_id: {user_id}, document_type: {document_type}")
        
        # Parse schema_json if provided
        schema_dict = None
        if schema_json:
            try:
                schema_dict = json.loads(schema_json)
                logger.info(f"?? Using dynamic schema_json parameter")
            except json.JSONDecodeError:
                raise HTTPException(status_code=400, detail="Invalid schema_json format")
        
        temp_dir = Path("temp_uploads")
        temp_dir.mkdir(exist_ok=True)
        
        temp_file_path = temp_dir / f"{job_id}_{timestamped_filename}"
        with open(temp_file_path, "wb") as buffer:
            content = await file.read()
            buffer.write(content)
        
        # ?? Store file to local/S3 storage BEFORE processing
        logger.info(f"?? Storing file to {storage_manager.storage_type.upper()} storage...")
        file_path = storage_manager.store_file(temp_file_path, timestamped_filename)
        
        if file_path:
            logger.info(f"? File stored successfully: {file_path}")
        else:
            logger.warning("?? File storage failed, continuing without file_path")
        
        # ? Pass document_type, schema_json, request_id, user_id, and file_path to background task
        background_tasks.add_task(
            process_single_file_background,
            job_id,
            temp_file_path,
            timestamped_filename,
            document_type,
            schema_dict,
            custom_prompt,
            priority,
            request_id,
            user_id,
            file_path
        )
        
        return FileProcessingResponse(
            success=True,
            job_id=job_id,
            request_id=request_id,
            filename=timestamped_filename,
            # ? REMOVED: document_type from response (not stored in DB)
            status="queued",
            message=f"File queued for processing (request_id: {request_id}, document_type: {document_type}, user_id: {user_id})",
            file_path=file_path  # ?? NEW: Return file_path
        )
    
    except Exception as e:
        logger.error(f"Failed to process uploaded file: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/process/batch", tags=["Processing"])
async def process_batch_files(
    background_tasks: BackgroundTasks,
    files: List[UploadFile] = File(...),
    document_type: str = Form(...),
    schema_json: Optional[str] = Form(None),
    custom_prompt: Optional[str] = Form(None),
    priority: int = Form(5),
    user_id: Optional[int] = Form(None),
    user=Depends(get_current_user)
):
    """
    ? UPDATED: Process batch files with document_type for schema lookup
    ?? NEW: Store files to local/S3 storage with timestamped filenames
    """
    try:
        if not pipeline_processor:
            raise HTTPException(status_code=503, detail="Pipeline not initialized")
        
        if not storage_manager:
            raise HTTPException(status_code=503, detail="Storage manager not initialized")
        
        # Validate document_type
        if not document_type or not document_type.strip():
            raise HTTPException(status_code=400, detail="document_type is required and cannot be empty")
        
        document_type = document_type.lower()  # ? NEW - Convert to lowercase
        
        if len(files) > 10:
            raise HTTPException(status_code=400, detail="Maximum 10 files per batch")
        
        # Extract user_id from token if not provided
        if not user_id:
            user_id = user.get('user_id')
        
        # Parse schema_json if provided
        schema_dict = None
        if schema_json:
            try:
                schema_dict = json.loads(schema_json)
            except json.JSONDecodeError:
                raise HTTPException(status_code=400, detail="Invalid schema_json format")
        
        batch_id = str(uuid.uuid4())
        job_details = []
        
        for file in files:
            file_extension = Path(file.filename).suffix.lower()
            if file_extension != '.pdf':
                logger.warning(f"Skipping unsupported file: {file.filename}")
                continue
            
            job_id = str(uuid.uuid4())
            request_id = generate_unique_request_id()
            timestamped_filename = generate_timestamped_filename(file.filename)
            
            temp_dir = Path("temp_uploads")
            temp_dir.mkdir(exist_ok=True)
            
            temp_file_path = temp_dir / f"{job_id}_{timestamped_filename}"
            with open(temp_file_path, "wb") as buffer:
                content = await file.read()
                buffer.write(content)
            
            # ?? Store file to local/S3 storage
            file_path = storage_manager.store_file(temp_file_path, timestamped_filename)
            
            background_tasks.add_task(
                process_single_file_background,
                job_id,
                temp_file_path,
                timestamped_filename,
                document_type,
                schema_dict,
                custom_prompt,
                priority,
                request_id,
                user_id,
                file_path
            )
            
            job_details.append({
                "job_id": job_id,
                "request_id": request_id,
                "filename": timestamped_filename,
                "file_path": file_path
                # ? REMOVED: document_type from response
            })
        
        return {
            "success": True,
            "batch_id": batch_id,
            "jobs": job_details,
            "total_files": len(job_details),
            "user_id": user_id,
            "message": f"Batch of {len(job_details)} files queued for processing with document_type: {document_type}"
        }
    
    except Exception as e:
        logger.error(f"Failed to process batch files: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/process/job/{job_id}", response_model=JobStatus, tags=["Processing"])
async def get_job_status(job_id: str, user=Depends(get_current_user)):
    """Get job status (includes request_id and file_path if available)"""
    try:
        job_file = Path(f"temp_jobs/{job_id}.json")
        
        if not job_file.exists():
            raise HTTPException(status_code=404, detail="Job not found")
        
        with open(job_file, 'r') as f:
            job_data = json.load(f)
        
        return JobStatus(**job_data)
    
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="Job not found")
    except Exception as e:
        logger.error(f"Failed to get job status: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/pipeline/status", response_model=PipelineStatus, tags=["Pipeline"])
async def get_pipeline_status(user=Depends(get_current_user)):
    try:
        if not pipeline_processor:
            raise HTTPException(status_code=503, detail="Pipeline not initialized")
        
        status = pipeline_processor.get_processing_status()
        file_stats = status.get("file_statistics", {})
        
        return PipelineStatus(
            status=status.get("pipeline_status", "unknown"),
            uptime_seconds=time.time() - app_start_time,
            total_files_processed=file_stats.get("total_files", 0),
            files_in_queue=file_stats.get("status_breakdown", {}).get("pending", 0),
            active_processing=file_stats.get("status_breakdown", {}).get("processing", 0),
            last_activity=datetime.now().isoformat(),
            api_health=status
        )
    
    except Exception as e:
        logger.error(f"Failed to get pipeline status: {e}")
        raise HTTPException(status_code=500, detail=str(e))

# ==================== ? UPDATED: BACKGROUND PROCESSING WITHOUT DOCUMENT_TYPE STORAGE ====================

async def process_single_file_background(
    job_id: str,
    file_path: Path,
    timestamped_filename: str,
    document_type: str,
    schema_json: Optional[Dict],
    custom_prompt: Optional[str],
    priority: int,
    request_id: str,
    user_id: Optional[int] = None,
    storage_file_path: Optional[str] = None
):
    """
    ? UPDATED: Background file processing with document_type (for schema lookup)
    ? Does NOT store document_type in processed_files table
    ? FIXED: Extract request_id from OCR result
    ?? NEW: Stores file_path in database
    """
    try:
        jobs_dir = Path("temp_jobs")
        jobs_dir.mkdir(exist_ok=True)
        
        job_file = jobs_dir / f"{job_id}.json"
        job_status = {
            "job_id": job_id,
            "request_id": request_id,
            "filename": timestamped_filename,
            # ? REMOVED: document_type from job status
            "status": "processing",
            "created_at": datetime.now().isoformat(),
            "updated_at": datetime.now().isoformat(),
            "progress_percent": 0,
            "error_message": None,
            "result_urls": None,
            "user_id": user_id,
            "file_path": storage_file_path  # ?? NEW: Include file_path
        }
        
        with open(job_file, 'w') as f:
            json.dump(job_status, f)
        
        if pipeline_processor:
            job_status["progress_percent"] = 25
            job_status["updated_at"] = datetime.now().isoformat()
            with open(job_file, 'w') as f:
                json.dump(job_status, f)
            
            # Process with OCR - pass document_type, schema_json, and file_path for schema lookup
            ocr_output = pipeline_processor.ocr_processor.process_document_with_tokens(
                file_path,
                Path("processed_output/ocr_output"),
                custom_prompt,
                request_id,
                document_type,
                schema_json,
                storage_file_path  # ?? NEW: Pass file_path to OCR processor
            )
            
            if not ocr_output:
                job_status["status"] = "failed"
                job_status["error_message"] = "OCR processing failed"
                job_status["updated_at"] = datetime.now().isoformat()
                with open(job_file, 'w') as f:
                    json.dump(job_status, f)
                return
            
            # ? FIXED: Extract request_id from OCR result
            ocr_request_id = ocr_output.get('request_id')
            if ocr_request_id:
                logger.info(f"? Extracted request_id from OCR: {ocr_request_id}")
                # Update request_id if OCR returned a different one
                request_id = ocr_request_id
                job_status["request_id"] = request_id
            else:
                logger.warning("?? No request_id found in OCR result")
            
            job_status["progress_percent"] = 75
            job_status["updated_at"] = datetime.now().isoformat()
            with open(job_file, 'w') as f:
                json.dump(job_status, f)
            
            # Get markdown output path
            markdown_output_path = ocr_output.get('markdown_output_path')
            json_output_path = ocr_output.get('json_output_path')
            
            if markdown_output_path and json_output_path:
                job_status["status"] = "completed"
                job_status["progress_percent"] = 100
                job_status["result_urls"] = {
                    "ocr": f"/files/download/ocr/{markdown_output_path.name}",
                    "json": f"/files/download/json/{json_output_path.name}"
                }
                
                # ? Store request_id, user_id, and file_path in database
                # ? Do NOT store document_type
                try:
                    pipeline_processor.file_tracker.update_file_status(
                        timestamped_filename,
                        ProcessingStatus.COMPLETED,
                        request_id=request_id,
                        user_id=user_id,
                        file_path=storage_file_path  # ?? NEW: Store file_path
                        # ? REMOVED: document_type parameter
                    )
                    logger.info(f"? Stored in database:")
                    logger.info(f"   ?? request_id: {request_id}")
                    logger.info(f"   ?? user_id: {user_id}")
                    logger.info(f"   ?? file_path: {storage_file_path}")
                    logger.info(f"   ? document_type: NOT stored (removed from schema)")
                
                except Exception as e:
                    logger.error(f"Failed to store metadata in database: {e}")
            else:
                job_status["status"] = "failed"
                job_status["error_message"] = "JSON extraction failed"
        
        job_status["updated_at"] = datetime.now().isoformat()
        with open(job_file, 'w') as f:
            json.dump(job_status, f)
        
        # Clean up temp file
        if file_path.exists():
            file_path.unlink()
    
    except Exception as e:
        logger.error(f"Background processing error for job {job_id}: {e}")
        try:
            job_status["status"] = "failed"
            job_status["error_message"] = str(e)
            job_status["updated_at"] = datetime.now().isoformat()
            with open(job_file, 'w') as f:
                json.dump(job_status, f)
        except:
            pass

# ==================== OTHER ENDPOINTS (Continued with minimal changes) ====================

@app.post("/pipeline/start", tags=["Pipeline"])
async def start_pipeline_monitoring(background_tasks: BackgroundTasks, user=Depends(get_current_user)):
    try:
        if not pipeline_processor:
            raise HTTPException(status_code=503, detail="Pipeline not initialized")
        
        task = asyncio.create_task(run_pipeline_monitoring())
        background_tasks_active.add(task)
        
        return {
            "message": "Pipeline monitoring started",
            "status": "running",
            "timestamp": datetime.now().isoformat()
        }
    
    except Exception as e:
        logger.error(f"Failed to start pipeline: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/pipeline/stop", tags=["Pipeline"])
async def stop_pipeline_monitoring(user=Depends(get_current_user)):
    try:
        global background_tasks_active
        for task in background_tasks_active:
            if not task.done():
                task.cancel()
        
        background_tasks_active.clear()
        
        return {
            "message": "Pipeline monitoring stopped",
            "status": "stopped",
            "timestamp": datetime.now().isoformat()
        }
    
    except Exception as e:
        logger.error(f"Failed to stop pipeline: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/pipeline/process-new", tags=["Pipeline"])
async def trigger_new_file_processing(background_tasks: BackgroundTasks, user=Depends(get_current_user)):
    try:
        if not pipeline_processor:
            raise HTTPException(status_code=503, detail="Pipeline not initialized")
        
        background_tasks.add_task(process_new_files_background)
        
        return {
            "message": "New file processing triggered",
            "status": "processing",
            "timestamp": datetime.now().isoformat()
        }
    
    except Exception as e:
        logger.error(f"Failed to trigger processing: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/process/jobs", tags=["Processing"])
async def list_jobs(
    status: Optional[str] = Query(None, description="Filter by status"),
    limit: int = Query(50, ge=1, le=100),
    user=Depends(get_current_user)
):
    try:
        jobs_dir = Path("temp_jobs")
        if not jobs_dir.exists():
            return {"jobs": [], "total": 0}
        
        jobs = []
        for job_file in jobs_dir.glob("*.json"):
            try:
                with open(job_file, 'r') as f:
                    job_data = json.load(f)
                
                if status and job_data.get("status") != status:
                    continue
                
                jobs.append(job_data)
                if len(jobs) >= limit:
                    break
            
            except Exception as e:
                logger.warning(f"Failed to read job file {job_file}: {e}")
                continue
        
        jobs.sort(key=lambda x: x.get("created_at", ""), reverse=True)
        
        return {
            "jobs": jobs,
            "total": len(jobs),
            "filtered_by_status": status
        }
    
    except Exception as e:
        logger.error(f"Failed to list jobs: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/files/statistics", response_model=FileStatistics, tags=["Files"])
async def get_file_statistics(user=Depends(get_current_user)):
    try:
        if not pipeline_processor:
            raise HTTPException(status_code=503, detail="Pipeline not initialized")
        
        status = pipeline_processor.get_processing_status()
        file_stats = status.get("file_statistics", {})
        status_breakdown = file_stats.get("status_breakdown", {})
        
        total = file_stats.get("total_files", 0)
        completed = status_breakdown.get("completed", 0)
        success_rate = (completed / total * 100) if total > 0 else 0
        
        return FileStatistics(
            total_files=total,
            completed=completed,
            failed=status_breakdown.get("failed", 0),
            pending=status_breakdown.get("pending", 0),
            processing=status_breakdown.get("processing", 0),
            average_processing_time_minutes=0.0,
            success_rate_percent=round(success_rate, 2)
        )
    
    except Exception as e:
        logger.error(f"Failed to get file statistics: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/files/processed", tags=["Files"])
async def list_processed_files(
    status: Optional[str] = Query(None, description="Filter by processing status"),
    # ? REMOVED: document_type filter parameter
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0),
    user=Depends(get_current_user)
):
    conn = None
    try:
        if not pipeline_processor:
            raise HTTPException(status_code=503, detail="Pipeline not initialized")
        
        conn = pipeline_processor.file_tracker._get_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        
        query = "SELECT * FROM processed_files WHERE 1=1"
        params = []
        
        if status:
            query += " AND processing_status = %s"
            params.append(status)
        
        # ? REMOVED: document_type filter
        
        query += " ORDER BY updated_on DESC LIMIT %s OFFSET %s"
        params.extend([limit, offset])
        
        cursor.execute(query, params)
        
        files = []
        for row in cursor.fetchall():
            files.append({
                "id": row['file_id'],
                "file_name": row['file_name'],
                "page_count": row['page_count'],
                "processed_on": row['processed_on'].isoformat() if row['processed_on'] else None,
                "processing_duration": row['processing_duration'],
                "token_usage": row['token_usage'],
                "unique_id": row['unique_id'],
                "processing_status": row['processing_status'],
                "created_on": row['created_on'].isoformat() if row['created_on'] else None,
                "updated_on": row['updated_on'].isoformat() if row['updated_on'] else None,
                "error_details": row['error_details'],
                "json_output": row['json_output'],
                "markdown_output": row['markdown_output'][:500] + "..." if row['markdown_output'] and len(row['markdown_output']) > 500 else row['markdown_output'],
                "user_id": row.get('user_id'),
                "request_id": row.get('request_id'),
                "file_path": row.get('file_path')  # ?? NEW: Include file_path
                # ? REMOVED: document_type from response
            })
        
        return {
            "files": files,
            "total": len(files),
            "limit": limit,
            "offset": offset,
            "filtered_by_status": status
            # ? REMOVED: filtered_by_document_type
        }
    
    except Exception as e:
        logger.error(f"Failed to list processed files: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        if conn:
            pipeline_processor.file_tracker._put_connection(conn)

@app.get("/files/download/{file_type}/{filename}", tags=["Files"])
async def download_processed_file(
    file_type: str,
    filename: str,
    user=Depends(get_current_user)
):
    try:
        if file_type not in ["ocr", "json"]:
            raise HTTPException(status_code=400, detail="file_type must be 'ocr' or 'json'")
        
        if file_type == "ocr":
            file_path = Path("processed_output/ocr_output") / filename
        else:
            file_path = Path("processed_output/json_output") / filename
        
        if not file_path.exists():
            raise HTTPException(status_code=404, detail="File not found")
        
        return FileResponse(
            path=str(file_path),
            filename=filename,
            media_type='application/octet-stream'
        )
    
    except Exception as e:
        logger.error(f"Failed to download file: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/config", response_model=PipelineConfig, tags=["Configuration"])
async def get_pipeline_config(user=Depends(get_current_user)):
    try:
        if not pipeline_processor:
            raise HTTPException(status_code=503, detail="Pipeline not initialized")
        
        config = pipeline_processor.config
        
        return PipelineConfig(
            max_concurrent_files=config.get('processing.max_concurrent_files', 5),
            polling_interval_minutes=config.get('sftp.polling_interval_minutes', 5),
            supported_extensions=config.get('processing.supported_extensions', ['.pdf']),
            auto_retry_failed=config.get('error_handling.continue_on_error', True),
            max_retries=config.get('error_handling.max_file_retries', 3)
        )
    
    except Exception as e:
        logger.error(f"Failed to get configuration: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.put("/config", tags=["Configuration"])
async def update_pipeline_config(
    config: PipelineConfig,
    user=Depends(get_current_user)
):
    try:
        return {
            "message": "Configuration updated (restart required to take effect)",
            "config": config.dict(),
            "timestamp": datetime.now().isoformat()
        }
    
    except Exception as e:
        logger.error(f"Failed to update configuration: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/monitor/dashboard", tags=["Monitoring"])
async def get_monitoring_dashboard():
    try:
        if not pipeline_processor:
            raise HTTPException(status_code=503, detail="Pipeline not initialized")
        
        from monitor_dashboard import PipelineMonitor
        monitor = PipelineMonitor()
        stats = monitor.get_statistics()
        system_status = monitor.get_system_status()
        
        return {
            "statistics": stats,
            "system_status": system_status,
            "timestamp": datetime.now().isoformat()
        }
    
    except Exception as e:
        logger.error(f"Failed to get monitoring data: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.delete("/files/cleanup", tags=["Maintenance"])
async def cleanup_old_files(
    days_old: int = Query(7, ge=1, description="Delete files older than this many days"),
    user=Depends(get_current_user)
):
    try:
        import shutil
        from datetime import timedelta
        
        cutoff_date = datetime.now() - timedelta(days=days_old)
        deleted_count = 0
        
        temp_dir = Path("temp_uploads")
        if temp_dir.exists():
            for file_path in temp_dir.iterdir():
                if file_path.is_file():
                    file_time = datetime.fromtimestamp(file_path.stat().st_mtime)
                    if file_time < cutoff_date:
                        file_path.unlink()
                        deleted_count += 1
        
        jobs_dir = Path("temp_jobs")
        if jobs_dir.exists():
            for file_path in jobs_dir.iterdir():
                if file_path.is_file():
                    file_time = datetime.fromtimestamp(file_path.stat().st_mtime)
                    if file_time < cutoff_date:
                        file_path.unlink()
                        deleted_count += 1
        
        return {
            "message": f"Cleaned up {deleted_count} old files",
            "cutoff_date": cutoff_date.isoformat(),
            "deleted_count": deleted_count
        }
    
    except Exception as e:
        logger.error(f"Failed to cleanup files: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/files/retry-failed", tags=["Maintenance"])
async def retry_failed_files(
    background_tasks: BackgroundTasks,
    max_attempts: int = Query(3, ge=1, le=10, description="Maximum retry attempts"),
    user=Depends(get_current_user)
):
    try:
        if not pipeline_processor:
            raise HTTPException(status_code=503, detail="Pipeline not initialized")
        
        failed_files = pipeline_processor.file_tracker.get_failed_files()
        
        if not failed_files:
            return {
                "message": "No failed files to retry",
                "retry_count": 0,
                "timestamp": datetime.now().isoformat()
            }
        
        background_tasks.add_task(retry_failed_files_background, failed_files)
        
        return {
            "message": f"Retry triggered for {len(failed_files)} failed files",
            "retry_count": len(failed_files),
            "timestamp": datetime.now().isoformat()
        }
    
    except Exception as e:
        logger.error(f"Failed to retry failed files: {e}")
        raise HTTPException(status_code=500, detail=str(e))

async def run_pipeline_monitoring():
    try:
        if pipeline_processor:
            while True:
                logger.info("Pipeline monitoring cycle...")
                await asyncio.sleep(300)
    except asyncio.CancelledError:
        logger.info("Pipeline monitoring cancelled")
    except Exception as e:
        logger.error(f"Pipeline monitoring error: {e}")

async def process_new_files_background():
    try:
        if pipeline_processor:
            results = pipeline_processor.process_new_files()
            logger.info(f"Processed {results.get('total_processed', 0)} files")
    except Exception as e:
        logger.error(f"Background file processing error: {e}")

async def retry_failed_files_background(failed_files):
    try:
        if pipeline_processor:
            for file_record in failed_files:
                pipeline_processor.file_tracker.update_file_status(
                    file_record.file_name,
                    ProcessingStatus.RETRYING
                )
            
            results = pipeline_processor._process_files_concurrently(failed_files)
            logger.info(f"Retry completed for {len(results)} files")
    except Exception as e:
        logger.error(f"Background retry processing error: {e}")

def main():
    """Main entry point"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Document Processing Pipeline API Server')
    parser.add_argument('--host', default='0.0.0.0', help='Host to bind to')
    parser.add_argument('--port', type=int, default=8002, help='Port to bind to')
    parser.add_argument('--config', default='config.yaml', help='Configuration file path')
    parser.add_argument('--reload', action='store_true', help='Enable auto-reload for development')
    parser.add_argument('--log-level', default='info', help='Log level')
    
    args = parser.parse_args()
    
    Path("temp_uploads").mkdir(exist_ok=True)
    Path("temp_jobs").mkdir(exist_ok=True)
    Path("processed_output/ocr_output").mkdir(parents=True, exist_ok=True)
    Path("processed_output/json_output").mkdir(parents=True, exist_ok=True)
    
    logger.info(f"Starting Document Processing Pipeline API server on {args.host}:{args.port}")
    logger.info("?????? NEW FEATURES:")
    logger.info("   - User-based data filtering (user_id foreign key)")
    logger.info("   - Unique request_id for each OCR request")
    logger.info("   - Request_id extraction and storage from OCR results")
    logger.info("   ?? Document Types CRUD API endpoints")
    logger.info("   ?? Document Schemas CRUD API endpoints")
    logger.info("   ? Removed mandatory document_type from file processing")
    logger.info("   ?? Schema lookup from database or dynamic parameter")
    logger.info("   ?? File storage (local/S3) with timestamped filenames")
    logger.info("   ?? file_path column support in database")
    
    uvicorn.run(
        "api_server:app",
        host=args.host,
        port=args.port,
        reload=args.reload,
        log_level=args.log_level
    )

if __name__ == "__main__":
    main()