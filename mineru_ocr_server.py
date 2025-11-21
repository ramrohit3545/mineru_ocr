#!/usr/bin/env python3

"""
MinerU OCR Server with Configurable Concurrent Processing

PDF processing with Official MinerU Python API (processes entire PDF at once)
Returns both Markdown and JSON in a single response
Reads Gemini API key and concurrency settings from config.yaml
Integrated with Chonkie RecursiveChunker for smart text chunking

ENHANCED: Fixed JSON parsing, validation, and key name correction
UPDATED: Integrated official MinerU Python API (vlm-vllm-engine backend only)
OPTIMIZED: Processes entire PDF at once (no page-by-page image conversion)
ADDED: Database storage for all processed documents
UPDATED: Parallel Gemini processing and full processing time tracking
?? UPDATED: Removed document_type from database storage
?? UPDATED: Added document_types and document_schemas table integration
?? UPDATED: Schema lookup from document_types table
?? UPDATED: Support for dynamic schema_json parameter
?? NEW: Added file_path support for local/S3 storage
?? NEW: Added timestamp to filenames for uniqueness
?? NEW: Storage utility integration (local/S3)
"""

import io
import logging
import os
import shutil
import tempfile
import asyncio
import json
import yaml
import re
import secrets
import base64
import jwt
from pathlib import Path
from typing import Tuple, Dict, List, Optional
from fastapi import FastAPI, File, UploadFile, Form, Header, HTTPException
from fastapi.responses import JSONResponse
import uvicorn
from fastapi.middleware.cors import CORSMiddleware
import psycopg2
from psycopg2.extras import RealDictCursor
from PIL import Image
import io
import threading
import asyncio
from collections import deque
import time
from datetime import datetime
import boto3
from botocore.exceptions import ClientError

ocr_processing_lock = threading.Lock()
ocr_queue = deque()
queue_lock = threading.Lock()

# Database storage utility
from db_storage_util import DatabaseStorage

# ============================================================================
# MINERU OFFICIAL API IMPORTS
# ============================================================================
from mineru.cli.common import convert_pdf_bytes_to_bytes_by_pypdfium2, prepare_env
from mineru.data.data_reader_writer import FileBasedDataWriter
from mineru.utils.enum_class import MakeMode
from mineru.backend.vlm.vlm_analyze import doc_analyze as vlm_doc_analyze
from mineru.backend.vlm.vlm_middle_json_mkcontent import union_make


# ============================================================================
# CHONKIE IMPORT
# ============================================================================
from chonkie import RecursiveChunker

# ============================================================================
# LOGGING CONFIGURATION
# ============================================================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

logger = logging.getLogger(__name__)

# ============================================================================
# CONFIGURATION
# ============================================================================
class Config:
    """Configuration management for the OCR server"""
    
    def __init__(self):
        self.config = self._load_config()
        
        # Chunking settings for Chonkie
        self.chunking_enabled = self.config.get('chunking', {}).get('enabled', True)
        self.chunk_size = self.config.get('chunking', {}).get('chunk_size', 20000)
        self.chunk_overlap = self.config.get('chunking', {}).get('overlap', 500)
        logger.info(f"?? Chunking: {'ENABLED' if self.chunking_enabled else 'DISABLED'}")
        if self.chunking_enabled:
            logger.info(f"?? Chunk size: {self.chunk_size} chars, overlap: {self.chunk_overlap}")
        
        # GPU settings
        self.mineru_device = self.config.get('mineru', {}).get('device', 'cuda')
        self.mineru_gpu_id = self.config.get('mineru', {}).get('gpu_id', 0)
        logger.info(f"?? GPU Device: {self.mineru_device}")
        logger.info(f"?? GPU ID: {self.mineru_gpu_id}")
        
        # JWT settings
        self.jwt_secret = self.config.get('security', {}).get('jwt_secret_key', 'your-secret-key-change-this-in-production')
        logger.info(f"?? JWT Authentication: ENABLED")
        
        # PostgreSQL settings
        self.pg_config = self.config.get('postgres', {})
        
        # ?? Storage settings
        self.storage_type = self.config.get('storage', {}).get('storage_type', 'local')
        self.local_base_path = Path(self.config.get('storage', {}).get('local_storage', {}).get('base_path', './stored_pdfs/'))
        self.create_date_folders = self.config.get('storage', {}).get('local_storage', {}).get('create_date_folders', True)
        
        # S3 settings (if using S3)
        if self.storage_type == 's3':
            self.s3_config = self.config.get('storage', {}).get('s3_storage', {})
        
        logger.info(f"?? Storage Type: {self.storage_type.upper()}")
        if self.storage_type == 'local':
            logger.info(f"?? Local Storage Path: {self.local_base_path}")
    
    def _load_config(self) -> Dict:
        """Load configuration from config.yaml"""
        try:
            with open('config.yaml', 'r') as f:
                config = yaml.safe_load(f)
                logger.info("? Configuration loaded from config.yaml")
                return config if config else {}
        except FileNotFoundError:
            logger.warning("?? config.yaml not found, using defaults")
            return {}
        except Exception as e:
            logger.warning(f"?? Failed to load config.yaml: {e}")
            return {}

# Initialize global config
config = Config()

# ============================================================================
# ?? STORAGE MANAGER CLASS
# ============================================================================
class StorageManager:
    """
    ?? NEW: Storage manager for handling local and S3 file storage
    """
    
    def __init__(self, config_obj: Config):
        self.config = config_obj
        self.storage_type = config_obj.storage_type
        
        # Local storage configuration
        self.local_base_path = config_obj.local_base_path
        self.create_date_folders = config_obj.create_date_folders
        
        # S3 storage configuration
        if self.storage_type == 's3':
            self.s3_client = boto3.client(
                's3',
                aws_access_key_id=config_obj.s3_config.get('aws_access_key_id'),
                aws_secret_access_key=config_obj.s3_config.get('aws_secret_access_key'),
                region_name=config_obj.s3_config.get('aws_region', 'us-east-1')
            )
            self.bucket_name = config_obj.s3_config.get('bucket_name')
            self.bucket_prefix = config_obj.s3_config.get('bucket_prefix', '')
        
        logger.info(f"?? Storage Manager initialized: {self.storage_type.upper()} storage")
    
    def store_file(self, source_bytes: bytes, filename_with_timestamp: str) -> Optional[str]:
        """
        Store file to local or S3 storage
        
        Args:
            source_bytes: File bytes to store
            filename_with_timestamp: Filename with timestamp (e.g., invoice_143052.pdf)
        
        Returns:
            Storage path (local absolute path or S3 URI) or None on failure
        """
        try:
            if self.storage_type == 'local':
                return self._store_local(source_bytes, filename_with_timestamp)
            elif self.storage_type == 's3':
                return self._store_s3(source_bytes, filename_with_timestamp)
            else:
                logger.error(f"? Unknown storage type: {self.storage_type}")
                return None
        except Exception as e:
            logger.error(f"? Storage error: {e}")
            return None
    
    def _store_local(self, source_bytes: bytes, filename_with_timestamp: str) -> Optional[str]:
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
            
            # Write file to storage location
            dest_path = storage_dir / filename_with_timestamp
            with open(dest_path, 'wb') as f:
                f.write(source_bytes)
            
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
    
    def _store_s3(self, source_bytes: bytes, filename_with_timestamp: str) -> Optional[str]:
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
            self.s3_client.put_object(
                Bucket=self.bucket_name,
                Key=s3_key,
                Body=source_bytes,
                ServerSideEncryption=self.config.config.get('storage', {}).get('s3_storage', {}).get('server_side_encryption', 'AES256'),
                ACL=self.config.config.get('storage', {}).get('s3_storage', {}).get('acl', 'private')
            )
            
            # Return S3 URI
            s3_uri = f"s3://{self.bucket_name}/{s3_key}"
            logger.info(f"? File stored in S3: {s3_uri}")
            return s3_uri
            
        except ClientError as e:
            logger.error(f"? S3 storage error: {e}")
            return None

# Initialize storage manager
storage_manager = StorageManager(config)

# ============================================================================
# ?? FILENAME UTILITY FUNCTIONS
# ============================================================================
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
# ?? DATABASE HELPER FUNCTIONS FOR DOCUMENT TYPES AND SCHEMAS
# ============================================================================

def get_db_connection():
    """Get PostgreSQL database connection"""
    try:
        conn = psycopg2.connect(
            host=config.pg_config.get('host', 'localhost'),
            port=config.pg_config.get('port', 5432),
            database=config.pg_config.get('database', 'document_pipeline'),
            user=config.pg_config.get('user'),
            password=config.pg_config.get('password')
        )
        return conn
    except Exception as e:
        logger.error(f"? Database connection error: {e}")
        return None

def get_document_type_id(document_type: str, user_id: int) -> Optional[int]:
    """
    ?? Get doc_type_id from document_types table
    
    Args:
        document_type: The document type name
        user_id: The user ID
    
    Returns:
        doc_type_id if found, None otherwise
    """
    conn = get_db_connection()
    if not conn:
        return None
    
    try:
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        cursor.execute("""
            SELECT doc_type_id
            FROM document_types
            WHERE document_type = %s AND user_id = %s
        """, (document_type.lower(), user_id))
        
        result = cursor.fetchone()
        cursor.close()
        conn.close()
        
        if result:
            logger.info(f"? Found doc_type_id: {result['doc_type_id']} for document_type: {document_type}")
            return result['doc_type_id']
        else:
            logger.info(f"?? Document type '{document_type}' not found in database")
            return None
            
    except Exception as e:
        logger.error(f"? Error fetching document type: {e}")
        if conn:
            conn.close()
        return None

def get_schema_for_document_type(doc_type_id: int) -> Optional[Dict]:
    """
    ?? Get JSON schema from document_schemas table
    
    Args:
        doc_type_id: The document type ID
    
    Returns:
        schema_json dict if found, None otherwise
    """
    conn = get_db_connection()
    if not conn:
        return None
    
    try:
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        cursor.execute("""
            SELECT schema_json
            FROM document_schemas
            WHERE doc_type_id = %s
        """, (doc_type_id,))
        
        result = cursor.fetchone()
        cursor.close()
        conn.close()
        
        if result:
            schema_json = result['schema_json']
            logger.info(f"? Found schema for doc_type_id: {doc_type_id}")
            logger.info(f"?? Schema fields: {list(schema_json.keys()) if isinstance(schema_json, dict) else 'N/A'}")
            return schema_json
        else:
            logger.info(f"?? No schema found for doc_type_id: {doc_type_id}")
            return None
            
    except Exception as e:
        logger.error(f"? Error fetching schema: {e}")
        if conn:
            conn.close()
        return None

# ============================================================================
# JWT TOKEN VERIFICATION
# ============================================================================
def verify_jwt_token(authorization: Optional[str]) -> Optional[Dict]:
    """
    Verify JWT token and extract user_id
    
    Args:
        authorization: Authorization header value (Bearer <token>)
    
    Returns:
        Dictionary with user_id or None if invalid
    """
    if not authorization:
        return None
    
    try:
        # Extract token from "Bearer <token>"
        if not authorization.startswith("Bearer "):
            return None
        
        token = authorization.split(" ")[1]
        
        # Decode JWT token
        payload = jwt.decode(token, config.jwt_secret, algorithms=["HS256"])
        
        user_id = payload.get('user_id')
        if not user_id:
            return None
        
        logger.info(f"?? JWT verified - user_id: {user_id}")
        return {"user_id": user_id}
        
    except jwt.ExpiredSignatureError:
        logger.warning("?? JWT token expired")
        return None
    except jwt.InvalidTokenError as e:
        logger.warning(f"?? Invalid JWT token: {e}")
        return None
    except Exception as e:
        logger.error(f"? JWT verification error: {e}")
        return None

# ============================================================================
# DATABASE STORAGE INITIALIZATION
# ============================================================================
db_storage: Optional[DatabaseStorage] = None
try:
    pg_config = config.config.get('postgres', {})
    if pg_config.get('host') and pg_config.get('user'):
        db_storage = DatabaseStorage(pg_config)
        logger.info("? Database storage initialized successfully")
    else:
        logger.warning("?? PostgreSQL not configured - database storage disabled")
except Exception as e:
    logger.error(f"? Failed to initialize database storage: {e}")
    logger.warning("?? Continuing without database storage")

# ============================================================================
# CHONKIE CHUNKER INITIALIZATION
# ============================================================================
def initialize_chunker():
    """Initialize Chonkie RecursiveChunker with error logging"""
    try:
        logger.info("?? Attempting to initialize Chonkie RecursiveChunker...")
        from chonkie import RecursiveChunker
        logger.info(f"  Chunk size: {config.chunk_size}")
        
        # Initialize WITHOUT overlap parameter
        chunker = RecursiveChunker(
            chunk_size=config.chunk_size,
            tokenizer="character",
            min_characters_per_chunk=5000
        )
        
        logger.info("? Chonkie RecursiveChunker initialized successfully")
        return chunker
    except ImportError as e:
        logger.error(f"? Chonkie import failed: {e}")
        logger.error("   Install with: pip install chonkie")
        return None
    except Exception as e:
        logger.error(f"? Chunker initialization failed: {e}", exc_info=True)
        logger.error(f"   Error type: {type(e).__name__}")
        return None

# Initialize global chunker
chunker = initialize_chunker()

# ============================================================================
# GEMINI PROCESSOR INITIALIZATION
# ============================================================================
try:
    import google.generativeai as genai
    from google.generativeai.types import HarmCategory, HarmBlockThreshold
    GEMINI_AVAILABLE = True
except ImportError:
    GEMINI_AVAILABLE = False
    logger.warning("Google Generative AI not available. JSON generation will be skipped.")

class GeminiJSONGenerator:
    """Enhanced Gemini JSON generation for OCR output with Chonkie chunking"""
    
    def __init__(self):
        # Load configuration from config.yaml
        cfg = self._load_config()
        
        # Try to get API key from config.yaml first, then fall back to environment variable
        self.api_key = cfg.get('gemini', {}).get('api_key') or os.getenv('GEMINI_API_KEY')
        self.model_name = cfg.get('gemini', {}).get('model', 'gemini-2.0-flash-exp')
        self.timeout = cfg.get('gemini', {}).get('timeout_seconds', 60)
        self.max_retries = cfg.get('gemini', {}).get('max_retries', 3)
        self.retry_delay = cfg.get('gemini', {}).get('retry_delay_seconds', 2)
        self.temperature = cfg.get('gemini', {}).get('temperature', 0.1)
        self.max_tokens = cfg.get('gemini', {}).get('max_tokens', 8192)
        
        self.total_prompt_tokens = 0
        self.total_response_tokens = 0
        self.total_tokens_used = 0
        
        if self.api_key and GEMINI_AVAILABLE:
            try:
                genai.configure(api_key=self.api_key)
                self.model = genai.GenerativeModel(self.model_name)
                self.enabled = True
                logger.info("? Gemini API key loaded successfully from config.yaml")
            except Exception as e:
                self.enabled = False
                self.model = None
                logger.error(f"Failed to configure Gemini: {e}")
        else:
            self.enabled = False
            self.model = None
            logger.warning("Gemini JSON generation disabled: API key not found or library unavailable")
    
    def _load_config(self) -> Dict:
        """Load configuration from config.yaml"""
        try:
            with open('config.yaml', 'r') as f:
                cfg = yaml.safe_load(f)
                return cfg if cfg else {}
        except:
            return {}
    
    def reset_token_counters(self):
        """Reset token counters for new request"""
        self.total_prompt_tokens = 0
        self.total_response_tokens = 0
        self.total_tokens_used = 0
        logger.info("?? Token counters reset")
    
    def _clean_json_string(self, text: str) -> str:
        """
        ENHANCED: Clean JSON string by removing invalid control characters and fixing common issues
        """
        # Remove NULL and other problematic control characters
        cleaned = ''.join(
            char for char in text
            if ord(char) >= 32 or char in '\n\r\t'
        )
        
        # Replace multiple consecutive newlines with single newline
        cleaned = re.sub(r'\n+', '\n', cleaned)
        
        # Remove specific problematic control characters
        cleaned = cleaned.replace('\x00', '')  # NULL
        cleaned = cleaned.replace('\x08', '')  # Backspace
        cleaned = cleaned.replace('\x0c', '')  # Form feed
        cleaned = cleaned.replace('\x0b', '')  # Vertical tab
        cleaned = cleaned.replace('\x07', '')  # Bell
        
        # Fix escaped backslashes that might break JSON
        # Only fix double backslashes outside of string content
        cleaned = re.sub(r'\\(?=[\\"])', r'\\', cleaned)
        
        # Remove trailing commas before closing braces/brackets
        # This is a common JSON error
        cleaned = re.sub(r',\s*([}\]])', r'\1', cleaned)
        
        # Fix improperly escaped quotes within strings
        # This is more aggressive but safer for malformed JSON
        lines = cleaned.split('\n')
        fixed_lines = []
        for line in lines:
            # Only process if line contains quotes
            if '"' in line:
                # Fix common escaping issues
                line = re.sub(r'\\+"', r'\\"', line)  # Double escaped quotes
            fixed_lines.append(line)
        
        cleaned = '\n'.join(fixed_lines)
        return cleaned
    
    def _sanitize_json_value(self, value: str) -> str:
        """
        ENHANCED: Sanitize individual JSON values to ensure they don't contain control characters
        """
        if not isinstance(value, str):
            return value
        
        # Remove control characters from string value
        sanitized = ''.join(
            char for char in value
            if ord(char) >= 32 or char in '\n\r\t'
        )
        
        # Properly escape internal newlines and tabs
        sanitized = sanitized.replace('\n', '\\n')
        sanitized = sanitized.replace('\r', '\\r')
        sanitized = sanitized.replace('\t', '\\t')
        sanitized = sanitized.replace('"', '\\"')
        
        return sanitized
    
    def _recursive_clean_json_values(self, obj):
        """
        ENHANCED: Recursively clean all string values in a JSON object
        """
        if isinstance(obj, dict):
            return {
                key: self._recursive_clean_json_values(value)
                for key, value in obj.items()
            }
        elif isinstance(obj, list):
            return [self._recursive_clean_json_values(item) for item in obj]
        elif isinstance(obj, str):
            return self._sanitize_json_value(obj)
        else:
            return obj
    
    def _create_extraction_prompt(self, markdown_content: str, document_type: str, schema_json: Optional[Dict] = None,
                                   is_chunk: bool = False, chunk_num: int = 1, total_chunks: int = 1) -> str:
        """
        ?? UPDATED: Create a structured prompt for JSON extraction with optional schema
        
        Args:
            markdown_content: The markdown content to extract from
            document_type: The document type name
            schema_json: Optional schema dictionary from database
            is_chunk: Whether this is a chunk of a larger document
            chunk_num: Chunk number (if is_chunk=True)
            total_chunks: Total number of chunks (if is_chunk=True)
        """
        # ?? Build schema instructions if schema_json is provided
        schema_instructions = ""
        if schema_json:
            logger.info(f"?? Using custom schema for document_type: {document_type}")
            schema_instructions = f"""
?? SCHEMA TO FOLLOW:
Use this exact JSON schema structure for extraction:
{json.dumps(schema_json, indent=2)}

CRITICAL: Extract information according to the fields defined in this schema.
Use null for missing fields. Maintain the exact structure shown above.
"""
        else:
            logger.info(f"?? No schema provided - using dynamic extraction for: {document_type}")
            schema_instructions = """
?? DYNAMIC EXTRACTION:
No predefined schema provided. Extract all information in natural structure.
Use dynamic field names based on the actual content.
"""
        
        if is_chunk:
            prompt = f"""You are an expert AI for extracting structured data from documents.

DOCUMENT TYPE: {document_type}

{schema_instructions}

RETURN ONLY VALID JSON. NO EXPLANATIONS, NO MARKDOWN, NO TEXT.
Start with {{ and end with }}.

CRITICAL RULES FOR JSON GENERATION:
1. This is CHUNK {chunk_num} of {total_chunks} from a larger document of type: {document_type}
2. Extract ALL information from this chunk in the EXACT SEQUENTIAL ORDER it appears in the markdown
3. {'Follow the schema structure provided above' if schema_json else 'Use dynamic field names based on the actual content - DO NOT use any predefined schema'}
4. Create nested structures naturally based on content hierarchy (headers, tables, sections)
5. For tables, preserve all rows and columns exactly as they appear
6. Maintain the sequence: if information appears first in the markdown, it should appear first in the JSON
7. Include a field "chunk_metadata" with value {{"chunk_number": {chunk_num}, "total_chunks": {total_chunks}, "document_type": "{document_type}"}}
8. CRITICAL: Ensure ALL strings in the JSON are properly escaped
9. CRITICAL: Do NOT include any control characters (NULL, backspace, etc) in string values
10. CRITICAL: Replace any newlines inside string values with spaces or \\n escape sequences
11. CRITICAL: Remove trailing commas before }} and ]]
12. CRITICAL: Ensure the response starts with {{ and ends with }}
13. CRITICAL: Do NOT include markdown code fences or any text outside the JSON
14. CRITICAL: Test the JSON is valid before sending

DOCUMENT CONTENT (CHUNK {chunk_num}/{total_chunks}):
---
{markdown_content}
---

OUTPUT:
Return ONLY the JSON structure (starting with {{ and ending with }}) representing the extracted information from this chunk in sequential order. No other text."""
        
        else:
            prompt = f"""You are an expert AI for extracting structured data from any type of document.

DOCUMENT TYPE: {document_type}

{schema_instructions}

RETURN ONLY VALID JSON. NO EXPLANATIONS, NO MARKDOWN, NO TEXT.
Start with {{ and end with }}.

CRITICAL RULES FOR JSON GENERATION:
1. Extract ALL information from the document in the EXACT SEQUENTIAL ORDER it appears in the markdown
2. {'Follow the schema structure provided above' if schema_json else 'Use dynamic field names based on the actual content - DO NOT use any predefined schema or fixed field names'}
3. Create nested structures naturally based on content hierarchy (headers, tables, sections)
4. For tables, preserve all rows and columns exactly as they appear in the markdown
5. Maintain the sequence: if information appears first in the markdown, it should appear first in the JSON
6. If data is missing, use null
7. CRITICAL: Ensure ALL strings in the JSON are properly escaped
8. CRITICAL: Do NOT include any control characters (NULL, backspace, etc) in string values
9. CRITICAL: Replace any newlines inside string values with spaces or \\n escape sequences
10. CRITICAL: Remove trailing commas before }} and ]]
11. CRITICAL: Ensure the response starts with {{ and ends with }}
12. CRITICAL: Do NOT add metadata fields like "document_info", "processed_in_chunks", etc.
13. CRITICAL: Do NOT include markdown code fences or any text outside the JSON
14. CRITICAL: Test the JSON is valid before sending

DOCUMENT CONTENT:
---
{markdown_content}
---

OUTPUT:
Return ONLY the JSON structure (starting with {{ and ending with }}) representing the extracted information in sequential order. No other text."""
        
        return prompt
    
    def _extract_json_from_response(self, response_text: str) -> str:
        """
        ENHANCED: Extract JSON content from response, handling markdown fences and extra text
        """
        response_text = response_text.strip()
        
        # Remove markdown code fences
        if response_text.startswith('```json'):
            response_text = response_text[7:].lstrip()
        elif response_text.startswith('```'):
            response_text = response_text[3:].lstrip()
        
        if response_text.endswith('```'):
            response_text = response_text[:-3].rstrip()
        
        # Find JSON structure (first { to last })
        first_brace = response_text.find('{')
        last_brace = response_text.rfind('}')
        
        if first_brace != -1 and last_brace != -1 and first_brace < last_brace:
            response_text = response_text[first_brace:last_brace + 1]
        
        return response_text
    
    def _validate_json_response(self, response_text: str) -> Dict:
        """
        ENHANCED: Validate and clean JSON response with robust parsing
        """
        try:
            # Extract JSON from response
            json_text = self._extract_json_from_response(response_text)
            
            # First, clean control characters
            cleaned_response = self._clean_json_string(json_text.strip())
            
            # Try parsing normally first
            try:
                parsed_json = json.loads(cleaned_response)
                
                if not isinstance(parsed_json, dict):
                    logger.error("Response is not a valid JSON object")
                    return {
                        "status": "error",
                        "message": "Response is not a JSON object",
                        "raw_content": response_text[:500]
                    }
                
                # Recursively clean all values in the parsed JSON
                parsed_json = self._recursive_clean_json_values(parsed_json)
                logger.info("? Valid JSON received from Gemini")
                return parsed_json
                
            except json.JSONDecodeError as e:
                logger.warning(f"Initial JSON parsing failed: {str(e)[:100]}")
                logger.info("Attempting advanced JSON repair...")
                
                # Try advanced repair
                repaired_json = self._advanced_json_repair(cleaned_response)
                if repaired_json:
                    try:
                        parsed_json = json.loads(repaired_json)
                        if isinstance(parsed_json, dict):
                            parsed_json = self._recursive_clean_json_values(parsed_json)
                            logger.info("? Successfully repaired and validated JSON")
                            return parsed_json
                    except:
                        pass
                
                logger.error(f"JSON parsing failed after repair attempt")
                return {
                    "status": "error",
                    "message": f"JSON repair failed: {str(e)[:100]}",
                    "raw_content": response_text[:500]
                }
        
        except Exception as e:
            logger.error(f"Error validating JSON response: {e}")
            return {
                "status": "error",
                "message": f"Validation error: {str(e)}",
                "raw_content": response_text[:500] if isinstance(response_text, str) else str(response_text)[:500]
            }
    
    def _advanced_json_repair(self, json_str: str) -> str:
        """
        ENHANCED: Perform advanced JSON repair to handle malformed JSON
        """
        try:
            # Remove all newlines within string values
            # This is a critical fix for the error you were seeing
            result = []
            in_string = False
            escape_next = False
            
            for i, char in enumerate(json_str):
                if escape_next:
                    result.append(char)
                    escape_next = False
                    continue
                
                if char == '\\' and in_string:
                    result.append(char)
                    escape_next = True
                    continue
                
                if char == '"' and not escape_next:
                    in_string = not in_string
                    result.append(char)
                    continue
                
                # Replace newlines inside strings with escaped newlines
                if char == '\n' and in_string:
                    result.append('\\n')
                    continue
                
                # Skip control characters
                if in_string and ord(char) < 32 and char not in '\t':
                    continue
                
                result.append(char)
            
            repaired = ''.join(result)
            
            # Remove trailing commas
            repaired = re.sub(r',\s*([}$$])', r'\1', repaired)
            
            # Fix consecutive commas
            repaired = re.sub(r',,+', ',', repaired)
            
            # Ensure proper closing braces
            if repaired.count('{') > repaired.count('}'):
                repaired += '}' * (repaired.count('{') - repaired.count('}'))
            
            return repaired
            
        except Exception as e:
            logger.error(f"Advanced repair failed: {e}")
            return None
    
    async def _call_gemini_api_async(self, prompt: str) -> tuple:
        """
        Call Gemini API asynchronously with retry logic
        
        Returns:
            (response_text, prompt_tokens, response_tokens)
        """
        if not self.model:
            logger.error("Gemini model not initialized")
            return None, 0, 0
        
        for attempt in range(self.max_retries):
            try:
                logger.info(f"Calling Gemini API (attempt {attempt + 1}/{self.max_retries})")
                
                generation_config = genai.types.GenerationConfig(
                    max_output_tokens=self.max_tokens,
                    temperature=self.temperature,
                    top_p=0.8,
                    top_k=40
                )
                
                safety_settings = {
                    HarmCategory.HARM_CATEGORY_HATE_SPEECH: HarmBlockThreshold.BLOCK_ONLY_HIGH,
                    HarmCategory.HARM_CATEGORY_DANGEROUS_CONTENT: HarmBlockThreshold.BLOCK_ONLY_HIGH,
                    HarmCategory.HARM_CATEGORY_SEXUALLY_EXPLICIT: HarmBlockThreshold.BLOCK_ONLY_HIGH,
                    HarmCategory.HARM_CATEGORY_HARASSMENT: HarmBlockThreshold.BLOCK_ONLY_HIGH,
                }
                
                # Run sync generate_content in executor to make it non-blocking
                loop = asyncio.get_event_loop()
                response = await loop.run_in_executor(
                    None,
                    lambda: self.model.generate_content(
                        prompt,
                        generation_config=generation_config,
                        safety_settings=safety_settings
                    )
                )
                
                if response.text:
                    # Extract token usage from response
                    prompt_tokens = 0
                    response_tokens = 0
                    
                    try:
                        # Gemini API provides usage metadata
                        if hasattr(response, 'usage_metadata'):
                            prompt_tokens = response.usage_metadata.prompt_token_count
                            response_tokens = response.usage_metadata.candidates_token_count
                            logger.info(f"?? Gemini tokens - Prompt: {prompt_tokens}, Response: {response_tokens}")
                        else:
                            # Fallback: estimate tokens if metadata not available
                            logger.warning("?? Token metadata not available, using estimation")
                            prompt_tokens = len(prompt.split()) * 1.3
                            response_tokens = len(response.text.split()) * 1.3
                            logger.info(f"?? Estimated tokens - Prompt: {int(prompt_tokens)}, Response: {int(response_tokens)}")
                    except Exception as e:
                        logger.warning(f"Could not extract token usage: {e}, using estimation")
                        prompt_tokens = len(prompt.split()) * 1.3
                        response_tokens = len(response.text.split()) * 1.3
                    
                    # Accumulate tokens
                    self.total_prompt_tokens += int(prompt_tokens)
                    self.total_response_tokens += int(response_tokens)
                    self.total_tokens_used = self.total_prompt_tokens + self.total_response_tokens
                    
                    logger.info(f"?? Running total - Prompt: {self.total_prompt_tokens}, Response: {self.total_response_tokens}, Total: {self.total_tokens_used}")
                    
                    return response.text, int(prompt_tokens), int(response_tokens)
                else:
                    logger.warning("Empty response from Gemini API")
                    
            except Exception as e:
                logger.error(f"Gemini API call failed on attempt {attempt + 1}: {e}")
                if attempt < self.max_retries - 1:
                    await asyncio.sleep(self.retry_delay)
        
        logger.error("Failed to get response from Gemini after all retries")
        return None, 0, 0
    
    def _merge_chunk_results(self, chunk_results: List[Dict]) -> Dict:
        """Merge multiple chunk results into a single JSON object preserving sequential order"""
        if len(chunk_results) == 1:
            # Remove chunk_metadata if present in single chunk
            result = chunk_results[0].copy()
            result.pop('chunk_metadata', None)
            return result
        
        logger.info(f"Merging {len(chunk_results)} chunk results in sequential order...")
        
        # Initialize merged result
        merged_result = {}
        
        # Process chunks in order
        for chunk in chunk_results:
            # Remove chunk_metadata from each chunk
            chunk_data = {k: v for k, v in chunk.items() if k != 'chunk_metadata'}
            
            # Merge each key from the chunk
            for key, value in chunk_data.items():
                if key not in merged_result:
                    # First occurrence of this key
                    merged_result[key] = value
                else:
                    # Key already exists, need to merge
                    existing_value = merged_result[key]
                    
                    # If both are lists, extend
                    if isinstance(existing_value, list) and isinstance(value, list):
                        merged_result[key].extend(value)
                    # If both are dicts, merge recursively
                    elif isinstance(existing_value, dict) and isinstance(value, dict):
                        merged_result[key] = self._merge_dicts(existing_value, value)
                    # Otherwise, keep the first value (already have data for this field)
                    else:
                        pass
        
        logger.info("Successfully merged chunk results in sequential order")
        return merged_result
    
    def _merge_dicts(self, dict1: Dict, dict2: Dict) -> Dict:
        """Recursively merge two dictionaries, extending lists"""
        result = dict1.copy()
        
        for key, value in dict2.items():
            if key in result:
                if isinstance(result[key], list) and isinstance(value, list):
                    result[key].extend(value)
                elif isinstance(result[key], dict) and isinstance(value, dict):
                    result[key] = self._merge_dicts(result[key], value)
                # Otherwise keep the first value
            else:
                result[key] = value
        
        return result
    
    async def generate_json_from_markdown_async(self, markdown_content: str, document_type: str, 
                                                 schema_json: Optional[Dict] = None) -> tuple:
        """
        ?? UPDATED: Generate JSON structure from markdown using Gemini with optional schema
        
        Args:
            markdown_content: Markdown text to process
            document_type: Type of document being processed
            schema_json: Optional schema dictionary from database
        
        Returns:
            (json_output, total_prompt_tokens, total_response_tokens, total_tokens)
        """
        # Reset token counters at start of new request
        self.reset_token_counters()
        
        if not self.enabled:
            logger.warning("Gemini is not enabled, returning empty JSON structure")
            return {"status": "disabled", "message": "JSON generation not available"}, 0, 0, 0
        
        try:
            content_length = len(markdown_content)
            logger.info(f"Processing markdown content: {content_length} characters")
            logger.info(f"?? Document Type: {document_type}")
            
            if schema_json:
                logger.info(f"?? Using provided schema with {len(schema_json)} fields")
            else:
                logger.info(f"?? No schema provided - using dynamic extraction")
            
            # Use Chonkie for intelligent chunking if enabled
            if config.chunking_enabled and chunker is not None:
                logger.info(f"?? Using Chonkie RecursiveChunker for intelligent splitting...")
                logger.info(f"?? Markdown size: {len(markdown_content)} characters")
                
                try:
                    chunks = chunker(markdown_content)
                    chunk_count = len(chunks)
                    
                    logger.info(f"? ?? ? CHUNKING SUCCESSFUL: Created {chunk_count} chunks from markdown ? ?? ?")
                    logger.info(f"?? Chunk breakdown:")
                    for i, chunk in enumerate(chunks, 1):
                        logger.info(f"   Chunk {i}/{chunk_count}: {len(chunk.text)} chars ({chunk.token_count} tokens)")
                    
                    if chunk_count == 1:
                        # Single chunk - process as single document
                        logger.info("Processing as single document (1 chunk)...")
                        prompt = self._create_extraction_prompt(chunks[0].text, document_type, schema_json)
                        response_text, prompt_tokens, response_tokens = await self._call_gemini_api_async(prompt)
                        
                        if not response_text:
                            return {"status": "error", "message": "No response from Gemini"}, 0, 0, 0
                        
                        json_result = self._validate_json_response(response_text)
                        return json_result, self.total_prompt_tokens, self.total_response_tokens, self.total_tokens_used
                    
                    else:
                        # Multiple chunks - process all in parallel
                        logger.info(f"? Processing {chunk_count} chunks in PARALLEL...")
                        
                        # Create all prompts
                        tasks = []
                        for i, chunk in enumerate(chunks, 1):
                            logger.info(f"Preparing chunk {i}/{chunk_count} ({chunk.token_count} tokens, {len(chunk.text)} chars)...")
                            prompt = self._create_extraction_prompt(
                                chunk.text,
                                document_type,
                                schema_json,
                                is_chunk=True,
                                chunk_num=i,
                                total_chunks=chunk_count
                            )
                            tasks.append(self._call_gemini_api_async(prompt))
                        
                        # Execute all Gemini API calls in parallel
                        logger.info(f"?? Executing {len(tasks)} Gemini API calls concurrently...")
                        responses = await asyncio.gather(*tasks)
                        
                        # Process responses
                        chunk_results = []
                        for i, (response_text, prompt_tokens, response_tokens) in enumerate(responses, 1):
                            if not response_text:
                                logger.error(f"Failed to get response for chunk {i}")
                                continue
                            
                            chunk_json = self._validate_json_response(response_text)
                            if chunk_json and chunk_json.get("status") != "error":
                                chunk_results.append(chunk_json)
                            else:
                                logger.error(f"Failed to validate JSON for chunk {i}")
                        
                        if not chunk_results:
                            logger.error("No valid chunks were processed")
                            return {"status": "error", "message": "No valid chunks processed"}, self.total_prompt_tokens, self.total_response_tokens, self.total_tokens_used
                        
                        # Merge chunk results in sequential order
                        merged_result = self._merge_chunk_results(chunk_results)
                        return merged_result, self.total_prompt_tokens, self.total_response_tokens, self.total_tokens_used
                
                except Exception as e:
                    logger.error(f"? CHONKIE CHUNKING FAILED ?", exc_info=True)
                    logger.warning("?? FALLING BACK to single document (no chunking)")
                    
                    # Fallback to single document processing
                    prompt = self._create_extraction_prompt(markdown_content, document_type, schema_json)
                    response_text, prompt_tokens, response_tokens = await self._call_gemini_api_async(prompt)
                    
                    if not response_text:
                        return {"status": "error", "message": "No response from Gemini"}, 0, 0, 0
                    
                    json_result = self._validate_json_response(response_text)
                    return json_result, self.total_prompt_tokens, self.total_response_tokens, self.total_tokens_used
            
            else:
                # Chunking disabled - process as single document
                logger.info("?? Processing as single document (chunking disabled)...")
                prompt = self._create_extraction_prompt(markdown_content, document_type, schema_json)
                response_text, prompt_tokens, response_tokens = await self._call_gemini_api_async(prompt)
                
                if not response_text:
                    return {"status": "error", "message": "No response from Gemini"}, 0, 0, 0
                
                json_result = self._validate_json_response(response_text)
                return json_result, self.total_prompt_tokens, self.total_response_tokens, self.total_tokens_used
        
        except Exception as e:
            logger.error(f"Error generating JSON from Gemini: {e}", exc_info=True)
            return {"status": "error", "message": str(e)}, self.total_prompt_tokens, self.total_response_tokens, self.total_tokens_used

# Initialize Gemini JSON generator
gemini_generator = GeminiJSONGenerator()

# ============================================================================
# MINERU PROCESSOR CLASS (Official API Integration - Processes Entire PDF)
# ============================================================================
class MinerUProcessor:
    """MinerU processor using official Python API with vlm-vllm-engine backend only"""
    
    def __init__(self):
        self.backend = "vllm-engine"  # Hard-coded to vllm-engine only
        logger.info("?? MinerU Processor initialized with vlm-vllm-engine backend")
    
    def process_pdf(self, pdf_bytes: bytes, filename: str) -> Tuple[bool, str, int, str]:
        """
        Process entire PDF using official MinerU Python API (processes all pages at once)
        
        Args:
            pdf_bytes: PDF file bytes
            filename: Original filename
        
        Returns:
            (success, markdown_content, page_count, error_message)
        """
        temp_output_dir = None
        try:
            logger.info(f"?? Starting MinerU VLM Engine processing for: {filename}")
            logger.info(f"?? PDF size: {len(pdf_bytes)} bytes")
            
            # Create temporary output directory
            temp_output_dir = tempfile.mkdtemp(prefix='mineru_pdf_')
            
            # Convert PDF bytes using official API
            logger.info("?? Converting PDF bytes...")
            converted_pdf_bytes = convert_pdf_bytes_to_bytes_by_pypdfium2(pdf_bytes, 0, None)
            
            # Prepare environment
            file_stem = Path(filename).stem
            local_image_dir, local_md_dir = prepare_env(str(temp_output_dir), file_stem, "vlm")
            
            # Create image writer
            image_writer = FileBasedDataWriter(local_image_dir)
            
            # Set GPU environment
            os.environ['CUDA_VISIBLE_DEVICES'] = str(config.mineru_gpu_id)
            logger.info(f"?? Running on GPU {config.mineru_gpu_id}")
            
            logger.info("?? Processing entire PDF with MinerU VLM Engine (single model load)...")
            
            # Call VLM doc_analyze with official API - processes ENTIRE PDF at once
            middle_json, infer_result = vlm_doc_analyze(
                converted_pdf_bytes,
                backend=self.backend,
                image_writer=image_writer,
                gpu_memory_utilization=0.6,
                max_num_seqs=8,
                enforce_eager=True
            )
            
            # Generate markdown from middle_json
            pdf_info = middle_json["pdf_info"]
            image_dir = str(os.path.basename(local_image_dir))
            md_content = union_make(pdf_info, MakeMode.MM_MD, image_dir)
            
            # Get page count from pdf_info
            if isinstance(pdf_info, list):
                page_count = len(pdf_info)
            else:
                page_count = len(pdf_info.get("pages", []))
            
            logger.info(f"? MinerU extraction successful: {len(md_content)} characters from {page_count} pages")
            logger.info(f"? Model loaded ONCE for entire PDF (efficient processing)")

            return True, md_content, page_count, None
            
        except Exception as e:
            logger.error(f"? MinerU execution error: {e}", exc_info=True)
            return False, None, 0, f"MinerU error: {str(e)}"
        
        finally:
            # Clean up temporary output directory
            if temp_output_dir and os.path.exists(temp_output_dir):
                try:
                    shutil.rmtree(temp_output_dir)
                    logger.debug("Cleaned up temp output dir")
                except Exception as e:
                    logger.warning(f"Failed to clean up temp output dir: {e}")

    def process_image(self, image_bytes: bytes, filename: str, file_extension: str) -> Tuple[bool, str, int, str]:
        """
        Process a single image by converting to PDF first, then using MinerU VLM engine
    
        Args:
            image_bytes: Image file bytes
            filename: Original filename
            file_extension: File extension (.jpg, .png, etc.)
    
        Returns:
            (success, markdown_content, page_count, error_message)
        """
        temp_output_dir = None
        temp_pdf_path = None
    
        try:
            logger.info(f"??? Starting image processing: {filename}")
            logger.info(f"?? Image size: {len(image_bytes)} bytes")
            logger.info(f"?? Format: {file_extension}")
        
            # ? STEP 1: Convert image to PDF
            logger.info("?? Converting image to PDF format...")
        
            # Open image with PIL
            image = Image.open(io.BytesIO(image_bytes))
        
            # Convert to RGB if needed (for JPEG compatibility)
            if image.mode in ('RGBA', 'LA', 'P'):
                background = Image.new('RGB', image.size, (255, 255, 255))
                if image.mode == 'P':
                    image = image.convert('RGBA')
                background.paste(image, mask=image.split()[-1] if image.mode in ('RGBA', 'LA') else None)
                image = background
            elif image.mode != 'RGB':
                image = image.convert('RGB')
        
            # Create temporary PDF
            temp_output_dir = tempfile.mkdtemp(prefix="mineru_image_")
            temp_pdf_path = os.path.join(temp_output_dir, "converted.pdf")
        
            # Save as PDF
            image.save(temp_pdf_path, "PDF", resolution=100.0)
        
            # Read PDF bytes
            with open(temp_pdf_path, 'rb') as f:
                pdf_bytes = f.read()
        
            logger.info(f"? Image converted to PDF: {len(pdf_bytes)} bytes")
        
            # ? STEP 2: Process PDF with MinerU (same as PDF processing)
            logger.info("?? Processing converted PDF with MinerU VLM Engine...")

            prepare_env(temp_output_dir, filename, "auto")
            # Create image writer
            local_image_dir = os.path.join(temp_output_dir, "images")
            os.makedirs(local_image_dir, exist_ok=True)
            image_writer = FileBasedDataWriter(local_image_dir)

            
            # Process PDF with VLM
            middle_json, infer_result = vlm_doc_analyze(
                pdf_bytes,
                backend=self.backend,
                gpu_memory_utilization=0.6,
                image_writer=image_writer,
                max_num_seqs=8,
                enforce_eager=True
            )
        
            # Generate markdown from result
            pdf_info = middle_json["pdf_info"]
            md_content = union_make(pdf_info, MakeMode.MM_MD, local_image_dir)
        
            logger.info(f"? Image processing successful: {len(md_content)} characters")

            return True, md_content, 1, None  # page_count = 1 for images
        
        except Exception as e:
            logger.error(f"? Image processing error: {e}", exc_info=True)
            return False, None, 0, f"Image processing error: {str(e)}"
        
        finally:
            # Cleanup temporary files
            if temp_pdf_path and os.path.exists(temp_pdf_path):
                try:
                    os.remove(temp_pdf_path)
                except Exception as e:
                    logger.warning(f"Failed to remove temp PDF: {e}")
        
            if temp_output_dir and os.path.exists(temp_output_dir):
                try:
                    shutil.rmtree(temp_output_dir)
                except Exception as e:
                    logger.warning(f"Failed to remove temp directory: {e}")

# Initialize MinerU processor
mineru_processor = MinerUProcessor()

# ============================================================================
# FASTAPI APPLICATION
# ============================================================================
app = FastAPI(
    title="MinerU OCR API (Official API - Efficient PDF Processing)",
    description="PDF to Markdown extraction with official MinerU API (processes entire PDF at once) + Chonkie chunking + JSON output with schema support + File storage (local/S3)",
    version="5.0.0",
    docs_url="/ocr/docs",
    redoc_url="/ocr/redoc",
    openapi_url="/ocr/openapi.json"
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
    """Server startup event."""
    logger.info("=" * 60)
    logger.info("MINERU OCR SERVER STARTED (OFFICIAL API - EFFICIENT MODE)")
    logger.info("=" * 60)
    logger.info("? Server ready for processing!")
    logger.info(f"?? MinerU Backend: vlm-vllm-engine (Official API)")
    logger.info(f"? Processing Mode: Entire PDF at once (model loads once)")
    logger.info(f"?? JSON generation: {'ENABLED' if gemini_generator.enabled else 'DISABLED'}")
    logger.info("?? Chunking Configuration:")
    logger.info(f"   ? Enabled: {config.chunking_enabled}")
    logger.info(f"   ?? Chunk size: {config.chunk_size} chars")
    logger.info(f"   ?? Chunk overlap: {config.chunk_overlap} chars")
    logger.info(f"   ?? Chunker status: {'? READY' if chunker is not None else '? FAILED TO INITIALIZE'}")
    logger.info("=" * 60)
    logger.info(f"?? GPU Device: {config.mineru_device}")
    logger.info(f"?? GPU ID: {config.mineru_gpu_id}")
    logger.info("? GPU Support: CUDA (Expected 2-4x speedup)")
    logger.info("=" * 60)
    logger.info("?? JWT Authentication: ENABLED")
    logger.info("?? Mandatory Fields: PDF file + document_type")
    logger.info("?? Schema Support: Lookup from document_types table or dynamic schema_json")
    logger.info("=" * 60)
    logger.info(f"?? Storage: {config.storage_type.upper()}")
    if config.storage_type == 'local':
        logger.info(f"?? Local Path: {config.local_base_path}")
    logger.info("?? Timestamped Filenames: ENABLED")
    logger.info("=" * 60)

@app.get("/")
def root():
    """Root endpoint with API information."""
    return {
        "service": "MinerU OCR API (Official API - Efficient Mode)",
        "version": "5.0.0",
        "status": "running",
        "processing_mode": "entire_pdf_at_once",
        "chunking_enabled": config.chunking_enabled,
        "mineru_backend": "vlm-vllm-engine",
        "api_type": "Official Python API",
        "json_generation": "enabled" if gemini_generator.enabled else "disabled",
        "authentication": "JWT token required",
        "mandatory_fields": ["file (PDF)", "document_type (text)"],
        "optional_fields": ["schema_json (JSON string)"],
        "schema_support": "database_lookup_or_dynamic",
        "storage_type": config.storage_type.upper(),
        "timestamped_filenames": "enabled",
        "endpoints": {
            "health": "/health",
            "ocr_pdf": "/ocr/pdf",
            "models": "/v1/models",
            "docs": "/docs"
        }
    }

@app.get("/health")
def health():
    """Health check endpoint."""
    return {
        "status": "healthy",
        "ocr_engine": "MinerU 2.6.4 (Official API)",
        "backend": "vlm-vllm-engine",
        "processing_mode": "entire_pdf_at_once",
        "model_loading": "once_per_pdf",
        "chunking_enabled": config.chunking_enabled,
        "supported_formats": ["pdf", "jpg", "jpeg", "png", "webp", "bmp"],
        "output_format": "markdown + json",
        "json_generation": "enabled" if gemini_generator.enabled else "disabled",
        "authentication": "JWT token required",
        "mandatory_fields": ["file", "document_type"],
        "optional_fields": ["schema_json"],
        "schema_support": "database_lookup_or_dynamic",
        "storage_type": config.storage_type.upper(),
        "timestamped_filenames": "enabled"
    }

def generate_unique_request_id() -> str:
    """
    Generate a unique random alphanumeric request ID
    Format: 22 characters (URL-safe base64 encoded)
    Example: vdnk3K0tYnnFu7XVd4HRKQ
    """
    random_bytes = secrets.token_bytes(16)
    request_id = base64.urlsafe_b64encode(random_bytes).decode('utf-8').rstrip('=')
    return request_id

@app.post("/ocr/pdf")
async def ocr_pdf(
    file: UploadFile = File(...),
    document_type: str = Form(...),
    schema_json: Optional[str] = Form(None),
    authorization: Optional[str] = Header(None)
):
    """
    ?? UPDATED: Process PDF with document_type and optional schema lookup/dynamic schema
    + Queue-based sequential processing (no concurrent requests)
    + ?? NEW: Store file to local/S3 storage with timestamped filename
    + ?? NEW: Return file_path in metadata
    
    Mandatory Parameters:
    - file: PDF file to process
    - document_type: Type of document (e.g., "Invoice", "Receipt", "Contract", etc.)
    
    Optional Parameters:
    - schema_json: JSON string with custom schema (if not found in database)
    
    Optional (extracted from JWT):
    - user_id: Automatically extracted from Authorization header
    
    Schema Resolution Logic:
    1. If user_id is present:
       - Check document_types table for matching (document_type, user_id)
       - If found ? fetch schema from document_schemas table
       - If not found ? use dynamic schema_json (if provided)
    2. If user_id is NOT present:
       - Use dynamic schema_json (if provided)
       - Otherwise ? dynamic extraction without predefined schema
    
    New Features:
    - Tracks user_id from JWT token
    - Saves request_id for all PDF uploads
    - ? REMOVED: document_type no longer stored in processed_files table
    - ?? Schema lookup from document_types + document_schemas tables
    - ?? Support for dynamic schema_json parameter
    - ?? Queue-based sequential processing (one request at a time)
    - ?? NEW: File storage (local/S3) with timestamped filename
    - ?? NEW: file_path stored in database and returned in response
    """
    temp_pdf_path = None
    request_id = None
    timestamped_filename = None
    file_path = None
    
    try:
        # ?? STEP 0: Generate request ID and add to queue
        request_id = generate_unique_request_id()
        
        # ?? Add request to queue
        with queue_lock:
            ocr_queue.append(request_id)
            queue_position = len(ocr_queue)
        
        logger.info(f"?? Request {request_id} added to queue (Position: {queue_position})")
        
        # ?? Wait until this request is at the front of queue
        while True:
            with queue_lock:
                if ocr_queue and ocr_queue[0] == request_id:
                    # This request is now at front - can proceed
                    break
            
            # Wait before checking again
            await asyncio.sleep(0.5)  # Check every 500ms
        
        # ?? Acquire processing lock
        with ocr_processing_lock:
            logger.info(f"?? Processing started for request {request_id}")
            
            # Validate file upload
            if not file.filename:
                return JSONResponse(
                    status_code=400,
                    content={"success": False, "error": "No filename provided"}
                )
            
            # ? NEW: Support both PDF and images
            file_extension = Path(file.filename).suffix.lower()
            supported_formats = {'.pdf', '.jpg', '.jpeg', '.png', '.webp', '.bmp'}

            if file_extension not in supported_formats:
                return JSONResponse(
                    status_code=400,
                    content={
                        "success": False, 
                        "error": f"Unsupported file format. Supported: PDF, JPG, JPEG, PNG, WEBP, BMP"
                    }
                )
            
            # Validate document_type
            if not document_type or not document_type.strip():
                return JSONResponse(
                    status_code=400,
                    content={"success": False, "error": "document_type is required"}
                )
            document_type = document_type.lower()
            
            # ?? Generate timestamped filename
            timestamped_filename = generate_timestamped_filename(file.filename)
            logger.info(f"?? Generated timestamped filename: {file.filename} ? {timestamped_filename}")
            
            # Extract user_id from JWT token (optional - but if provided, must be valid)
            user_id = None
            if authorization:
                token_data = verify_jwt_token(authorization)
                if token_data:
                    user_id = token_data.get('user_id')
                    logger.info(f"?? Authenticated user_id: {user_id}")
                else:
                    # ? Token provided but invalid/expired ? Return 401 error
                    logger.error("? Invalid or expired JWT token")
                    return JSONResponse(
                        status_code=401,
                        content={
                        "success": False,
                        "error": "Invalid or expired token",
                        "message": "Authentication failed. Please login again."
                        }
                    )
            else:
                # ?? No token provided ? Allow anonymous upload (for SFTP compatibility)
                logger.info("?? No authorization header - processing without user_id")

            
            # ?? SCHEMA RESOLUTION LOGIC
            resolved_schema = None
            schema_source = "none"
            
            # Parse dynamic schema_json if provided
            dynamic_schema = None
            if schema_json:
                try:
                    dynamic_schema = json.loads(schema_json)
                    logger.info(f"?? Received dynamic schema_json with {len(dynamic_schema)} fields")
                except json.JSONDecodeError as e:
                    logger.error(f"? Invalid schema_json format: {e}")
                    return JSONResponse(
                        status_code=400,
                        content={"success": False, "error": f"Invalid schema_json format: {str(e)}"}
                    )
            
            # Case 1: User is authenticated ? Check database for schema
            if user_id:
                logger.info(f"?? Looking up document_type '{document_type}' for user_id: {user_id}")
                
                # Get doc_type_id from document_types table
                doc_type_id = get_document_type_id(document_type, user_id)
                
                if doc_type_id:
                    # Found in database ? fetch schema
                    logger.info(f"? Found doc_type_id: {doc_type_id} in database")
                    resolved_schema = get_schema_for_document_type(doc_type_id)
                    
                    if resolved_schema:
                        schema_source = "database"
                        logger.info(f"? Using schema from database (doc_type_id: {doc_type_id})")
                    else:
                        logger.info(f"?? No schema found in database for doc_type_id: {doc_type_id}")
                        if dynamic_schema:
                            resolved_schema = dynamic_schema
                            schema_source = "dynamic_parameter"
                            logger.info(f"? Using dynamic schema from schema_json parameter")
                        else:
                            schema_source = "none"
                            logger.info(f"?? No schema available - using dynamic extraction")
                else:
                    # Not found in database ? use dynamic schema if provided
                    logger.info(f"?? Document type '{document_type}' not found in database")
                    if dynamic_schema:
                        resolved_schema = dynamic_schema
                        schema_source = "dynamic_parameter"
                        logger.info(f"? Using dynamic schema from schema_json parameter")
                    else:
                        schema_source = "none"
                        logger.info(f"?? No schema available - using dynamic extraction")
            
            # Case 2: User NOT authenticated ? use dynamic schema only
            else:
                logger.info(f"?? No user authentication - skipping database lookup")
                if dynamic_schema:
                    resolved_schema = dynamic_schema
                    schema_source = "dynamic_parameter"
                    logger.info(f"? Using dynamic schema from schema_json parameter")
                else:
                    schema_source = "none"
                    logger.info(f"?? No schema available - using dynamic extraction")
            
            logger.info("=" * 60)
            logger.info(f"NEW REQUEST: {timestamped_filename}")
            logger.info(f"Request ID: {request_id}")
            logger.info(f"Document Type: {document_type}")
            logger.info(f"User ID: {user_id if user_id else 'Not authenticated'}")
            logger.info(f"Schema Source: {schema_source}")
            logger.info(f"Schema Available: {'Yes' if resolved_schema else 'No (dynamic extraction)'}")
            logger.info(f"Processing Mode: Entire PDF at once (efficient)")
            logger.info(f"MinerU Backend: vlm-vllm-engine (Official API)")
            logger.info(f"Storage Type: {config.storage_type.upper()}")
            logger.info("=" * 60)
            
            # Read uploaded file with size limit (50 MB)
            max_size = 50 * 1024 * 1024
            contents = bytearray()
            chunk_size = 1024 * 1024
            
            try:
                while True:
                    chunk = await file.read(chunk_size)
                    if not chunk:
                        break
                    contents.extend(chunk)
                    if len(contents) > max_size:
                        return JSONResponse(
                            status_code=413,
                            content={
                                "success": False,
                                "error": "File size exceeds maximum allowed size of 50 MB",
                                "request_id": request_id
                            }
                        )
            except Exception as e:
                logger.error(f"Error reading uploaded file: {e}", exc_info=True)
                return JSONResponse(
                    status_code=400,
                    content={
                        "success": False,
                        "error": f"Failed to read uploaded file: {str(e)}",
                        "request_id": request_id
                    }
                )
            
            file_bytes = bytes(contents)
            file_size_mb = len(file_bytes) / 1024 / 1024
            logger.info(f"File size: {file_size_mb:.2f} MB")
            
            # ?? NEW: Store file to local/S3 storage BEFORE processing
            logger.info(f"?? Storing file to {config.storage_type.upper()} storage...")
            file_path = storage_manager.store_file(file_bytes, timestamped_filename)
            
            if file_path:
                logger.info(f"? File stored successfully: {file_path}")
            else:
                logger.warning("?? File storage failed, continuing without file_path")
            
            # START TOTAL PROCESSING TIMER
            import time
            total_start_time = time.time()
            
            # STEP 1: Process PDF or Image with MinerU
            logger.info("=" * 60)

            # ? NEW: Check if file is PDF or image
            if file_extension == '.pdf':
                logger.info("STEP 1/3: Processing entire PDF with MinerU Official API...")
                logger.info("?? Model will load ONCE for the entire PDF")
        
                success, markdown_content, page_count, error = await asyncio.get_event_loop().run_in_executor(
                    None,
                    lambda: mineru_processor.process_pdf(file_bytes, timestamped_filename)
                )
            else:
                # ? NEW: Process as image
                logger.info(f"STEP 1/3: Processing image ({file_extension}) with MinerU Official API...")
        
                success, markdown_content, page_count, error = await asyncio.get_event_loop().run_in_executor(
                    None,
                    lambda: mineru_processor.process_image(file_bytes, timestamped_filename, file_extension)
                )

            if not success:
                logger.error(f"? Processing failed: {error}")
        
                # ?? Store failure in database (WITHOUT document_type, WITH file_path)
                if db_storage and user_id:
                    try:
                        db_storage.store_ocr_result(
                            file_name=timestamped_filename,
                            markdown_output="",
                            json_output={},
                            page_count=0,
                            processing_duration=time.time() - total_start_time,
                            token_usage=0,
                            unique_id=None,
                            error_details=error,
                            request_id=request_id,
                            user_id=user_id,
                            file_path=file_path
                        )
                        logger.info("?? Error details stored in database")
                    except Exception as db_error:
                        logger.error(f"Failed to store error in database: {db_error}")
                
                return JSONResponse(
                    status_code=500,
                    content={
                        "success": False,
                        "error": error,
                        "request_id": request_id,
                        "file_path": file_path
                    }
                )
            
            logger.info(f"? PDF processing complete")
            logger.info(f"?? Processed {page_count} pages with single model load")
            
            # STEP 2: Generate JSON from Markdown with schema (with token tracking)
            logger.info(f"[STEP 2/3] Generating JSON from markdown (tracking Gemini tokens)...")
            logger.info(f"Markdown length: {len(markdown_content)} characters")
            logger.info(f"Schema: {schema_source}")
            
            # ?? UPDATED: Pass resolved_schema to Gemini generator
            json_output, gemini_prompt_tokens, gemini_response_tokens, gemini_total_tokens = \
                await gemini_generator.generate_json_from_markdown_async(
                    markdown_content, 
                    document_type,
                    schema_json=resolved_schema
                )
            
            logger.info("? JSON generation complete")
            logger.info(f"?? Gemini Token Usage:")
            logger.info(f"   ?? Prompt tokens: {gemini_prompt_tokens}")
            logger.info(f"   ?? Response tokens: {gemini_response_tokens}")
            logger.info(f"   ?? Total tokens: {gemini_total_tokens}")
            
            # END TOTAL PROCESSING TIMER
            total_processing_time = time.time() - total_start_time
            
            # STEP 3: Store results in database with GEMINI tokens and user_id (NO document_type, WITH file_path)
            if db_storage:
                try:
                    # ?? UPDATED: Store WITHOUT document_type column, WITH file_path
                    logger.info(f"[STEP 3/3] Storing results in database...")
                    logger.info(f"   ?? Request ID: {request_id}")
                    logger.info(f"   ?? User ID: {user_id if user_id else 'None'}")
                    logger.info(f"   ?? Gemini Tokens: {gemini_total_tokens}")
                    logger.info(f"   ?? File Path: {file_path}")
                    logger.info(f"   ? document_type: NOT stored in processed_files (removed)")
                    
                    stored = db_storage.store_ocr_result(
                        file_name=timestamped_filename,
                        markdown_output=markdown_content,
                        json_output=json_output,
                        page_count=page_count,
                        processing_duration=total_processing_time,
                        token_usage=gemini_total_tokens,
                        unique_id=None,
                        error_details=None,
                        request_id=request_id,
                        user_id=user_id,
                        file_path=file_path
                        # ? REMOVED: document_type parameter
                    )
                    
                    if stored:
                        logger.info(f"? Results stored in database successfully")
                        logger.info(f"   ?? request_id: {request_id}")
                        logger.info(f"   ?? user_id: {user_id if user_id else 'None'}")
                        logger.info(f"   ?? file_path: {file_path}")
                    else:
                        logger.warning("?? Failed to store results in database")
                
                except Exception as e:
                    logger.error(f"? Database storage error: {e}")
                    # Continue anyway - don't fail the request
            else:
                logger.warning("?? Database storage not available")
            
            # Return final results with token breakdown and file_path
            logger.info("=" * 60)
            logger.info("? PROCESSING COMPLETE")
            logger.info(f"Request ID: {request_id}")
            logger.info(f"Filename: {timestamped_filename}")
            logger.info(f"Original Filename: {file.filename}")
            logger.info(f"Document Type: {document_type}")
            logger.info(f"Schema Source: {schema_source}")
            logger.info(f"User ID: {user_id if user_id else 'Not authenticated'}")
            logger.info(f"Pages: {page_count}")
            logger.info(f"Total processing time: {total_processing_time:.2f}s")
            logger.info(f"Backend: vlm-vllm-engine (Official API)")
            logger.info(f"Markdown length: {len(markdown_content)} characters")
            logger.info(f"?? BILLING INFO - Gemini Tokens Used: {gemini_total_tokens}")
            logger.info(f"   ?? Prompt: {gemini_prompt_tokens} | ?? Response: {gemini_response_tokens}")
            logger.info(f"?? File Path: {file_path}")
            logger.info("=" * 60)
            
            # ?? UPDATED: Return response with schema information and file_path
            return {
                "success": True,
                "request_id": request_id,
                "markdown": markdown_content,
                "json_output": json_output,
                "metadata": {
                    "request_id": request_id,
                    "user_id": user_id,
                    "document_type": document_type,
                    "schema_source": schema_source,
                    "schema_available": resolved_schema is not None,
                    "ocr_engine": "MinerU 2.6.4",
                    "backend": "vlm-vllm-engine",
                    "api_type": "Official Python API",
                    "processing_mode": "entire_pdf_at_once",
                    "model_loads": 1,
                    "filename": timestamped_filename,
                    "original_filename": file.filename,
                    "file_size_mb": round(file_size_mb, 2),
                    "output_format": "markdown + json",
                    "markdown_length": len(markdown_content),
                    "page_count": page_count,
                    "processing_time_seconds": round(total_processing_time, 2),
                    "chunking_enabled": config.chunking_enabled,
                    "json_generation_enabled": gemini_generator.enabled,
                    "storage_type": config.storage_type.upper(),
                    "file_path": file_path,
                    # ?? NEW: Detailed Gemini token breakdown for billing
                    "token_usage": {
                        "gemini_prompt_tokens": gemini_prompt_tokens,
                        "gemini_response_tokens": gemini_response_tokens,
                        "gemini_total_tokens": gemini_total_tokens,
                        "billing_note": "Tokens used from your Gemini project"
                    }
                }
            }
    
    except Exception as e:
        logger.error(f"Unexpected error in OCR PDF processing: {e}", exc_info=True)
        return JSONResponse(
            status_code=500,
            content={
                "success": False,
                "error": f"Unexpected error: {str(e)}",
                "request_id": request_id if 'request_id' in locals() else None,
                "file_path": file_path if 'file_path' in locals() else None
            }
        )
    
    finally:
        # ?? NEW: Remove request from queue
        if request_id:
            with queue_lock:
                if ocr_queue and ocr_queue[0] == request_id:
                    ocr_queue.popleft()
                    logger.info(f"? Request {request_id} removed from queue")

@app.get("/v1/models")
def list_models():
    """List available models (OpenAI-compatible endpoint)."""
    return {
        "object": "list",
        "data": [
            {
                "id": "mineru-vlm-vllm-engine-efficient",
                "object": "model",
                "created": 1234567890,
                "owned_by": "opendatalab",
                "description": "MinerU 2.6.4 PDF extraction with Official Python API (vlm-vllm-engine), processes entire PDF at once (single model load), Chonkie chunking, and JSON output. Supports document_type with schema lookup from database or dynamic schema_json parameter. Includes file storage (local/S3) with timestamped filenames."
            }
        ]
    }

# ============================================================================
# MAIN ENTRY POINT
# ============================================================================
if __name__ == "__main__":
    logger.info("=" * 60)
    logger.info("STARTING MINERU OCR SERVER (OFFICIAL API - EFFICIENT MODE)")
    logger.info("=" * 60)
    logger.info("Server will be available at: http://0.0.0.0:8000")
    logger.info("API documentation at: http://0.0.0.0:8000/docs")
    logger.info(f"MinerU Backend: vlm-vllm-engine (Official Python API)")
    logger.info(f"Processing Mode: Entire PDF at once (model loads once)")
    logger.info(f"Chunking: {'ENABLED' if config.chunking_enabled else 'DISABLED'}")
    logger.info(f"JSON generation: {'ENABLED' if gemini_generator.enabled else 'DISABLED'}")
    logger.info("=" * 60)
    logger.info("?? JWT Authentication: ENABLED")
    logger.info("?? Mandatory Fields: PDF file + document_type")
    logger.info("?? Optional Fields: schema_json (JSON string)")
    logger.info("?? Request ID: Auto-generated for all uploads")
    logger.info("?? User ID: Extracted from JWT token")
    logger.info("?? Schema Support: Database lookup or dynamic parameter")
    logger.info("? REMOVED: document_type from processed_files table")
    logger.info("=" * 60)
    logger.info(f"?? Storage Type: {config.storage_type.upper()}")
    if config.storage_type == 'local':
        logger.info(f"?? Local Storage Path: {config.local_base_path}")
    logger.info("?? Timestamped Filenames: ENABLED (format: filename_HHMMSS.ext)")
    logger.info("?? File Path: Stored in database and returned in response")
    logger.info("=" * 60)
    
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000,
        log_level="info"
    )