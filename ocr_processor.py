#!/usr/bin/env python3

"""
DeepSeek OCR Processor Integration

This module integrates with the existing DeepSeek OCR infrastructure to process
documents and convert them to Markdown format using the Gundam model configuration.

UPDATED: Added request_id tracking and proper JWT token forwarding
? REMOVED: document_type parameter (no longer stored in database)
?? NEW: Added file_path parameter for local/S3 storage location
"""

import io
import json
import logging
import requests
import tempfile
import time
import os
import uuid
from pathlib import Path
from typing import Optional, Dict, Any, List
from datetime import datetime

try:
    from token_counter import calculate_tokens
except ImportError:
    def calculate_tokens(text: str) -> int:
        return len(text.split())

logger = logging.getLogger(__name__)

class DeepSeekOCRProcessor:
    def __init__(self, config_manager, jwt_token: Optional[str] = None):
        self.config = config_manager
        self.api_base_url = config_manager.get('mineru_project.api_base_url', 'http://localhost:8000')
        self.timeout = config_manager.get('mineru_project.timeout_seconds', 300)
        self.max_retries = config_manager.get('mineru_project.max_retries', 3)
        self.retry_delay = config_manager.get('mineru_project.retry_delay_seconds', 5)
        self.prompt = config_manager.get('mineru_project.model_config.prompt', '\n<|grounding|>Convert the document to markdown.')
        self.jwt_token = jwt_token
        
        logger.info(f"Initializing DeepSeekOCRProcessor with base URL: {self.api_base_url}")
        logger.info(f"JWT Authentication: {'ENABLED' if jwt_token else 'DISABLED'}")
        
        if not self._test_api_connection():
            logger.warning("?? DeepSeek OCR API is not accessible during initialization")
        else:
            logger.info("? DeepSeek OCR API connection verified")
    
    def _get_headers(self) -> Dict[str, str]:
        """Get request headers with JWT token if available"""
        headers = {}
        if self.jwt_token:
            headers['Authorization'] = f'Bearer {self.jwt_token}'
        return headers
    
    def _test_api_connection(self) -> bool:
        """Test connection to OCR API"""
        try:
            logger.info(f"Testing connection to DeepSeek OCR API at {self.api_base_url}")
            response = requests.get(f"{self.api_base_url}/health", timeout=10)
            
            if response.status_code == 200:
                health_data = response.json()
                logger.info(f"DeepSeek OCR API Health Check: {health_data}")
                return health_data.get('status') == 'healthy'
            else:
                logger.warning(f"Health check failed: {response.status_code}")
                return False
        
        except requests.exceptions.ConnectionError:
            logger.error(f"Connection refused to {self.api_base_url}")
            return False
        except requests.exceptions.Timeout:
            logger.error(f"Connection timeout to {self.api_base_url}")
            return False
        except Exception as e:
            logger.warning(f"API connection test failed: {e}")
            return False
    
    def _call_ocr_api_for_pdf(
        self,
        pdf_path: Path,
        custom_prompt: Optional[str] = None,
        request_id: Optional[str] = None,
        file_path: Optional[str] = None
        # ? REMOVED: document_type parameter
    ) -> Optional[Dict[str, Any]]:
        """
        ? UPDATED: Call OCR API for PDF file with request_id tracking only
        ? REMOVED: document_type parameter and tracking
        ?? NEW: Added file_path parameter for storage location
        
        Args:
            pdf_path: Path to PDF file
            custom_prompt: Optional custom prompt for OCR
            request_id: Unique identifier for this processing request
            file_path: Local/S3 file storage path
        
        Returns:
            Dictionary with 'markdown', 'json_output', 'request_id', 'file_path', and 'metadata' keys
        """
        use_prompt = custom_prompt or self.prompt
        
        # Generate request_id if not provided
        if not request_id:
            request_id = f"req_{uuid.uuid4().hex[:16]}_{int(datetime.now().timestamp())}"
        
        for attempt in range(self.max_retries):
            try:
                url = f"{self.api_base_url}/ocr/pdf"
                logger.info(f"Processing PDF: {pdf_path.name}")
                logger.info(f"  ?? request_id: {request_id}")
                if file_path:
                    logger.info(f"  ?? file_path: {file_path}")
                # ? REMOVED: document_type logging
                logger.info(f"  ?? attempt {attempt + 1}/{self.max_retries}")
                
                if not pdf_path.exists():
                    logger.error(f"PDF file does not exist: {pdf_path}")
                    return None
                
                with open(pdf_path, 'rb') as pdf_file:
                    files = {'file': (pdf_path.name, pdf_file, 'application/pdf')}
                    data = {
                        'prompt': use_prompt
                        # ? REMOVED: 'document_type' from data
                    }
                    
                    headers = self._get_headers()
                    
                    response = requests.post(
                        url,
                        files=files,
                        data=data,
                        headers=headers,
                        timeout=self.timeout
                    )
                
                logger.info(f"API Response Status: {response.status_code}")
                
                if response.status_code == 401:
                    logger.error("? Authentication failed - invalid or missing JWT token")
                    return None
                
                if response.status_code == 200:
                    try:
                        result = response.json()
                        
                        if result.get('success'):
                            markdown_text = result.get('markdown', '')
                            json_output = result.get('json_output', {})
                            metadata = result.get('metadata', {})
                            returned_request_id = metadata.get('request_id', request_id)
                            returned_file_path = metadata.get('file_path', file_path)
                            # ? REMOVED: returned_document_type extraction
                            
                            if markdown_text and len(markdown_text.strip()) > 0:
                                logger.info(f"? Extracted {len(markdown_text)} characters from {pdf_path.name}")
                                logger.info(f"  ?? Request ID: {returned_request_id}")
                                if returned_file_path:
                                    logger.info(f"  ?? File Path: {returned_file_path}")
                                # ? REMOVED: Document Type logging
                                
                                return {
                                    'markdown_content': markdown_text,
                                    'json_output': json_output,
                                    'request_id': returned_request_id,
                                    'file_path': returned_file_path,
                                    # ? REMOVED: 'document_type' from return
                                    'metadata': metadata,
                                    'page_count': metadata.get('page_count', 0),
                                    'successful_pages': metadata.get('page_count', 0),
                                    'failed_pages': []
                                }
                            else:
                                logger.error(f"Empty result from {pdf_path.name}")
                                return None
                        else:
                            error_msg = result.get('error', 'Unknown error')
                            logger.error(f"API returned error for {pdf_path.name}: {error_msg}")
                            return None
                    
                    except json.JSONDecodeError as e:
                        logger.error(f"Failed to parse JSON response: {e}")
                        return None
                else:
                    logger.error(f"API request failed with status {response.status_code}")
                    logger.error(f"Response: {response.text}")
            
            except requests.exceptions.Timeout:
                logger.warning(f"Timeout on attempt {attempt + 1} for {pdf_path.name}")
            except requests.exceptions.ConnectionError as e:
                logger.error(f"Connection error on attempt {attempt + 1}: {e}")
            except Exception as e:
                logger.error(f"Unexpected error during OCR API call: {e}")
            
            if attempt < self.max_retries - 1:
                wait_time = self.retry_delay * (attempt + 1)
                logger.info(f"Retrying in {wait_time} seconds...")
                time.sleep(wait_time)
        
        logger.error(f"Failed to process {pdf_path.name} after {self.max_retries} attempts")
        return None
    
    def process_document_with_tokens(
        self,
        file_path: Path,
        output_dir: Path,
        custom_prompt: Optional[str] = None,
        request_id: Optional[str] = None,
        file_path_storage: Optional[str] = None
        # ? REMOVED: document_type parameter
    ) -> Optional[Dict[str, Any]]:
        """
        ? UPDATED: Process a PDF document and return markdown, JSON, and request_id
        ? REMOVED: document_type parameter and tracking
        ?? NEW: Added file_path_storage parameter for local/S3 storage location
        
        Args:
            file_path: Path to PDF file
            output_dir: Directory to save output files
            custom_prompt: Optional custom prompt for OCR
            request_id: Optional request ID for tracking
            file_path_storage: Local/S3 file storage path (e.g., /home/mineru_project/stored_documents/file.pdf)
        
        Returns:
            Dictionary with processing results including request_id and file_path
        """
        try:
            logger.info("="*60)
            logger.info(f"Starting OCR processing for PDF: {file_path.name}")
            if request_id:
                logger.info(f"  ?? Request ID: {request_id}")
            if file_path_storage:
                logger.info(f"  ?? File Path: {file_path_storage}")
            # ? REMOVED: Document Type logging
            logger.info("="*60)
            
            if file_path.suffix.lower() != '.pdf':
                logger.error(f"Unsupported file type: {file_path.suffix}")
                return None
            
            if not file_path.exists():
                logger.error(f"File does not exist: {file_path}")
                return None
            
            # Call OCR API without document_type but with file_path
            api_result = self._call_ocr_api_for_pdf(
                file_path,
                custom_prompt,
                request_id,
                file_path_storage
                # ? REMOVED: document_type parameter
            )
            
            if not api_result:
                logger.error(f"Failed to process PDF: {file_path.name}")
                return None
            
            # Extract results
            markdown_content = api_result.get('markdown_content', '')
            json_output = api_result.get('json_output', {})
            request_id = api_result.get('request_id')
            file_path_result = api_result.get('file_path', file_path_storage)
            # ? REMOVED: document_type extraction
            metadata = api_result.get('metadata', {})
            page_count = api_result.get('page_count', 0)
            
            # Calculate tokens
            token_count = calculate_tokens(markdown_content)
            logger.info(f"Token count: {token_count}")
            
            # Create output directory
            output_dir.mkdir(parents=True, exist_ok=True)
            
            # Save markdown
            markdown_filename = f"{file_path.stem}_ocr.md"
            markdown_path = output_dir / markdown_filename
            
            with open(markdown_path, 'w', encoding='utf-8') as f:
                f.write(f"# OCR Processing Results\n\n")
                f.write(f"**Request ID:** {request_id}\n")
                if file_path_result:
                    f.write(f"**File Path:** {file_path_result}\n")
                # ? REMOVED: Document Type line
                f.write(f"**Source File:** {file_path.name}\n")
                f.write(f"**Processed:** {time.strftime('%Y-%m-%d %H:%M:%S')}\n")
                f.write(f"**Pages:** {page_count}\n")
                f.write(f"**Tokens:** {token_count}\n\n")
                f.write(f"---\n\n")
                f.write(markdown_content)
            
            logger.info(f"? Markdown saved: {markdown_path}")
            
            # Save JSON
            json_output_base = Path("/home/mineru_project/processed_output/json_output")
            try:
                json_output_base.mkdir(parents=True, exist_ok=True)
            except Exception as e:
                logger.warning(f"Failed to create absolute path, using relative: {e}")
                json_output_base = output_dir / "json_output"
                json_output_base.mkdir(parents=True, exist_ok=True)
            
            json_filename = f"{file_path.stem}_extracted.json"
            json_path = json_output_base / json_filename
            
            final_json = {
                "request_id": request_id,
                "file_path": file_path_result,
                # ? REMOVED: "document_type" field
                "source_file": file_path.name,
                "processed_date": time.strftime('%Y-%m-%d %H:%M:%S'),
                "page_count": page_count,
                "token_count": token_count,
                "extracted_data": json_output,
                "metadata": metadata
            }
            
            with open(json_path, 'w', encoding='utf-8') as f:
                json.dump(final_json, f, indent=2, ensure_ascii=False)
            
            logger.info(f"? JSON saved: {json_path}")
            
            logger.info("="*60)
            logger.info(f"? Processing complete for {file_path.name}")
            logger.info(f"  ?? Request ID: {request_id}")
            if file_path_result:
                logger.info(f"  ?? File Path: {file_path_result}")
            # ? REMOVED: Document Type logging
            logger.info(f"  ?? Pages: {page_count}")
            logger.info(f"  ?? Tokens: {token_count}")
            logger.info("="*60)
            
            return {
                'markdown_content': markdown_content,
                'json_content': final_json,
                'request_id': request_id,
                'file_path': file_path_result,
                # ? REMOVED: 'document_type' from return
                'token_count': token_count,
                'page_count': page_count,
                'markdown_output_path': markdown_path,
                'json_output_path': json_path,
                'metadata': metadata
            }
        
        except Exception as e:
            logger.error(f"Error processing PDF {file_path.name}: {e}")
            import traceback
            traceback.print_exc()
            return None
    
    def get_api_status(self) -> Dict[str, Any]:
        """Get OCR API status"""
        try:
            headers = self._get_headers()
            response = requests.get(f"{self.api_base_url}/health", headers=headers, timeout=10)
            
            if response.status_code == 200:
                return response.json()
            else:
                return {"status": "unhealthy", "status_code": response.status_code}
        
        except Exception as e:
            return {"status": "error", "error": str(e)}