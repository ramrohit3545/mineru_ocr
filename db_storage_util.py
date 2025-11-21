#!/usr/bin/env python3

"""
Shared Database Storage Utility

This module provides database storage functionality for OCR processing results
that can be used by both the MinerU OCR server and the document pipeline.

UPDATED: Added request_id field for tracking individual processing requests
UPDATED: Added user_id field for tracking which user triggered the OCR request
? REMOVED: document_type field (now managed by document_types table)
FIXED: Multi-user support - same PDF name creates separate rows for different users
?? NEW: Added file_path field for storing local/S3 file storage location
"""

import json
import logging
import threading
from datetime import datetime
from typing import Dict, Optional, Any
import psycopg2
from psycopg2 import pool
from psycopg2.extras import RealDictCursor

logger = logging.getLogger(__name__)

class ProcessingStatus:
    """Processing status constants"""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"

class DatabaseStorage:
    """Shared database storage for OCR results"""
    
    def __init__(self, pg_config: Dict[str, Any]):
        """
        Initialize database storage with PostgreSQL configuration
        
        Args:
            pg_config: Dictionary with PostgreSQL connection details
                      (host, port, database, user, password, connection_pool_size)
        """
        self.pg_config = pg_config
        self.lock = threading.Lock()
        self.connection_pool = None
        self._init_connection_pool()
    
    def _init_connection_pool(self):
        """Initialize PostgreSQL connection pool"""
        try:
            pool_size = self.pg_config.get('connection_pool_size', 10)
            self.connection_pool = psycopg2.pool.ThreadedConnectionPool(
                minconn=1,
                maxconn=pool_size,
                host=self.pg_config.get('host', 'localhost'),
                port=self.pg_config.get('port', 5432),
                database=self.pg_config.get('database', 'document_pipeline'),
                user=self.pg_config.get('user'),
                password=self.pg_config.get('password')
            )
            logger.info("? PostgreSQL connection pool initialized")
        except Exception as e:
            logger.error(f"Failed to initialize PostgreSQL connection pool: {e}")
            raise
    
    def _get_connection(self):
        """Get a connection from the pool"""
        return self.connection_pool.getconn()
    
    def _put_connection(self, conn):
        """Return a connection to the pool"""
        self.connection_pool.putconn(conn)
    
    def _ensure_columns_exist(self):
        """
        ? UPDATED: Ensure required columns exist in the database
        - request_id: Unique identifier for each processing request
        - user_id: Foreign key to users table
        - file_path: Local/S3 file storage location
        ? REMOVED: document_type column check (no longer needed)
        """
        conn = None
        try:
            conn = self._get_connection()
            cursor = conn.cursor()
            
            # Check and add request_id column
            cursor.execute("""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_name='processed_files' AND column_name='request_id'
            """)
            
            if not cursor.fetchone():
                logger.info("?? Adding request_id column to processed_files table...")
                cursor.execute("""
                    ALTER TABLE processed_files 
                    ADD COLUMN request_id VARCHAR(100) UNIQUE
                """)
                cursor.execute("""
                    CREATE INDEX IF NOT EXISTS idx_request_id 
                    ON processed_files(request_id)
                """)
                conn.commit()
                logger.info("? Added request_id column to processed_files table")
            
            # Check and add user_id column
            cursor.execute("""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_name='processed_files' AND column_name='user_id'
            """)
            
            if not cursor.fetchone():
                logger.info("?? Adding user_id column to processed_files table...")
                cursor.execute("""
                    ALTER TABLE processed_files 
                    ADD COLUMN user_id INTEGER
                """)
                # Add foreign key constraint to users table
                cursor.execute("""
                    ALTER TABLE processed_files 
                    ADD CONSTRAINT fk_user_id 
                    FOREIGN KEY (user_id) REFERENCES users(user_id) 
                    ON DELETE SET NULL
                """)
                cursor.execute("""
                    CREATE INDEX IF NOT EXISTS idx_user_id 
                    ON processed_files(user_id)
                """)
                conn.commit()
                logger.info("? Added user_id column to processed_files table with foreign key")
            
            # ?? Check and add file_path column
            cursor.execute("""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_name='processed_files' AND column_name='file_path'
            """)
            
            if not cursor.fetchone():
                logger.info("?? Adding file_path column to processed_files table...")
                cursor.execute("""
                    ALTER TABLE processed_files 
                    ADD COLUMN file_path TEXT
                """)
                cursor.execute("""
                    CREATE INDEX IF NOT EXISTS idx_file_path 
                    ON processed_files(file_path)
                """)
                conn.commit()
                logger.info("? Added file_path column to processed_files table")
                logger.info("   ?? Column will store local/S3 file paths")
            
            # ? REMOVED: document_type column check and creation
            # Document types are now managed in the document_types table
            
            cursor.close()
        
        except Exception as e:
            logger.error(f"Error ensuring columns exist: {e}")
            if conn:
                conn.rollback()
        
        finally:
            if conn:
                self._put_connection(conn)
    
    def store_ocr_result(
        self,
        file_name: str,
        markdown_output: str,
        json_output: Dict,
        page_count: int,
        processing_duration: float,
        token_usage: int,
        unique_id: Optional[str] = None,
        error_details: Optional[str] = None,
        request_id: Optional[str] = None,
        user_id: Optional[int] = None,
        file_path: Optional[str] = None
        # ? REMOVED: document_type parameter
    ) -> bool:
        """
        ? UPDATED: Store OCR processing result in the database
        ? REMOVED: document_type parameter
        ?? NEW: Added file_path parameter for local/S3 storage location
        
        FIXED: Now checks for existing record using BOTH file_name AND user_id
        This ensures each user gets their own row even for same PDF name
        
        Args:
            file_name: Name of the processed file (with timestamp)
            markdown_output: Markdown content from OCR
            json_output: JSON extracted data
            page_count: Number of pages processed
            processing_duration: Time taken to process (in seconds)
            token_usage: Number of tokens used
            unique_id: Optional unique identifier for the file
            error_details: Optional error details if processing failed
            request_id: Unique identifier for this processing request
            user_id: ID of the user who triggered the OCR request
            file_path: Local or S3 file storage path (e.g., /home/mineru_project/stored_documents/file.pdf)
        
        Returns:
            True if storage was successful, False otherwise
        """
        # Ensure all required columns exist
        self._ensure_columns_exist()
        
        with self.lock:
            conn = None
            try:
                conn = self._get_connection()
                cursor = conn.cursor()
                now = datetime.now()
                status = ProcessingStatus.COMPLETED if not error_details else ProcessingStatus.FAILED
                
                # Log what we're about to store
                logger.info(f"?? Storing OCR result for: {file_name}")
                logger.info(f"   ?? Request ID: {request_id}")
                logger.info(f"   ?? User ID: {user_id}")
                logger.info(f"   ?? File Path: {file_path}")
                # ? REMOVED: Document Type logging
                logger.info(f"   ?? Status: {status}")
                
                # ? FIXED: Check if record already exists for THIS SPECIFIC USER + FILE_NAME
                # This ensures different users can upload same PDF name
                if user_id is not None:
                    # Check for authenticated user's specific file
                    cursor.execute(
                        "SELECT file_id FROM processed_files WHERE file_name = %s AND user_id = %s",
                        (file_name, user_id)
                    )
                else:
                    # Check for SFTP file (user_id IS NULL)
                    cursor.execute(
                        "SELECT file_id FROM processed_files WHERE file_name = %s AND user_id IS NULL",
                        (file_name,)
                    )
                
                existing_record = cursor.fetchone()
                
                if existing_record:
                    # Update existing record for THIS USER
                    logger.info(f"?? Updating existing record for {file_name} (user_id: {user_id})")
                    
                    # ? REMOVED: document_type from UPDATE statement
                    # ?? ADDED: file_path to UPDATE statement
                    if user_id is not None:
                        cursor.execute(
                            """UPDATE processed_files 
                            SET page_count = %s,
                                processed_on = %s,
                                processing_duration = %s,
                                json_output = %s,
                                markdown_output = %s,
                                token_usage = %s,
                                error_details = %s,
                                unique_id = %s,
                                processing_status = %s,
                                updated_on = %s,
                                request_id = %s,
                                file_path = %s
                            WHERE file_name = %s AND user_id = %s""",
                            (
                                page_count, now, processing_duration,
                                json.dumps(json_output) if json_output else None,
                                markdown_output, token_usage, error_details,
                                unique_id, status, now, request_id, file_path,
                                file_name, user_id
                            )
                        )
                    else:
                        cursor.execute(
                            """UPDATE processed_files 
                            SET page_count = %s,
                                processed_on = %s,
                                processing_duration = %s,
                                json_output = %s,
                                markdown_output = %s,
                                token_usage = %s,
                                error_details = %s,
                                unique_id = %s,
                                processing_status = %s,
                                updated_on = %s,
                                request_id = %s,
                                file_path = %s
                            WHERE file_name = %s AND user_id IS NULL""",
                            (
                                page_count, now, processing_duration,
                                json.dumps(json_output) if json_output else None,
                                markdown_output, token_usage, error_details,
                                unique_id, status, now, request_id, file_path,
                                file_name
                            )
                        )
                    
                    logger.info(f"? Updated database record for {file_name}")
                    logger.info(f"   ?? request_id: {request_id}")
                    logger.info(f"   ?? user_id: {user_id}")
                    logger.info(f"   ?? file_path: {file_path}")
                    # ? REMOVED: document_type logging
                
                else:
                    # Insert new record - each user gets their own row!
                    logger.info(f"?? Inserting new record for {file_name} (user_id: {user_id})")
                    
                    # ? REMOVED: document_type from INSERT statement
                    # ?? ADDED: file_path to INSERT statement
                    cursor.execute(
                        """INSERT INTO processed_files 
                        (file_name, page_count, processed_on, processing_duration,
                         json_output, markdown_output, token_usage, error_details,
                         unique_id, processing_status, created_on, updated_on,
                         request_id, user_id, file_path)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                        (
                            file_name, page_count, now, processing_duration,
                            json.dumps(json_output) if json_output else None,
                            markdown_output, token_usage, error_details,
                            unique_id, status, now, now, request_id, user_id, file_path
                        )
                    )
                    
                    logger.info(f"? Inserted new database record for {file_name}")
                    logger.info(f"   ?? request_id: {request_id}")
                    logger.info(f"   ?? user_id: {user_id}")
                    logger.info(f"   ?? file_path: {file_path}")
                    # ? REMOVED: document_type logging
                
                conn.commit()
                return True
            
            except psycopg2.Error as e:
                logger.error(f"? Database error storing OCR result: {e}")
                if conn:
                    conn.rollback()
                return False
            
            except Exception as e:
                logger.error(f"? Unexpected error storing OCR result: {e}")
                if conn:
                    conn.rollback()
                return False
            
            finally:
                if conn:
                    self._put_connection(conn)
    
    def update_processing_status(
        self,
        file_name: str,
        status: str,
        error_details: Optional[str] = None,
        request_id: Optional[str] = None,
        user_id: Optional[int] = None,
        file_path: Optional[str] = None
        # ? REMOVED: document_type parameter
    ) -> bool:
        """
        ? UPDATED: Update only the processing status of a file
        ? REMOVED: document_type parameter
        ?? NEW: Added file_path parameter
        
        Args:
            file_name: Name of the file
            status: New processing status
            error_details: Optional error details
            request_id: Optional request ID for tracking
            user_id: Optional user ID for tracking
            file_path: Optional file storage path
        
        Returns:
            True if update was successful, False otherwise
        """
        with self.lock:
            conn = None
            try:
                conn = self._get_connection()
                cursor = conn.cursor()
                
                # Build dynamic SQL based on provided parameters
                update_fields = [
                    "processing_status=%s",
                    "updated_on=CURRENT_TIMESTAMP"
                ]
                params = [status]
                
                if error_details is not None:
                    update_fields.append("error_details=%s")
                    params.append(error_details)
                if request_id is not None:
                    update_fields.append("request_id=%s")
                    params.append(request_id)
                if file_path is not None:
                    update_fields.append("file_path=%s")
                    params.append(file_path)
                # ? REMOVED: document_type update logic
                
                # Add file_name for WHERE clause
                params.append(file_name)
                
                if user_id is not None:
                    # Match specific user's file
                    sql = f"""UPDATE processed_files 
                              SET {', '.join(update_fields)} 
                              WHERE file_name=%s AND user_id=%s"""
                    params.append(user_id)
                else:
                    # Match SFTP file (user_id IS NULL)
                    sql = f"""UPDATE processed_files 
                              SET {', '.join(update_fields)} 
                              WHERE file_name=%s AND user_id IS NULL"""
                
                cursor.execute(sql, params)
                conn.commit()
                
                if request_id or user_id or file_path:
                    logger.info(f"? Updated file status:")
                    logger.info(f"   File: {file_name}")
                    logger.info(f"   Status: {status}")
                    if request_id:
                        logger.info(f"   ?? request_id: {request_id}")
                    if user_id:
                        logger.info(f"   ?? user_id: {user_id}")
                    if file_path:
                        logger.info(f"   ?? file_path: {file_path}")
                    # ? REMOVED: document_type logging
                
                return cursor.rowcount > 0
            
            except psycopg2.Error as e:
                logger.error(f"? Database error updating status: {e}")
                if conn:
                    conn.rollback()
                return False
            
            finally:
                if conn:
                    self._put_connection(conn)
    
    def get_file_record(self, file_name: str = None, request_id: str = None) -> Optional[Dict]:
        """
        Retrieve a file record from the database by file_name or request_id
        
        Args:
            file_name: Name of the file (optional)
            request_id: Request ID (optional)
        
        Returns:
            Dictionary with file record data or None if not found
        """
        if not file_name and not request_id:
            logger.error("Either file_name or request_id must be provided")
            return None
        
        with self.lock:
            conn = None
            try:
                conn = self._get_connection()
                cursor = conn.cursor(cursor_factory=RealDictCursor)
                
                if request_id:
                    cursor.execute(
                        "SELECT * FROM processed_files WHERE request_id = %s",
                        (request_id,)
                    )
                else:
                    cursor.execute(
                        "SELECT * FROM processed_files WHERE file_name = %s",
                        (file_name,)
                    )
                
                row = cursor.fetchone()
                if row:
                    # Convert to regular dict and parse JSON fields
                    record = dict(row)
                    if record.get('json_output'):
                        try:
                            record['json_output'] = json.loads(record['json_output'])
                        except json.JSONDecodeError:
                            pass
                    return record
                
                return None
            
            except psycopg2.Error as e:
                logger.error(f"? Database error retrieving file record: {e}")
                return None
            
            finally:
                if conn:
                    self._put_connection(conn)
    
    def get_files_by_user(self, user_id: int, limit: int = 50, offset: int = 0) -> list:
        """
        Retrieve all files processed by a specific user
        
        Args:
            user_id: ID of the user
            limit: Maximum number of records to return
            offset: Offset for pagination
        
        Returns:
            List of file records
        """
        with self.lock:
            conn = None
            try:
                conn = self._get_connection()
                cursor = conn.cursor(cursor_factory=RealDictCursor)
                
                cursor.execute(
                    """SELECT * FROM processed_files 
                    WHERE user_id = %s 
                    ORDER BY created_on DESC 
                    LIMIT %s OFFSET %s""",
                    (user_id, limit, offset)
                )
                
                rows = cursor.fetchall()
                records = []
                for row in rows:
                    record = dict(row)
                    if record.get('json_output'):
                        try:
                            record['json_output'] = json.loads(record['json_output'])
                        except json.JSONDecodeError:
                            pass
                    records.append(record)
                
                return records
            
            except psycopg2.Error as e:
                logger.error(f"? Database error retrieving user files: {e}")
                return []
            
            finally:
                if conn:
                    self._put_connection(conn)
    
    def get_files_by_document_type(self, document_type: str, limit: int = 50, offset: int = 0) -> list:
        """
        ? DEPRECATED: This method is deprecated as document_type is no longer stored in processed_files
        
        For document type filtering, use the document_types table instead.
        This method is kept for backward compatibility but will return empty results.
        
        Args:
            document_type: Type of document (no longer supported)
            limit: Maximum number of records to return
            offset: Offset for pagination
        
        Returns:
            Empty list (deprecated functionality)
        """
        logger.warning("?? get_files_by_document_type is deprecated - document_type no longer stored in processed_files")
        logger.warning("?? Use document_types table for document type management")
        return []
    
    def close(self):
        """Close the connection pool"""
        if self.connection_pool:
            self.connection_pool.closeall()
            logger.info("PostgreSQL connection pool closed")