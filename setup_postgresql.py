#!/usr/bin/env python3

"""
PostgreSQL Database Setup and Migration Script

UPDATED: Changed UNIQUE constraint from file_name to (file_name, user_id) composite
This allows the same PDF to be processed multiple times for different users

NEW: Added document_types and document_schemas tables for user-defined document types
REMOVED: document_type column from processed_files table
FIXED: Separate trigger functions for updated_on vs updated_at columns
?? NEW: Added signup_otps table for OTP-based email verification during signup
?? NEW: Added file_path column to store local/S3 file storage location
"""

import logging
import sys
import yaml
from pathlib import Path
from typing import Dict, Any, Optional
import psycopg2
from psycopg2 import sql
from psycopg2.extras import RealDictCursor
import sqlite3
from datetime import datetime

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

logger = logging.getLogger(__name__)

class PostgreSQLSetup:
    """PostgreSQL database setup and migration utilities"""
    
    def __init__(self, config_path: str = "config.yaml"):
        self.config = self._load_config(config_path)
        self.pg_config = self.config.get('postgres', {})
    
    def _load_config(self, config_path: str) -> Dict[str, Any]:
        """Load configuration from YAML file"""
        try:
            with open(config_path, 'r', encoding='utf-8') as file:
                return yaml.safe_load(file)
        except FileNotFoundError:
            logger.error(f"Configuration file not found: {config_path}")
            raise
        except yaml.YAMLError as e:
            logger.error(f"Error parsing configuration file: {e}")
            raise
    
    def _get_connection_params(self) -> Dict[str, Any]:
        """Get PostgreSQL connection parameters"""
        return {
            'host': self.pg_config.get('host', 'localhost'),
            'port': self.pg_config.get('port', 5432),
            'database': self.pg_config.get('database', 'document_pipeline'),
            'user': self.pg_config.get('user'),
            'password': self.pg_config.get('password')
        }
    
    def test_connection(self) -> bool:
        """Test PostgreSQL connection"""
        try:
            params = self._get_connection_params()
            conn = psycopg2.connect(**params)
            conn.close()
            logger.info("? PostgreSQL connection successful")
            return True
        except psycopg2.Error as e:
            logger.error(f"? PostgreSQL connection failed: {e}")
            return False
    
    def create_database(self) -> bool:
        """Create the database if it doesn't exist"""
        try:
            params = self._get_connection_params()
            db_name = params.pop('database')
            
            # Connect to default postgres database to create our database
            params['database'] = 'postgres'
            conn = psycopg2.connect(**params)
            conn.autocommit = True
            cursor = conn.cursor()
            
            # Check if database exists
            cursor.execute(
                "SELECT 1 FROM pg_database WHERE datname = %s",
                (db_name,)
            )
            
            if cursor.fetchone():
                logger.info(f"? Database '{db_name}' already exists")
            else:
                # Create database
                cursor.execute(
                    sql.SQL("CREATE DATABASE {}").format(
                        sql.Identifier(db_name)
                    )
                )
                logger.info(f"? Database '{db_name}' created successfully")
            
            cursor.close()
            conn.close()
            return True
            
        except psycopg2.Error as e:
            logger.error(f"? Error creating database: {e}")
            return False
    
    def create_tables(self) -> bool:
        """Create all required tables with updated schema"""
        try:
            params = self._get_connection_params()
            conn = psycopg2.connect(**params)
            cursor = conn.cursor()
            
            # Create the users table for authentication
            create_users_table_sql = """
            CREATE TABLE IF NOT EXISTS users (
                user_id SERIAL PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                email VARCHAR(255) NOT NULL UNIQUE,
                password_hash VARCHAR(255) NOT NULL,
                password_salt VARCHAR(255) NOT NULL,
                is_active BOOLEAN DEFAULT TRUE,
                reset_token TEXT,
                reset_token_created_at TIMESTAMP,
                last_login TIMESTAMP,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
            cursor.execute(create_users_table_sql)
            logger.info("? Users table created successfully")
            
            # ?? Create the signup_otps table for OTP-based email verification
            create_signup_otps_table_sql = """
            CREATE TABLE IF NOT EXISTS signup_otps (
                id SERIAL PRIMARY KEY,
                email VARCHAR(255) NOT NULL,
                otp VARCHAR(6) NOT NULL,
                name VARCHAR(100) NOT NULL,
                password_hash VARCHAR(255) NOT NULL,
                password_salt VARCHAR(255) NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                expires_at TIMESTAMP NOT NULL,
                is_verified BOOLEAN DEFAULT FALSE,
                attempts INT DEFAULT 0,
                CONSTRAINT unique_active_otp UNIQUE (email)
            );
            """
            cursor.execute(create_signup_otps_table_sql)
            logger.info("? Signup_otps table created successfully")
            logger.info("   ?? Columns: id, email, otp, name, password_hash, password_salt")
            logger.info("   ?? Columns: created_at, expires_at, is_verified, attempts")
            
            # ?? Create the document_types table
            create_document_types_table_sql = """
            CREATE TABLE IF NOT EXISTS document_types (
                doc_type_id SERIAL PRIMARY KEY,
                document_type VARCHAR(255) NOT NULL,
                user_id INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                CONSTRAINT unique_doc_type_per_user UNIQUE (document_type, user_id)
            );
            """
            cursor.execute(create_document_types_table_sql)
            logger.info("? Document_types table created successfully")
            logger.info("   ?? Columns: doc_type_id, document_type, user_id, created_at, updated_at")
            
            # ?? Create the document_schemas table
            create_document_schemas_table_sql = """
            CREATE TABLE IF NOT EXISTS document_schemas (
                id SERIAL PRIMARY KEY,
                schema_json JSONB NOT NULL,
                doc_type_id INTEGER NOT NULL REFERENCES document_types(doc_type_id) ON DELETE CASCADE,
                user_id INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                CONSTRAINT unique_schema_per_doc_type UNIQUE (doc_type_id)
            );
            """
            cursor.execute(create_document_schemas_table_sql)
            logger.info("? Document_schemas table created successfully")
            logger.info("   ?? Columns: id, schema_json, doc_type_id, user_id, created_at, updated_at")
            
            # ? UPDATED: Create the processed_files table WITHOUT document_type column
            # ?? NEW: Added file_path column for local/S3 storage location
            create_table_sql = """
            CREATE TABLE IF NOT EXISTS processed_files (
                file_id SERIAL PRIMARY KEY,
                file_name VARCHAR(255) NOT NULL,
                page_count INTEGER,
                processed_on TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                processing_duration FLOAT,
                json_output JSONB,
                markdown_output TEXT,
                token_usage INTEGER,
                error_details TEXT,
                unique_id VARCHAR(100),
                processing_status VARCHAR(50) DEFAULT 'pending',
                created_on TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_on TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                user_id INTEGER REFERENCES users(user_id) ON DELETE SET NULL,
                request_id VARCHAR(100) UNIQUE,
                file_path TEXT,
                CONSTRAINT unique_file_per_user UNIQUE (file_name, user_id)
            );
            """
            cursor.execute(create_table_sql)
            logger.info("? Processed_files table created successfully")
            logger.info("   ?? Columns: file_id, file_name, page_count, processed_on, processing_duration")
            logger.info("   ?? Columns: json_output, markdown_output, token_usage, error_details, unique_id")
            logger.info("   ?? Columns: processing_status, created_on, updated_on")
            logger.info("   ?? NEW: request_id (VARCHAR(100) UNIQUE)")
            logger.info("   ?? NEW: user_id (INTEGER REFERENCES users(user_id))")
            logger.info("   ?? NEW: file_path (TEXT) - stores local/S3 file location")
            logger.info("   ? REMOVED: document_type column (now in document_types table)")
            logger.info("   ? UPDATED: UNIQUE constraint on (file_name, user_id) - allows same PDF for different users")
            
            # Create indexes
            indexes = [
                # Indexes for processed_files table
                "CREATE INDEX IF NOT EXISTS idx_file_name ON processed_files(file_name);",
                "CREATE INDEX IF NOT EXISTS idx_processing_status ON processed_files(processing_status);",
                "CREATE INDEX IF NOT EXISTS idx_unique_id ON processed_files(unique_id);",
                "CREATE INDEX IF NOT EXISTS idx_processed_on ON processed_files(processed_on);",
                "CREATE INDEX IF NOT EXISTS idx_created_on ON processed_files(created_on);",
                "CREATE INDEX IF NOT EXISTS idx_user_id ON processed_files(user_id);",
                "CREATE INDEX IF NOT EXISTS idx_request_id ON processed_files(request_id);",
                "CREATE INDEX IF NOT EXISTS idx_file_path ON processed_files(file_path);",
                
                # Indexes for users table
                "CREATE INDEX IF NOT EXISTS idx_users_email ON users(email);",
                "CREATE INDEX IF NOT EXISTS idx_users_is_active ON users(is_active);",
                "CREATE INDEX IF NOT EXISTS idx_users_created_at ON users(created_at);",
                
                # ?? Indexes for signup_otps table
                "CREATE INDEX IF NOT EXISTS idx_signup_otps_email ON signup_otps(email);",
                "CREATE INDEX IF NOT EXISTS idx_signup_otps_expires ON signup_otps(expires_at);",
                
                # ?? Indexes for document_types table
                "CREATE INDEX IF NOT EXISTS idx_doc_types_user_id ON document_types(user_id);",
                "CREATE INDEX IF NOT EXISTS idx_doc_types_document_type ON document_types(document_type);",
                
                # ?? Indexes for document_schemas table
                "CREATE INDEX IF NOT EXISTS idx_doc_schemas_doc_type_id ON document_schemas(doc_type_id);",
                "CREATE INDEX IF NOT EXISTS idx_doc_schemas_user_id ON document_schemas(user_id);"
            ]
            
            for index_sql in indexes:
                cursor.execute(index_sql)
            
            logger.info("? All indexes created successfully")
            logger.info("   ?? Indexed columns: file_name, processing_status, unique_id, processed_on, created_on")
            logger.info("   ?? Indexed: request_id")
            logger.info("   ?? Indexed: user_id")
            logger.info("   ?? Indexed: file_path")
            logger.info("   ?? Indexed: signup_otps(email, expires_at)")
            logger.info("   ?? Indexed: document_types(user_id, document_type)")
            logger.info("   ?? Indexed: document_schemas(doc_type_id, user_id)")
            
            # ?? FIXED: Create TWO separate trigger functions
            # 1. For processed_files (uses updated_on)
            trigger_function_updated_on = """
            CREATE OR REPLACE FUNCTION update_updated_on_column()
            RETURNS TRIGGER AS $$
            BEGIN
                NEW.updated_on = CURRENT_TIMESTAMP;
                RETURN NEW;
            END;
            $$ language 'plpgsql';
            """
            cursor.execute(trigger_function_updated_on)
            logger.info("? Created trigger function: update_updated_on_column()")
            
            # 2. For document_types and document_schemas (uses updated_at)
            trigger_function_updated_at = """
            CREATE OR REPLACE FUNCTION update_updated_at_column()
            RETURNS TRIGGER AS $$
            BEGIN
                NEW.updated_at = CURRENT_TIMESTAMP;
                RETURN NEW;
            END;
            $$ language 'plpgsql';
            """
            cursor.execute(trigger_function_updated_at)
            logger.info("? Created trigger function: update_updated_at_column()")
            
            # Create trigger for processed_files.updated_on
            trigger_processed_files_sql = """
            DROP TRIGGER IF EXISTS update_processed_files_updated_on ON processed_files;
            CREATE TRIGGER update_processed_files_updated_on
                BEFORE UPDATE ON processed_files
                FOR EACH ROW
                EXECUTE FUNCTION update_updated_on_column();
            """
            cursor.execute(trigger_processed_files_sql)
            logger.info("? Trigger created for processed_files.updated_on")
            
            # ?? Create trigger for document_types.updated_at
            trigger_doc_types_sql = """
            DROP TRIGGER IF EXISTS update_document_types_updated_at ON document_types;
            CREATE TRIGGER update_document_types_updated_at
                BEFORE UPDATE ON document_types
                FOR EACH ROW
                EXECUTE FUNCTION update_updated_at_column();
            """
            cursor.execute(trigger_doc_types_sql)
            logger.info("? Trigger created for document_types.updated_at")
            
            # ?? Create trigger for document_schemas.updated_at
            trigger_doc_schemas_sql = """
            DROP TRIGGER IF EXISTS update_document_schemas_updated_at ON document_schemas;
            CREATE TRIGGER update_document_schemas_updated_at
                BEFORE UPDATE ON document_schemas
                FOR EACH ROW
                EXECUTE FUNCTION update_updated_at_column();
            """
            cursor.execute(trigger_doc_schemas_sql)
            logger.info("? Trigger created for document_schemas.updated_at")
            
            conn.commit()
            cursor.close()
            conn.close()
            
            logger.info("=" * 70)
            logger.info("? PostgreSQL tables and indexes created successfully!")
            logger.info("=" * 70)
            logger.info("?? NEW FEATURES ENABLED:")
            logger.info("   ?? request_id: Unique identifier for each OCR request")
            logger.info("   ?? user_id: Links files to authenticated users")
            logger.info("   ?? signup_otps: OTP-based email verification for signup")
            logger.info("   ?? document_types: User-defined document type storage")
            logger.info("   ?? document_schemas: JSON schemas for each document type")
            logger.info("   ?? file_path: Stores local/S3 file storage location")
            logger.info("   ? REMOVED: document_type column from processed_files")
            logger.info("   ?? COMPOSITE UNIQUE: (file_name, user_id) - same PDF allowed for different users")
            logger.info("   ?? FIXED: Separate triggers for updated_on vs updated_at")
            logger.info("=" * 70)
            
            return True
            
        except psycopg2.Error as e:
            logger.error(f"? Error creating tables: {e}")
            return False
    
    def add_missing_columns(self) -> bool:
        """
        Add missing columns to existing processed_files table
        (For upgrading existing databases)
        """
        try:
            params = self._get_connection_params()
            conn = psycopg2.connect(**params)
            cursor = conn.cursor()
            
            logger.info("Checking for missing columns in processed_files table...")
            
            # Check and add request_id column
            cursor.execute("""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_name='processed_files' AND column_name='request_id'
            """)
            
            if not cursor.fetchone():
                logger.info("Adding request_id column...")
                cursor.execute("""
                    ALTER TABLE processed_files 
                    ADD COLUMN request_id VARCHAR(100) UNIQUE
                """)
                cursor.execute("""
                    CREATE INDEX IF NOT EXISTS idx_request_id 
                    ON processed_files(request_id)
                """)
                conn.commit()
                logger.info("? Added request_id column")
            
            # Check and add user_id column
            cursor.execute("""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_name='processed_files' AND column_name='user_id'
            """)
            
            if not cursor.fetchone():
                logger.info("Adding user_id column...")
                cursor.execute("""
                    ALTER TABLE processed_files 
                    ADD COLUMN user_id INTEGER
                """)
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
                logger.info("? Added user_id column with foreign key")
            
            # ?? Check and add file_path column
            cursor.execute("""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_name='processed_files' AND column_name='file_path'
            """)
            
            if not cursor.fetchone():
                logger.info("Adding file_path column...")
                cursor.execute("""
                    ALTER TABLE processed_files 
                    ADD COLUMN file_path TEXT
                """)
                cursor.execute("""
                    CREATE INDEX IF NOT EXISTS idx_file_path 
                    ON processed_files(file_path)
                """)
                conn.commit()
                logger.info("? Added file_path column")
                logger.info("   ?? file_path will store local/S3 file storage location")
            
            cursor.close()
            conn.close()
            
            logger.info("? Column migration completed")
            return True
            
        except psycopg2.Error as e:
            logger.error(f"? Error adding missing columns: {e}")
            return False
    
    def add_file_path_column(self) -> bool:
        """
        ?? Add file_path column to existing processed_files table
        (Specifically for storing local/S3 file paths)
        """
        try:
            params = self._get_connection_params()
            conn = psycopg2.connect(**params)
            cursor = conn.cursor()
            
            logger.info("Checking if file_path column exists in processed_files...")
            
            # Check if file_path column exists
            cursor.execute("""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_name='processed_files' AND column_name='file_path'
            """)
            
            if not cursor.fetchone():
                logger.info("?? Adding file_path column to processed_files...")
                cursor.execute("""
                    ALTER TABLE processed_files 
                    ADD COLUMN file_path TEXT
                """)
                cursor.execute("""
                    CREATE INDEX IF NOT EXISTS idx_file_path 
                    ON processed_files(file_path)
                """)
                conn.commit()
                logger.info("? Added file_path column to processed_files")
                logger.info("   ?? Column will store:")
                logger.info("      - Local: /home/mineru_project/stored_documents/{file_name.ext}")
                logger.info("      - S3: s3://bucket-name/path/to/{file_name.ext}")
            else:
                logger.info("? file_path column already exists")
            
            cursor.close()
            conn.close()
            return True
            
        except psycopg2.Error as e:
            logger.error(f"? Error adding file_path column: {e}")
            return False
    
    def remove_document_type_column(self) -> bool:
        """
        ? Remove document_type column from processed_files table
        (This column is now managed in the document_types table)
        """
        try:
            params = self._get_connection_params()
            conn = psycopg2.connect(**params)
            cursor = conn.cursor()
            
            logger.info("Checking if document_type column exists in processed_files...")
            
            # Check if document_type column exists
            cursor.execute("""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_name='processed_files' AND column_name='document_type'
            """)
            
            if cursor.fetchone():
                logger.info("? Removing document_type column from processed_files...")
                cursor.execute("""
                    ALTER TABLE processed_files 
                    DROP COLUMN IF EXISTS document_type CASCADE
                """)
                conn.commit()
                logger.info("? Removed document_type column from processed_files")
                logger.info("   ?? Document types are now managed in document_types table")
            else:
                logger.info("? document_type column already removed")
            
            cursor.close()
            conn.close()
            return True
            
        except psycopg2.Error as e:
            logger.error(f"? Error removing document_type column: {e}")
            return False
    
    def migrate_database(self) -> bool:
        """Run all migration steps"""
        logger.info("Starting database migration...")
        
        if not self.add_missing_columns():
            return False
        
        if not self.add_file_path_column():
            return False
        
        if not self.remove_document_type_column():
            return False
        
        logger.info("? Database migration completed successfully")
        return True
    
    def verify_setup(self) -> bool:
        """Verify database setup"""
        try:
            params = self._get_connection_params()
            conn = psycopg2.connect(**params)
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            
            # Check all required tables exist
            required_tables = ['users', 'processed_files', 'signup_otps', 'document_types', 'document_schemas']
            cursor.execute("""
                SELECT table_name 
                FROM information_schema.tables 
                WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
            """)
            
            existing_tables = [row['table_name'] for row in cursor.fetchall()]
            
            logger.info("Verifying database setup...")
            for table in required_tables:
                if table in existing_tables:
                    logger.info(f"? Table '{table}' exists")
                else:
                    logger.error(f"? Table '{table}' missing")
                    return False
            
            # Verify file_path column exists
            cursor.execute("""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_name='processed_files' AND column_name='file_path'
            """)
            
            if cursor.fetchone():
                logger.info("? Column 'file_path' exists in processed_files")
            else:
                logger.error("? Column 'file_path' missing in processed_files")
                return False
            
            # Verify trigger functions exist
            cursor.execute("""
                SELECT routine_name 
                FROM information_schema.routines 
                WHERE routine_type = 'FUNCTION' 
                AND routine_name IN ('update_updated_on_column', 'update_updated_at_column')
            """)
            
            functions = [row['routine_name'] for row in cursor.fetchall()]
            
            if 'update_updated_on_column' in functions:
                logger.info("? Trigger function 'update_updated_on_column' exists")
            else:
                logger.error("? Trigger function 'update_updated_on_column' missing")
            
            if 'update_updated_at_column' in functions:
                logger.info("? Trigger function 'update_updated_at_column' exists")
            else:
                logger.error("? Trigger function 'update_updated_at_column' missing")
            
            cursor.close()
            conn.close()
            
            logger.info("? Database verification completed")
            return True
            
        except psycopg2.Error as e:
            logger.error(f"? Database verification failed: {e}")
            return False

def main():
    """Main setup function"""
    import argparse
    
    parser = argparse.ArgumentParser(description='PostgreSQL Database Setup')
    parser.add_argument('--config', default='config.yaml', help='Configuration file path')
    parser.add_argument('--create-db', action='store_true', help='Create database if it doesn\'t exist')
    parser.add_argument('--create-tables', action='store_true', help='Create all tables')
    parser.add_argument('--migrate', action='store_true', help='Run migration (add missing columns)')
    parser.add_argument('--verify', action='store_true', help='Verify database setup')
    parser.add_argument('--add-file-path', action='store_true', help='Add file_path column only')
    parser.add_argument('--all', action='store_true', help='Run all setup steps')
    
    args = parser.parse_args()
    
    try:
        setup = PostgreSQLSetup(args.config)
        
        # Test connection
        if not setup.test_connection():
            logger.error("Cannot proceed without database connection")
            sys.exit(1)
        
        if args.all or args.create_db:
            setup.create_database()
        
        if args.all or args.create_tables:
            setup.create_tables()
        
        if args.all or args.migrate:
            setup.migrate_database()
        
        if args.add_file_path:
            setup.add_file_path_column()
        
        if args.all or args.verify:
            setup.verify_setup()
        
        if not (args.create_db or args.create_tables or args.migrate or args.verify or args.add_file_path or args.all):
            # Default: run all
            logger.info("Running complete setup...")
            setup.create_database()
            setup.create_tables()
            setup.migrate_database()
            setup.verify_setup()
        
        logger.info("=" * 70)
        logger.info("? Setup completed successfully!")
        logger.info("=" * 70)
        
    except Exception as e:
        logger.error(f"Setup failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()