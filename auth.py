#!/usr/bin/env python3

"""
Authentication Module for Document Processing Pipeline

Provides user authentication, JWT token management, and password handling.
?? ADDED: OTP-based email verification for signup
"""

import logging
import hashlib
import secrets
import jwt
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, Tuple
import psycopg2
from psycopg2.extras import RealDictCursor
from pydantic import BaseModel, EmailStr, Field, validator
import re

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Pydantic Models
class UserSignUpRequest(BaseModel):
    """User sign-up request model"""
    name: str = Field(..., min_length=2, max_length=100, description="User's full name")
    email: EmailStr = Field(..., description="User's email address")
    password: str = Field(..., min_length=8, max_length=128, description="User's password")
    
    @validator('name')
    def validate_name(cls, v):
        if not v.strip():
            raise ValueError('Name cannot be empty')
        return v.strip()
    
    @validator('password')
    def validate_password(cls, v):
        if len(v) < 8:
            raise ValueError('Password must be at least 8 characters long')
        if not re.search(r'[A-Z]', v):
            raise ValueError('Password must contain at least one uppercase letter')
        if not re.search(r'[a-z]', v):
            raise ValueError('Password must contain at least one lowercase letter')
        if not re.search(r'[0-9]', v):
            raise ValueError('Password must contain at least one digit')
        return v

class UserSignInRequest(BaseModel):
    """User sign-in request model"""
    email: EmailStr = Field(..., description="User's email address")
    password: str = Field(..., description="User's password")

class ForgotPasswordRequest(BaseModel):
    """Forgot password request model"""
    email: EmailStr = Field(..., description="User's email address")

class ResetPasswordRequest(BaseModel):
    """Reset password request model"""
    email: EmailStr = Field(..., description="User's email address")
    new_password: str = Field(..., min_length=8, max_length=128, description="New password")
    confirm_password: str = Field(..., min_length=8, max_length=128, description="Confirm new password")
    
    @validator('new_password')
    def validate_password(cls, v):
        if len(v) < 8:
            raise ValueError('Password must be at least 8 characters long')
        if not re.search(r'[A-Z]', v):
            raise ValueError('Password must contain at least one uppercase letter')
        if not re.search(r'[a-z]', v):
            raise ValueError('Password must contain at least one lowercase letter')
        if not re.search(r'[0-9]', v):
            raise ValueError('Password must contain at least one digit')
        return v
    
    @validator('confirm_password')
    def passwords_match(cls, v, values):
        if 'new_password' in values and v != values['new_password']:
            raise ValueError('Passwords do not match')
        return v

class UserResponse(BaseModel):
    """User response model"""
    user_id: int
    name: str
    email: str
    created_at: str
    is_active: bool

class AuthResponse(BaseModel):
    """Authentication response model"""
    success: bool
    message: str
    access_token: Optional[str] = None
    token_type: str = "bearer"
    user: Optional[UserResponse] = None
    expires_in: Optional[int] = None

class PasswordHasher:
    """Secure password hashing utility using SHA-256 with salt"""
    
    @staticmethod
    def hash_password(password: str, salt: Optional[str] = None) -> Tuple[str, str]:
        """
        Hash a password with salt using SHA-256
        
        Args:
            password: Plain text password
            salt: Optional salt (generates new one if not provided)
        
        Returns:
            Tuple of (hashed_password, salt)
        """
        if salt is None:
            salt = secrets.token_hex(32)  # 64 character hex string
        
        # Combine password and salt, then hash
        password_salt = f"{password}{salt}".encode('utf-8')
        hashed = hashlib.sha256(password_salt).hexdigest()
        
        return hashed, salt
    
    @staticmethod
    def verify_password(password: str, hashed_password: str, salt: str) -> bool:
        """
        Verify a password against its hash
        
        Args:
            password: Plain text password to verify
            hashed_password: Stored hash
            salt: Stored salt
        
        Returns:
            True if password matches, False otherwise
        """
        computed_hash, _ = PasswordHasher.hash_password(password, salt)
        return computed_hash == hashed_password

class JWTManager:
    """JWT token management for authentication"""
    
    def __init__(self, secret_key: str, algorithm: str = "HS256",
                 access_token_expire_minutes: int = 1440):
        """
        Initialize JWT manager
        
        Args:
            secret_key: Secret key for signing tokens
            algorithm: JWT algorithm (default: HS256)
            access_token_expire_minutes: Token expiration time in minutes
        """
        self.secret_key = secret_key
        self.algorithm = algorithm
        self.access_token_expire_minutes = access_token_expire_minutes
    
    def create_access_token(self, data: Dict[str, Any],
                           expires_delta: Optional[timedelta] = None) -> str:
        """
        Create a JWT access token
        
        Args:
            data: Data to encode in token
            expires_delta: Optional custom expiration time
        
        Returns:
            Encoded JWT token
        """
        to_encode = data.copy()
        
        if expires_delta:
            expire = datetime.utcnow() + expires_delta
        else:
            expire = datetime.utcnow() + timedelta(minutes=self.access_token_expire_minutes)
        
        to_encode.update({
            "exp": expire,
            "iat": datetime.utcnow(),
            "type": "access"
        })
        
        encoded_jwt = jwt.encode(to_encode, self.secret_key, algorithm=self.algorithm)
        return encoded_jwt
    
    def verify_token(self, token: str) -> Optional[Dict[str, Any]]:
        """
        Verify and decode a JWT token
        
        Args:
            token: JWT token to verify
        
        Returns:
            Decoded token data or None if invalid
        """
        try:
            payload = jwt.decode(token, self.secret_key, algorithms=[self.algorithm])
            return payload
        except jwt.ExpiredSignatureError:
            logger.warning("Token has expired")
            return None
        except jwt.InvalidTokenError as e:
            logger.warning(f"Invalid token: {e}")
            return None
    
    def create_reset_token(self, user_id: int, email: str) -> str:
        """
        Create a password reset token
        
        Args:
            user_id: User ID
            email: User email
        
        Returns:
            Reset token (valid for 24 hours)
        """
        data = {
            "user_id": user_id,
            "email": email,
            "type": "password_reset"
        }
        
        expire = datetime.utcnow() + timedelta(hours=24)  # 24 hours
        data["exp"] = expire
        
        return jwt.encode(data, self.secret_key, algorithm=self.algorithm)
    
    def verify_reset_token(self, token: str) -> Optional[Dict[str, Any]]:
        """
        Verify a password reset token
        
        Args:
            token: Reset token to verify
        
        Returns:
            Decoded token data or None if invalid
        """
        try:
            payload = jwt.decode(token, self.secret_key, algorithms=[self.algorithm])
            
            if payload.get("type") != "password_reset":
                logger.warning("Invalid token type")
                return None
            
            return payload
        
        except jwt.ExpiredSignatureError:
            logger.warning("Reset token has expired")
            return None
        except jwt.InvalidTokenError as e:
            logger.warning(f"Invalid reset token: {e}")
            return None

class AuthManager:
    """Main authentication manager"""
    
    def __init__(self, db_config: Dict[str, Any], jwt_secret_key: str):
        """
        Initialize authentication manager
        
        Args:
            db_config: PostgreSQL database configuration
            jwt_secret_key: Secret key for JWT tokens
        """
        self.db_config = db_config
        self.password_hasher = PasswordHasher()
        self.jwt_manager = JWTManager(jwt_secret_key)
    
    def _get_db_connection(self):
        """Get database connection"""
        return psycopg2.connect(
            host=self.db_config.get('host', 'localhost'),
            port=self.db_config.get('port', 5432),
            database=self.db_config.get('database', 'document_pipeline'),
            user=self.db_config.get('user'),
            password=self.db_config.get('password')
        )
    
    def sign_up(self, name: str, email: str, password: str) -> AuthResponse:
        """
        Register a new user
        
        Args:
            name: User's full name
            email: User's email address
            password: User's password
        
        Returns:
            AuthResponse with success status and details
        """
        try:
            conn = self._get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            
            # Check if user already exists
            cursor.execute(
                "SELECT user_id FROM users WHERE email = %s",
                (email.lower(),)
            )
            
            if cursor.fetchone():
                cursor.close()
                conn.close()
                return AuthResponse(
                    success=False,
                    message="User with this email already exists"
                )
            
            # Hash password
            hashed_password, salt = self.password_hasher.hash_password(password)
            
            # Insert new user
            cursor.execute(
                """
                INSERT INTO users (name, email, password_hash, password_salt, is_active, created_at)
                VALUES (%s, %s, %s, %s, %s, %s)
                RETURNING user_id, name, email, created_at, is_active
                """,
                (name, email.lower(), hashed_password, salt, True, datetime.now())
            )
            
            user_data = cursor.fetchone()
            
            conn.commit()
            cursor.close()
            conn.close()
            
            # Create access token
            access_token = self.jwt_manager.create_access_token(
                data={
                    "user_id": user_data['user_id'],
                    "email": user_data['email'],
                    "name": user_data['name']
                }
            )
            
            user_response = UserResponse(
                user_id=user_data['user_id'],
                name=user_data['name'],
                email=user_data['email'],
                created_at=user_data['created_at'].isoformat(),
                is_active=user_data['is_active']
            )
            
            logger.info(f"New user registered: {email}")
            
            return AuthResponse(
                success=True,
                message="User registered successfully",
                access_token=access_token,
                user=user_response,
                expires_in=self.jwt_manager.access_token_expire_minutes * 60
            )
        
        except Exception as e:
            logger.error(f"Sign up error: {e}", exc_info=True)
            return AuthResponse(
                success=False,
                message=f"Registration failed: {str(e)}"
            )
    
    def sign_in(self, email: str, password: str) -> AuthResponse:
        """
        Authenticate user and generate access token
        
        Args:
            email: User's email address
            password: User's password
        
        Returns:
            AuthResponse with token if successful
        """
        try:
            conn = self._get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            
            # Get user by email
            cursor.execute(
                """
                SELECT user_id, name, email, password_hash, password_salt,
                       is_active, created_at, last_login
                FROM users
                WHERE email = %s
                """,
                (email.lower(),)
            )
            
            user = cursor.fetchone()
            
            if not user:
                cursor.close()
                conn.close()
                return AuthResponse(
                    success=False,
                    message="Invalid email or password"
                )
            
            # Check if user is active
            if not user['is_active']:
                cursor.close()
                conn.close()
                return AuthResponse(
                    success=False,
                    message="User account is inactive. Please contact support."
                )
            
            # Verify password
            if not self.password_hasher.verify_password(
                password,
                user['password_hash'],
                user['password_salt']
            ):
                cursor.close()
                conn.close()
                return AuthResponse(
                    success=False,
                    message="Invalid email or password"
                )
            
            # Update last login
            cursor.execute(
                "UPDATE users SET last_login = %s WHERE user_id = %s",
                (datetime.now(), user['user_id'])
            )
            
            conn.commit()
            cursor.close()
            conn.close()
            
            # Create access token
            access_token = self.jwt_manager.create_access_token(
                data={
                    "user_id": user['user_id'],
                    "email": user['email'],
                    "name": user['name']
                }
            )
            
            user_response = UserResponse(
                user_id=user['user_id'],
                name=user['name'],
                email=user['email'],
                created_at=user['created_at'].isoformat(),
                is_active=user['is_active']
            )
            
            logger.info(f"User signed in: {email}")
            
            return AuthResponse(
                success=True,
                message="Login successful",
                access_token=access_token,
                user=user_response,
                expires_in=self.jwt_manager.access_token_expire_minutes * 60
            )
        
        except Exception as e:
            logger.error(f"Sign in error: {e}", exc_info=True)
            return AuthResponse(
                success=False,
                message=f"Login failed: {str(e)}"
            )
    
    def request_password_reset(self, email: str) -> Tuple[bool, str]:
        """
        Request a password reset (simplified - no token generation)
        
        Args:
            email: User's email address
        
        Returns:
            Tuple of (success, message)
        """
        try:
            conn = self._get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            
            # Get user by email
            cursor.execute(
                "SELECT user_id, email, name, is_active FROM users WHERE email = %s",
                (email.lower(),)
            )
            
            user = cursor.fetchone()
            cursor.close()
            conn.close()
            
            if not user:
                # Don't reveal if user exists for security
                return True, "If the email exists, a reset link will be sent"
            
            if not user['is_active']:
                return False, "User account is inactive"
            
            logger.info(f"Password reset requested for: {email}")
            return True, "Password reset link sent to your email"
        
        except Exception as e:
            logger.error(f"Password reset request error: {e}", exc_info=True)
            return False, f"Failed to process reset request: {str(e)}"
    
    def reset_password(self, email: str, new_password: str) -> Tuple[bool, str]:
        """
        Reset user password using email (simplified - no token required)
        
        Args:
            email: User's email address
            new_password: New password
        
        Returns:
            Tuple of (success, message)
        """
        try:
            conn = self._get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            
            # Get user by email
            cursor.execute(
                """
                SELECT user_id, email, is_active
                FROM users
                WHERE email = %s
                """,
                (email.lower(),)
            )
            
            user = cursor.fetchone()
            
            if not user:
                cursor.close()
                conn.close()
                return False, "Invalid email address"
            
            if not user['is_active']:
                cursor.close()
                conn.close()
                return False, "User account is inactive"
            
            # Hash new password
            hashed_password, salt = self.password_hasher.hash_password(new_password)
            
            # Update password
            cursor.execute(
                """
                UPDATE users
                SET password_hash = %s,
                    password_salt = %s,
                    updated_at = %s
                WHERE user_id = %s
                """,
                (hashed_password, salt, datetime.now(), user['user_id'])
            )
            
            conn.commit()
            cursor.close()
            conn.close()
            
            logger.info(f"Password reset successful for user_id: {user['user_id']}")
            return True, "Password reset successful"
        
        except Exception as e:
            logger.error(f"Password reset error: {e}", exc_info=True)
            return False, f"Failed to reset password: {str(e)}"
    
    def verify_token(self, token: str) -> Optional[Dict[str, Any]]:
        """
        Verify an access token
        
        Args:
            token: JWT access token
        
        Returns:
            Decoded token data or None if invalid
        """
        return self.jwt_manager.verify_token(token)
    
    def get_user_by_id(self, user_id: int) -> Optional[UserResponse]:
        """
        Get user details by ID
        
        Args:
            user_id: User ID
        
        Returns:
            UserResponse or None if not found
        """
        try:
            conn = self._get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            
            cursor.execute(
                """
                SELECT user_id, name, email, created_at, is_active
                FROM users
                WHERE user_id = %s
                """,
                (user_id,)
            )
            
            user = cursor.fetchone()
            cursor.close()
            conn.close()
            
            if not user:
                return None
            
            return UserResponse(
                user_id=user['user_id'],
                name=user['name'],
                email=user['email'],
                created_at=user['created_at'].isoformat(),
                is_active=user['is_active']
            )
        
        except Exception as e:
            logger.error(f"Get user by ID error: {e}", exc_info=True)
            return None
    
    # ?? NEW: OTP-based signup methods
    def generate_signup_otp(self, name: str, email: str, password: str) -> Tuple[bool, str, Optional[str]]:
        """
        Generate and send signup OTP
        
        Args:
            name: User's name
            email: User's email
            password: User's password (stored temporarily with OTP)
        
        Returns:
            Tuple of (success, message, otp_for_testing)
        """
        try:
            conn = self._get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            
            # Check if user already exists
            cursor.execute("SELECT user_id FROM users WHERE email = %s", (email.lower(),))
            if cursor.fetchone():
                cursor.close()
                conn.close()
                return False, "User with this email already exists", None
            
            # Generate 5-digit OTP
            otp = ''.join([str(secrets.randbelow(10)) for _ in range(5)])
            
            # Calculate expiry (5 minutes from now)
            expires_at = datetime.now() + timedelta(minutes=5)
            
            # Hash password for temporary storage
            hashed_password, salt = self.password_hasher.hash_password(password)
            
            # Delete any existing OTP for this email
            cursor.execute("DELETE FROM signup_otps WHERE email = %s", (email.lower(),))
            
            # Store OTP with user details
            cursor.execute(
                """
                INSERT INTO signup_otps (email, otp, name, password_hash, password_salt, expires_at, attempts)
                VALUES (%s, %s, %s, %s, %s, %s, 0)
                """,
                (email.lower(), otp, name, hashed_password, salt, expires_at)
            )
            
            conn.commit()
            cursor.close()
            conn.close()
            
            logger.info(f"OTP generated for {email}: {otp}")
            
            return True, "OTP sent to your email. Valid for 5 minutes.", otp
        
        except Exception as e:
            logger.error(f"Generate OTP error: {e}", exc_info=True)
            return False, f"Failed to generate OTP: {str(e)}", None
    
    def verify_signup_otp(self, email: str, otp: str) -> AuthResponse:
        """
        Verify OTP and complete signup
        
        Args:
            email: User's email
            otp: 5-digit OTP
        
        Returns:
            AuthResponse with access token if successful
        """
        try:
            conn = self._get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            
            # Get OTP record
            cursor.execute(
                """
                SELECT id, email, otp, name, password_hash, password_salt, expires_at, attempts, is_verified
                FROM signup_otps
                WHERE email = %s
                """,
                (email.lower(),)
            )
            
            otp_record = cursor.fetchone()
            
            if not otp_record:
                cursor.close()
                conn.close()
                return AuthResponse(success=False, message="No OTP found. Please request a new one.")
            
            # Check if already verified
            if otp_record['is_verified']:
                cursor.close()
                conn.close()
                return AuthResponse(success=False, message="OTP already used. Please request a new one.")
            
            # Check if expired
            if datetime.now() > otp_record['expires_at']:
                # Delete expired OTP
                cursor.execute("DELETE FROM signup_otps WHERE email = %s", (email.lower(),))
                conn.commit()
                cursor.close()
                conn.close()
                return AuthResponse(success=False, message="OTP expired. Please request a new one.")
            
            # Check attempts (max 3)
            if otp_record['attempts'] >= 3:
                cursor.execute("DELETE FROM signup_otps WHERE email = %s", (email.lower(),))
                conn.commit()
                cursor.close()
                conn.close()
                return AuthResponse(success=False, message="Too many failed attempts. Please request a new OTP.")
            
            # Verify OTP
            if otp != otp_record['otp']:
                # Increment attempts
                cursor.execute(
                    "UPDATE signup_otps SET attempts = attempts + 1 WHERE email = %s",
                    (email.lower(),)
                )
                conn.commit()
                remaining = 3 - (otp_record['attempts'] + 1)
                cursor.close()
                conn.close()
                return AuthResponse(
                    success=False,
                    message=f"Invalid OTP. {remaining} attempts remaining."
                )
            
            # OTP verified! Create user account
            cursor.execute(
                """
                INSERT INTO users (name, email, password_hash, password_salt, is_active, created_at)
                VALUES (%s, %s, %s, %s, %s, %s)
                RETURNING user_id, name, email, created_at, is_active
                """,
                (
                    otp_record['name'],
                    email.lower(),
                    otp_record['password_hash'],
                    otp_record['password_salt'],
                    True,
                    datetime.now()
                )
            )
            
            user_data = cursor.fetchone()
            
            # Mark OTP as verified and delete
            cursor.execute("DELETE FROM signup_otps WHERE email = %s", (email.lower(),))
            
            conn.commit()
            cursor.close()
            conn.close()
            
            # Create access token
            access_token = self.jwt_manager.create_access_token(
                data={
                    "user_id": user_data['user_id'],
                    "email": user_data['email'],
                    "name": user_data['name']
                }
            )
            
            user_response = UserResponse(
                user_id=user_data['user_id'],
                name=user_data['name'],
                email=user_data['email'],
                created_at=user_data['created_at'].isoformat(),
                is_active=user_data['is_active']
            )
            
            logger.info(f"User registered successfully via OTP: {email}")
            
            return AuthResponse(
                success=True,
                message="Signup successful! You are now logged in.",
                access_token=access_token,
                user=user_response,
                expires_in=self.jwt_manager.access_token_expire_minutes * 60
            )
        
        except Exception as e:
            logger.error(f"Verify OTP error: {e}", exc_info=True)
            return AuthResponse(success=False, message=f"Verification failed: {str(e)}")
