#!/usr/bin/env python3
"""
Test Script for Authentication APIs

Tests the signup, signin, forgot password, and reset password endpoints.
"""

import requests
import time
import json
from typing import Optional

# Test configuration
API_BASE_URL = "http://localhost:8002"  # Update to match your API server port
TEST_TIMEOUT = 30


class AuthAPITester:
    """Authentication API testing class"""
    
    def __init__(self, base_url: str = API_BASE_URL):
        self.base_url = base_url
        self.session = requests.Session()
        self.session.timeout = TEST_TIMEOUT
        self.test_user_email = f"testuser_{int(time.time())}@example.com"
        self.test_user_password = "TestPass123"
        self.test_user_name = "Test User"
        self.access_token: Optional[str] = None
    
    def test_signup(self):
        """Test user signup"""
        print("\n?? Testing User Signup...")
        
        try:
            payload = {
                "name": self.test_user_name,
                "email": self.test_user_email,
                "password": self.test_user_password
            }
            
            response = self.session.post(
                f"{self.base_url}/auth/signup",
                json=payload
            )
            
            print(f"Status Code: {response.status_code}")
            data = response.json()
            print(f"Response: {json.dumps(data, indent=2)}")
            
            if response.status_code == 200:
                assert data["success"] == True
                assert "access_token" in data
                assert data["user"]["email"] == self.test_user_email
                
                self.access_token = data["access_token"]
                
                print("? Signup test PASSED")
                print(f"   - User created: {self.test_user_email}")
                print(f"   - Token received: {self.access_token[:20]}...")
                return True
            else:
                print(f"? Signup test FAILED: {data.get('message', 'Unknown error')}")
                return False
                
        except Exception as e:
            print(f"? Signup test FAILED with exception: {e}")
            return False
    
    def test_duplicate_signup(self):
        """Test duplicate email signup (should fail)"""
        print("\n?? Testing Duplicate Signup (should fail)...")
        
        try:
            payload = {
                "name": "Another User",
                "email": self.test_user_email,  # Same email
                "password": "AnotherPass123"
            }
            
            response = self.session.post(
                f"{self.base_url}/auth/signup",
                json=payload
            )
            
            print(f"Status Code: {response.status_code}")
            data = response.json()
            print(f"Response: {json.dumps(data, indent=2)}")
            
            if response.status_code == 400 and not data.get("success"):
                print("? Duplicate signup test PASSED (correctly rejected)")
                return True
            else:
                print("? Duplicate signup test FAILED (should have been rejected)")
                return False
                
        except Exception as e:
            print(f"? Duplicate signup test FAILED with exception: {e}")
            return False
    
    def test_signin_success(self):
        """Test successful signin"""
        print("\n?? Testing Signin (correct credentials)...")
        
        try:
            payload = {
                "email": self.test_user_email,
                "password": self.test_user_password
            }
            
            response = self.session.post(
                f"{self.base_url}/auth/signin",
                json=payload
            )
            
            print(f"Status Code: {response.status_code}")
            data = response.json()
            print(f"Response: {json.dumps(data, indent=2)}")
            
            if response.status_code == 200:
                assert data["success"] == True
                assert "access_token" in data
                assert data["user"]["email"] == self.test_user_email
                
                self.access_token = data["access_token"]
                
                print("? Signin test PASSED")
                print(f"   - User authenticated: {self.test_user_email}")
                print(f"   - New token received: {self.access_token[:20]}...")
                return True
            else:
                print(f"? Signin test FAILED: {data.get('message', 'Unknown error')}")
                return False
                
        except Exception as e:
            print(f"? Signin test FAILED with exception: {e}")
            return False
    
    def test_signin_wrong_password(self):
        """Test signin with wrong password (should fail)"""
        print("\n?? Testing Signin (wrong password - should fail)...")
        
        try:
            payload = {
                "email": self.test_user_email,
                "password": "WrongPassword123"
            }
            
            response = self.session.post(
                f"{self.base_url}/auth/signin",
                json=payload
            )
            
            print(f"Status Code: {response.status_code}")
            data = response.json()
            print(f"Response: {json.dumps(data, indent=2)}")
            
            if response.status_code == 401 and not data.get("success"):
                print("? Wrong password test PASSED (correctly rejected)")
                return True
            else:
                print("? Wrong password test FAILED (should have been rejected)")
                return False
                
        except Exception as e:
            print(f"? Wrong password test FAILED with exception: {e}")
            return False
    
    def test_get_current_user(self):
        """Test getting current user info with token"""
        print("\n?? Testing Get Current User Info...")
        
        if not self.access_token:
            print("??  No access token available, skipping test")
            return False
        
        try:
            headers = {
                "Authorization": f"Bearer {self.access_token}"
            }
            
            response = self.session.get(
                f"{self.base_url}/auth/me",
                headers=headers
            )
            
            print(f"Status Code: {response.status_code}")
            data = response.json()
            print(f"Response: {json.dumps(data, indent=2)}")
            
            if response.status_code == 200:
                assert data["success"] == True
                assert data["user"]["email"] == self.test_user_email
                
                print("? Get current user test PASSED")
                print(f"   - User info retrieved successfully")
                return True
            else:
                print(f"? Get current user test FAILED: {data}")
                return False
                
        except Exception as e:
            print(f"? Get current user test FAILED with exception: {e}")
            return False
    
    def test_forgot_password(self):
        """Test forgot password request (simplified - no token)"""
        print("\n?? Testing Forgot Password...")
        
        try:
            payload = {
                "email": self.test_user_email
            }
            
            response = self.session.post(
                f"{self.base_url}/auth/forgot-password",
                json=payload
            )
            
            print(f"Status Code: {response.status_code}")
            data = response.json()
            print(f"Response: {json.dumps(data, indent=2)}")
            
            if response.status_code == 200 and data.get("success"):
                print("? Forgot password test PASSED")
                print(f"   - Message: {data.get('message')}")
                return True
            else:
                print(f"? Forgot password test FAILED: {data}")
                return False
                
        except Exception as e:
            print(f"? Forgot password test FAILED with exception: {e}")
            return False
                    print(f"   - Reset token: {self.reset_token[:20]}...")
                
                print("? Forgot password test PASSED")
                return True
            else:
                print(f"? Forgot password test FAILED: {data}")
                return False
                
        except Exception as e:
            print(f"? Forgot password test FAILED with exception: {e}")
            return False
    
    def test_reset_password(self):
        """Test password reset (simplified - uses email, no token)"""
        print("\n?? Testing Reset Password...")
        
        try:
            new_password = "NewTestPass456"
            
            payload = {
                "email": self.test_user_email,
                "new_password": new_password,
                "confirm_password": new_password
            }
            
            response = self.session.post(
                f"{self.base_url}/auth/reset-password",
                json=payload
            )
            
            print(f"Status Code: {response.status_code}")
            data = response.json()
            print(f"Response: {json.dumps(data, indent=2)}")
            
            if response.status_code == 200 and data.get("success"):
                print("? Reset password test PASSED")
                
                # Update password for future tests
                self.test_user_password = new_password
                
                # Try to signin with new password
                print("\n   ?? Verifying new password works...")
                signin_payload = {
                    "email": self.test_user_email,
                    "password": new_password
                }
                
                signin_response = self.session.post(
                    f"{self.base_url}/auth/signin",
                    json=signin_payload
                )
                
                if signin_response.status_code == 200:
                    print("   ? New password verified successfully")
                    return True
                else:
                    print("   ? New password verification failed")
                    return False
            else:
                print(f"? Reset password test FAILED: {data}")
                return False
                
        except Exception as e:
            print(f"? Reset password test FAILED with exception: {e}")
            return False
                print(f"? Reset password test FAILED: {data}")
                return False
                
        except Exception as e:
            print(f"? Reset password test FAILED with exception: {e}")
            return False
    
    def test_invalid_token(self):
        """Test API access with invalid token"""
        print("\n?? Testing Invalid Token (should fail)...")
        
        try:
            headers = {
                "Authorization": "Bearer invalid-token-12345"
            }
            
            response = self.session.get(
                f"{self.base_url}/auth/me",
                headers=headers
            )
            
            print(f"Status Code: {response.status_code}")
            
            if response.status_code == 401:
                print("? Invalid token test PASSED (correctly rejected)")
                return True
            else:
                print("? Invalid token test FAILED (should have been rejected)")
                return False
                
        except Exception as e:
            print(f"? Invalid token test FAILED with exception: {e}")
            return False
    
    def test_password_validation(self):
        """Test password validation rules"""
        print("\n?? Testing Password Validation...")
        
        weak_passwords = [
            ("short", "Short password (< 8 chars)"),
            ("nouppercase123", "No uppercase letter"),
            ("NOLOWERCASE123", "No lowercase letter"),
            ("NoDigitsHere", "No digits"),
        ]
        
        all_passed = True
        
        for weak_pass, description in weak_passwords:
            try:
                payload = {
                    "name": "Test User",
                    "email": f"test_{int(time.time())}@example.com",
                    "password": weak_pass
                }
                
                response = self.session.post(
                    f"{self.base_url}/auth/signup",
                    json=payload
                )
                
                if response.status_code == 422:  # Validation error
                    print(f"   ? {description} - correctly rejected")
                else:
                    print(f"   ? {description} - should have been rejected")
                    all_passed = False
                    
            except Exception as e:
                print(f"   ? {description} - test failed: {e}")
                all_passed = False
        
        if all_passed:
            print("? Password validation test PASSED")
        else:
            print("? Password validation test FAILED")
        
        return all_passed
    
    def run_all_tests(self):
        """Run all authentication tests"""
        print("?? Starting Authentication API Tests")
        print("=" * 60)
        print(f"API Base URL: {self.base_url}")
        print(f"Test User Email: {self.test_user_email}")
        print("=" * 60)
        
        tests = [
            ("User Signup", self.test_signup),
            ("Duplicate Signup", self.test_duplicate_signup),
            ("Signin (Correct)", self.test_signin_success),
            ("Signin (Wrong Password)", self.test_signin_wrong_password),
            ("Get Current User", self.test_get_current_user),
            ("Forgot Password", self.test_forgot_password),
            ("Reset Password", self.test_reset_password),
            ("Invalid Token", self.test_invalid_token),
            ("Password Validation", self.test_password_validation),
        ]
        
        results = []
        
        for test_name, test_func in tests:
            print(f"\n{'='*60}")
            print(f"Running: {test_name}")
            print('-' * 60)
            
            try:
                result = test_func()
                results.append((test_name, result))
                time.sleep(0.5)  # Small delay between tests
            except Exception as e:
                print(f"? {test_name} failed with exception: {e}")
                results.append((test_name, False))
        
        # Summary
        print("\n" + "=" * 60)
        print("AUTHENTICATION API TEST RESULTS SUMMARY")
        print("=" * 60)
        
        passed = 0
        total = len(results)
        
        for test_name, result in results:
            status = "? PASS" if result else "? FAIL"
            print(f"{status} - {test_name}")
            if result:
                passed += 1
        
        print("-" * 60)
        print(f"TOTAL: {passed}/{total} tests passed")
        print(f"Success Rate: {(passed/total*100):.1f}%")
        
        if passed == total:
            print("\n?? All authentication tests passed! APIs are working correctly.")
            return True
        else:
            print(f"\n??  {total - passed} tests failed. Check API server and configuration.")
            return False


def check_api_server():
    """Check if API server is running"""
    try:
        response = requests.get(f"{API_BASE_URL}/", timeout=5)
        return response.status_code == 200
    except:
        return False


def main():
    """Main test runner"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Test Authentication APIs')
    parser.add_argument('--url', default=API_BASE_URL, help='API base URL')
    parser.add_argument('--wait', action='store_true', help='Wait for API server to start')
    
    args = parser.parse_args()
    
    # Check if API server is running
    if not check_api_server():
        if args.wait:
            print("? Waiting for API server to start...")
            for i in range(30):
                if check_api_server():
                    print("? API server is now running")
                    break
                time.sleep(1)
            else:
                print("? API server is not responding. Please start it with:")
                print("   python api_server.py")
                return False
        else:
            print("? API server is not running. Please start it with:")
            print("   python api_server.py")
            print("Or use --wait to wait for it to start")
            return False
    
    tester = AuthAPITester(args.url)
    success = tester.run_all_tests()
    
    return success


if __name__ == "__main__":
    success = main()
    exit(0 if success else 1)
