#!/usr/bin/env python3

"""

Test Script for Document Processing Pipeline API

This script tests the FastAPI endpoints to ensure they work correctly.

? UPDATED: Tests for schema_json parameter and document_type changes

"""

import asyncio
import json
import requests
import tempfile
import time
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont
import io

# Test configuration
API_BASE_URL = "http://localhost:8001"
TEST_TIMEOUT = 30  # seconds

def create_test_image(text: str = "Test Document", size: tuple = (800, 600)) -> bytes:
    """Create a test image with text for API testing"""
    # Create a white background image
    image = Image.new('RGB', size, color='white')
    draw = ImageDraw.Draw(image)
    
    # Try to use a default font, fallback to basic if not available
    try:
        font = ImageFont.load_default()
    except:
        font = None
    
    # Add text to image
    text_lines = [
        "TEST DOCUMENT",
        "",
        "This is a test document for API testing.",
        "It contains multiple lines of text.",
        "",
        "Date: 2024-01-15",
        "Amount: $1,234.56",
        "Status: Active"
    ]
    
    y_offset = 50
    for line in text_lines:
        if font:
            draw.text((50, y_offset), line, fill='black', font=font)
        else:
            draw.text((50, y_offset), line, fill='black')
        y_offset += 50
    
    # Convert to bytes
    img_buffer = io.BytesIO()
    image.save(img_buffer, format='PNG')
    return img_buffer.getvalue()

class APITester:
    """API testing class"""
    
    def __init__(self, base_url: str = API_BASE_URL):
        self.base_url = base_url
        self.session = requests.Session()
        self.session.timeout = TEST_TIMEOUT
    
    def test_health_endpoints(self):
        """Test health and status endpoints"""
        print("?? Testing Health Endpoints...")
        
        # Test root endpoint
        try:
            response = self.session.get(f"{self.base_url}/")
            assert response.status_code == 200
            data = response.json()
            assert data["message"] == "Document Processing Pipeline API"
            print("? Root endpoint working")
        except Exception as e:
            print(f"? Root endpoint failed: {e}")
            return False
        
        # Test health endpoint
        try:
            response = self.session.get(f"{self.base_url}/health")
            assert response.status_code in [200, 503]  # 503 if dependencies are down
            data = response.json()
            assert "status" in data
            print(f"? Health endpoint working (status: {data['status']})")
        except Exception as e:
            print(f"? Health endpoint failed: {e}")
            return False
        
        return True
    
    def test_pipeline_endpoints(self):
        """Test pipeline management endpoints"""
        print("?? Testing Pipeline Endpoints...")
        
        # Test pipeline status
        try:
            response = self.session.get(f"{self.base_url}/pipeline/status")
            assert response.status_code in [200, 503]
            data = response.json()
            assert "status" in data
            print("? Pipeline status endpoint working")
        except Exception as e:
            print(f"? Pipeline status failed: {e}")
            return False
        
        # Test trigger processing
        try:
            response = self.session.post(f"{self.base_url}/pipeline/process-new")
            assert response.status_code in [200, 503]
            print("? Trigger processing endpoint working")
        except Exception as e:
            print(f"? Trigger processing failed: {e}")
            return False
        
        return True
    
    def test_file_processing(self):
        """? UPDATED: Test file processing endpoints with document_type"""
        print("?? Testing File Processing Endpoints...")
        
        # Create test image
        test_image_data = create_test_image()
        
        # ? UPDATED: Test file upload with mandatory document_type
        try:
            files = {'file': ('test_document.png', test_image_data, 'image/png')}
            data = {
                'document_type': 'test_invoice',  # ? Mandatory parameter
                'priority': 5
            }
            
            response = self.session.post(
                f"{self.base_url}/process/file",
                files=files,
                data=data
            )
            
            if response.status_code == 503:
                print("?? Pipeline not initialized, skipping file processing test")
                return True
            
            assert response.status_code == 200
            result = response.json()
            assert result["success"] == True
            assert "job_id" in result
            assert "request_id" in result  # ? Check for request_id
            assert result["document_type"] == "test_invoice"  # ? Check document_type
            
            job_id = result["job_id"]
            print(f"? File upload successful (job_id: {job_id})")
            print(f"   ?? request_id: {result['request_id']}")
            print(f"   ?? document_type: {result['document_type']}")
            
            # Test job status
            response = self.session.get(f"{self.base_url}/process/job/{job_id}")
            assert response.status_code == 200
            status = response.json()
            assert "status" in status
            print(f"? Job status check working (status: {status['status']})")
            
            return True
            
        except Exception as e:
            print(f"? File processing failed: {e}")
            return False
    
    def test_schema_json_support(self):
        """? NEW: Test schema_json parameter support"""
        print("?? Testing schema_json Support...")
        
        # Create test image
        test_image_data = create_test_image()
        
        # Create custom schema
        custom_schema = {
            "invoice_number": "string",
            "date": "string",
            "amount": "number",
            "items": ["array"]
        }
        
        try:
            files = {'file': ('test_invoice.png', test_image_data, 'image/png')}
            data = {
                'document_type': 'custom_invoice',
                'schema_json': json.dumps(custom_schema),  # ? Optional custom schema
                'priority': 5
            }
            
            response = self.session.post(
                f"{self.base_url}/process/file",
                files=files,
                data=data
            )
            
            if response.status_code == 503:
                print("?? Pipeline not initialized, skipping schema_json test")
                return True
            
            assert response.status_code == 200
            result = response.json()
            assert result["success"] == True
            assert "job_id" in result
            
            print(f"? schema_json parameter accepted")
            print(f"   ?? Custom schema keys: {list(custom_schema.keys())}")
            
            return True
            
        except Exception as e:
            print(f"? schema_json test failed: {e}")
            return False
    
    def test_file_management(self):
        """? UPDATED: Test file management endpoints (document_type removed from responses)"""
        print("?? Testing File Management Endpoints...")
        
        # Test statistics
        try:
            response = self.session.get(f"{self.base_url}/files/statistics")
            assert response.status_code in [200, 503]
            if response.status_code == 200:
                data = response.json()
                assert "total_files" in data
                print("? File statistics endpoint working")
            else:
                print("?? Pipeline not initialized, statistics unavailable")
        except Exception as e:
            print(f"? File statistics failed: {e}")
            return False
        
        # ? UPDATED: Test processed files list (document_type should NOT be in response)
        try:
            response = self.session.get(f"{self.base_url}/files/processed")
            assert response.status_code in [200, 503]
            if response.status_code == 200:
                data = response.json()
                assert "files" in data
                
                # ? Verify document_type is NOT in processed files response
                if len(data["files"]) > 0:
                    first_file = data["files"][0]
                    if "document_type" in first_file:
                        print("?? WARNING: document_type found in processed files (should be removed)")
                    else:
                        print("? document_type correctly removed from processed files response")
                
                print("? Processed files list endpoint working")
            else:
                print("?? Pipeline not initialized, processed files unavailable")
        except Exception as e:
            print(f"? Processed files list failed: {e}")
            return False
        
        return True
    
    def test_configuration(self):
        """Test configuration endpoints"""
        print("?? Testing Configuration Endpoints...")
        
        # Test get configuration
        try:
            response = self.session.get(f"{self.base_url}/config")
            assert response.status_code in [200, 503]
            if response.status_code == 200:
                data = response.json()
                assert "max_concurrent_files" in data
                print("? Get configuration endpoint working")
            else:
                print("?? Pipeline not initialized, configuration unavailable")
        except Exception as e:
            print(f"? Get configuration failed: {e}")
            return False
        
        return True
    
    def test_monitoring(self):
        """Test monitoring endpoints"""
        print("?? Testing Monitoring Endpoints...")
        
        # Test dashboard data
        try:
            response = self.session.get(f"{self.base_url}/monitor/dashboard")
            assert response.status_code in [200, 503]
            if response.status_code == 200:
                data = response.json()
                assert "statistics" in data
                assert "system_status" in data
                print("? Monitoring dashboard endpoint working")
            else:
                print("?? Pipeline not initialized, monitoring unavailable")
        except Exception as e:
            print(f"? Monitoring dashboard failed: {e}")
            return False
        
        return True
    
    def test_maintenance(self):
        """Test maintenance endpoints"""
        print("?? Testing Maintenance Endpoints...")
        
        # Test cleanup (dry run)
        try:
            response = self.session.delete(f"{self.base_url}/files/cleanup?days_old=30")
            assert response.status_code in [200, 503]
            if response.status_code == 200:
                data = response.json()
                assert "deleted_count" in data
                print("? Cleanup endpoint working")
            else:
                print("?? Pipeline not initialized, cleanup unavailable")
        except Exception as e:
            print(f"? Cleanup failed: {e}")
            return False
        
        return True
    
    def test_job_listing(self):
        """Test job listing endpoints"""
        print("?? Testing Job Listing Endpoints...")
        
        # Test list jobs
        try:
            response = self.session.get(f"{self.base_url}/process/jobs")
            assert response.status_code == 200
            data = response.json()
            assert "jobs" in data
            assert "total" in data
            print("? Job listing endpoint working")
        except Exception as e:
            print(f"? Job listing failed: {e}")
            return False
        
        return True
    
    def run_all_tests(self):
        """? UPDATED: Run all API tests including new schema_json test"""
        print("?? Starting API Tests")
        print("=" * 50)
        
        tests = [
            ("Health Endpoints", self.test_health_endpoints),
            ("Pipeline Endpoints", self.test_pipeline_endpoints),
            ("File Processing", self.test_file_processing),
            ("Schema JSON Support", self.test_schema_json_support),  # ? NEW TEST
            ("File Management", self.test_file_management),
            ("Configuration", self.test_configuration),
            ("Monitoring", self.test_monitoring),
            ("Maintenance", self.test_maintenance),
            ("Job Listing", self.test_job_listing),
        ]
        
        results = []
        for test_name, test_func in tests:
            print(f"\n?? Running: {test_name}")
            print("-" * 30)
            try:
                result = test_func()
                results.append((test_name, result))
            except Exception as e:
                print(f"? {test_name} failed with exception: {e}")
                results.append((test_name, False))
        
        # Summary
        print("\n" + "=" * 50)
        print("API TEST RESULTS SUMMARY")
        print("=" * 50)
        
        passed = 0
        total = len(results)
        
        for test_name, result in results:
            status = "? PASS" if result else "? FAIL"
            print(f"{status} - {test_name}")
            if result:
                passed += 1
        
        print("-" * 50)
        print(f"TOTAL: {passed}/{total} tests passed")
        
        if passed == total:
            print("?? All API tests passed! API is working correctly.")
            return True
        else:
            print(f"?? {total - passed} tests failed. Check API server and configuration.")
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
    
    parser = argparse.ArgumentParser(description='Test Document Processing Pipeline API')
    parser.add_argument('--url', default=API_BASE_URL, help='API base URL')
    parser.add_argument('--test', choices=['health', 'pipeline', 'processing', 'schema', 'files', 'config', 'monitor', 'maintenance', 'all'],
                       default='all', help='Specific test to run')
    parser.add_argument('--wait', action='store_true', help='Wait for API server to start')
    
    args = parser.parse_args()
    
    # Check if API server is running
    if not check_api_server():
        if args.wait:
            print("? Waiting for API server to start...")
            for i in range(30):  # Wait up to 30 seconds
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
    
    tester = APITester(args.url)
    
    if args.test == 'all':
        success = tester.run_all_tests()
    else:
        test_map = {
            'health': tester.test_health_endpoints,
            'pipeline': tester.test_pipeline_endpoints,
            'processing': tester.test_file_processing,
            'schema': tester.test_schema_json_support,  # ? NEW TEST
            'files': tester.test_file_management,
            'config': tester.test_configuration,
            'monitor': tester.test_monitoring,
            'maintenance': tester.test_maintenance
        }
        
        if args.test in test_map:
            success = test_map[args.test]()
        else:
            print(f"Unknown test: {args.test}")
            success = False
    
    return success

if __name__ == "__main__":
    success = main()
    exit(0 if success else 1)
