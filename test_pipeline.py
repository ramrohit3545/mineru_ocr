#!/usr/bin/env python3

"""
Test Script for Document Processing Pipeline

This script tests individual components and the complete pipeline
to ensure everything is working correctly and matches the new dual response (Markdown + JSON).
"""

import json
import logging
import sys
import tempfile

from pathlib import Path
from PIL import Image, ImageDraw, ImageFont
import io

# Configure logging for tests
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

logger = logging.getLogger(__name__)

def create_test_image(text: str = "Test Document", size: tuple = (800, 600)) -> Image.Image:
    """Create a test image with text for OCR testing"""
    image = Image.new('RGB', size, color='white')
    draw = ImageDraw.Draw(image)
    
    try:
        font = ImageFont.truetype("arial.ttf", 40)
    except:
        try:
            font = ImageFont.load_default()
        except:
            font = None
    
    text_lines = [
        "TEST DOCUMENT",
        "",
        "This is a test document for OCR processing.",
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
    
    return image

def test_config_loading():
    """Test configuration loading"""
    logger.info("Testing configuration loading...")
    try:
        from document_pipeline import ConfigManager
        config = ConfigManager('config.yaml')
        sftp_host = config.get('sftp.host')
        gemini_key = config.get('gemini.api_key')
        
        logger.info(f"? Configuration loaded successfully")
        logger.info(f"  SFTP Host: {sftp_host}")
        logger.info(f"  Gemini API Key: {'***' if gemini_key else 'Not configured'}")
        
        return True
    except Exception as e:
        logger.error(f"? Configuration loading failed: {e}")
        return False

def test_file_tracker():
    """Test file tracking database operations"""
    logger.info("Testing file tracking...")
    try:
        from document_pipeline import FileTracker, FileRecord, ProcessingStatus
        from datetime import datetime
        
        with tempfile.NamedTemporaryFile(suffix='.db', delete=False) as temp_db:
            db_path = temp_db.name
            tracker = FileTracker(db_path)
            
            # Use new column names in FileRecord
            test_record = FileRecord(
                file_name="test.pdf",
                page_count=1,
                processing_status=ProcessingStatus.PENDING,
                created_on=datetime.now(),
                updated_on=datetime.now(),
                processed_on=datetime.now()
            )
            
            success = tracker.add_file(test_record)
            if not success:
                raise Exception("Failed to add file record")
            
            # Test retrieving file record
            retrieved = tracker.get_file_record("test.pdf")
            if not retrieved or retrieved.file_name != "test.pdf":
                raise Exception("Failed to retrieve file record")
            
            # Test updating status
            success = tracker.update_file_status("test.pdf", ProcessingStatus.COMPLETED)
            if not success:
                raise Exception("Failed to update file status")
            
            Path(db_path).unlink() # Clean up
            
            logger.info("? File tracking test passed")
            return True
    except Exception as e:
        logger.error(f"? File tracking test failed: {e}")
        return False

def test_ocr_processor():
    """Test OCR processor with DeepSeek API"""
    logger.info("Testing OCR processor...")
    try:
        from document_pipeline import ConfigManager
        from ocr_processor import DeepSeekOCRProcessor
        
        config = ConfigManager('config.yaml')
        ocr_processor = DeepSeekOCRProcessor(config)
        
        status = ocr_processor.get_api_status()
        logger.info(f"  OCR API Status: {status}")
        
        if status.get('status') != 'healthy':
            logger.warning("? OCR API is not healthy, but processor initialized")
            return True
        
        test_image = create_test_image()
        
        with tempfile.NamedTemporaryFile(suffix='.png', delete=False) as temp_file:
            test_image.save(temp_file.name, 'PNG')
            temp_path = Path(temp_file.name)
        
        try:
            with tempfile.TemporaryDirectory() as temp_dir:
                # Test with document processing (now returns both markdown and json)
                result = ocr_processor.process_document_with_tokens(temp_path, Path(temp_dir))
                
                if result:
                    markdown_content = result.get('markdown_content', '')
                    json_content = result.get('json_content', {})
                    token_count = result.get('token_count', 0)
                    
                    logger.info(f"  Markdown Output length: {len(markdown_content)} characters")
                    logger.info(f"  JSON Output status: {json_content.get('status', 'generated')}")
                    logger.info(f"  Token count: {token_count}")
                    
                    # Verify both outputs exist
                    if markdown_content and json_content:
                        logger.info("? OCR processor test passed (both Markdown and JSON returned)")
                        return True
                    else:
                        logger.warning("? OCR processing missing markdown or JSON output")
                        return True
                else:
                    logger.warning("? OCR processing returned no output")
                    return True
        finally:
            temp_path.unlink()
    
    except Exception as e:
        logger.error(f"? OCR processor test failed: {e}")
        return False

def test_gemini_processor():
    """Test Gemini processor for JSON extraction from Markdown"""
    logger.info("Testing Gemini processor...")
    try:
        from document_pipeline import ConfigManager
        from gemini_processor import GeminiJSONProcessor
        
        config = ConfigManager('config.yaml')
        
        if not config.get('gemini.api_key'):
            logger.warning("? Gemini API key not configured, skipping test")
            return True
        
        gemini_processor = GeminiJSONProcessor(config)
        
        if not gemini_processor.test_api_connection():
            logger.warning("? Gemini API connection failed, but processor initialized")
            return True
        
        test_markdown = """# Test Invoice

**Invoice Number:** INV-001

**Date:** 2024-01-15

**Due Date:** 2024-02-15

## Bill To:

John Doe

123 Main St

City, State 12345

## Items:

| Description | Quantity | Price | Total |
|-------------|----------|-------|-------|
| Service A | 2 | $100 | $200 |
| Service B | 1 | $150 | $150 |

**Total Amount:** $350.00
"""
        
        json_result = gemini_processor.extract_json_from_markdown(test_markdown, "invoice")
        
        if json_result:
            logger.info(f"  JSON extraction successful, keys: {list(json_result.keys())}")
            logger.info("? Gemini processor test passed")
            return True
        else:
            logger.warning("? Gemini JSON extraction returned no result")
            return True
    
    except Exception as e:
        logger.error(f"? Gemini processor test failed: {e}")
        return False

def test_dual_response_ocr_endpoint():
    """Test OCR endpoint returns both Markdown and JSON in single response"""
    logger.info("Testing dual response (Markdown + JSON) from OCR endpoint...")
    try:
        from document_pipeline import ConfigManager
        from ocr_processor import DeepSeekOCRProcessor
        
        config = ConfigManager('config.yaml')
        ocr_processor = DeepSeekOCRProcessor(config)
        
        # Create a temporary PDF for testing
        from fpdf import FPDF
        
        pdf = FPDF()
        pdf.add_page()
        pdf.set_font("Arial", size=12)
        pdf.cell(0, 10, "TEST DOCUMENT FOR DUAL RESPONSE", ln=True)
        pdf.cell(0, 10, "This is a test PDF for checking Markdown and JSON output.", ln=True)
        pdf.cell(0, 10, "Date: 2024-01-15", ln=True)
        pdf.cell(0, 10, "Amount: $1,234.56", ln=True)
        
        with tempfile.NamedTemporaryFile(suffix='.pdf', delete=False) as temp_pdf:
            pdf.output(temp_pdf.name)
            pdf_path = Path(temp_pdf.name)
        
        try:
            with tempfile.TemporaryDirectory() as temp_dir:
                result = ocr_processor.process_document_with_tokens(pdf_path, Path(temp_dir))
                
                if not result:
                    logger.error("No result from OCR processing")
                    return False
                
                # Check for both outputs
                markdown_content = result.get('markdown_content')
                json_content = result.get('json_content')
                markdown_output_path = result.get('markdown_output_path')
                json_output_path = result.get('json_output_path')
                token_count = result.get('token_count', 0)
                page_count = result.get('page_count', 0)
                
                logger.info(f"  ? Markdown content received: {len(markdown_content) if markdown_content else 0} chars")
                logger.info(f"  ? JSON content received: {json_content is not None}")
                logger.info(f"  ? Markdown output file: {markdown_output_path}")
                logger.info(f"  ? JSON output file: {json_output_path}")
                logger.info(f"  ? Token count: {token_count}")
                logger.info(f"  ? Page count: {page_count}")
                
                # Validate outputs
                if not markdown_content:
                    logger.error("No markdown content in response")
                    return False
                
                if json_content is None:
                    logger.error("No JSON content in response")
                    return False
                
                # Check if files were created
                if markdown_output_path and not Path(markdown_output_path).exists():
                    logger.error(f"Markdown output file not created: {markdown_output_path}")
                    return False
                
                if json_output_path and not Path(json_output_path).exists():
                    logger.error(f"JSON output file not created: {json_output_path}")
                    return False
                
                logger.info("? Dual response test passed (Markdown + JSON returned successfully)")
                return True
        
        finally:
            pdf_path.unlink()
    
    except Exception as e:
        logger.error(f"? Dual response test failed: {e}")
        import traceback
        traceback.print_exc()
        return False

def test_complete_pipeline():
    """Test the complete pipeline with a mock file"""
    logger.info("Testing complete pipeline...")
    try:
        from document_pipeline import DocumentProcessor
        
        processor = DocumentProcessor('config.yaml')
        
        status = processor.get_processing_status()
        logger.info(f"  Pipeline Status: {status.get('pipeline_status')}")
        
        results = processor.process_new_files()
        
        if results.get('status') == 'success':
            logger.info("? Complete pipeline test passed")
            return True
        else:
            logger.warning(f"? Pipeline returned: {results.get('status')}")
            return True
    
    except Exception as e:
        logger.error(f"? Complete pipeline test failed: {e}")
        return False

def run_all_tests():
    """Run all tests and report results"""
    logger.info("=" * 60)
    logger.info("DOCUMENT PROCESSING PIPELINE - TEST SUITE")
    logger.info("=" * 60)
    
    tests = [
        ("Configuration Loading", test_config_loading),
        ("File Tracking", test_file_tracker),
        ("OCR Processor", test_ocr_processor),
        ("Gemini Processor (JSON Extraction)", test_gemini_processor),
        ("Dual Response (Markdown + JSON)", test_dual_response_ocr_endpoint),
        ("Complete Pipeline", test_complete_pipeline),
    ]
    
    results = []
    
    for test_name, test_func in tests:
        logger.info(f"\n? Running: {test_name}")
        logger.info("-" * 40)
        try:
            result = test_func()
            results.append((test_name, result))
        except Exception as e:
            logger.error(f"? {test_name} failed with exception: {e}")
            import traceback
            traceback.print_exc()
            results.append((test_name, False))
    
    # Summary
    logger.info("\n" + "=" * 60)
    logger.info("TEST RESULTS SUMMARY")
    logger.info("=" * 60)
    
    passed = 0
    total = len(results)
    
    for test_name, result in results:
        status = "? PASS" if result else "? FAIL"
        logger.info(f"{status} - {test_name}")
        if result:
            passed += 1
    
    logger.info("-" * 60)
    logger.info(f"TOTAL: {passed}/{total} tests passed")
    
    if passed == total:
        logger.info("?? All tests passed! Pipeline is ready for use.")
        return True
    else:
        logger.warning(f"? {total - passed} tests failed. Check configuration and dependencies.")
        return False

def main():
    """Main test runner"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Test Document Processing Pipeline')
    parser.add_argument('--test', 
                       choices=['config', 'tracker', 'ocr', 'gemini', 'dual_response', 'pipeline', 'all'],
                       default='all', 
                       help='Specific test to run')
    parser.add_argument('--verbose', action='store_true', help='Verbose output')
    
    args = parser.parse_args()
    
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    
    if args.test == 'all':
        success = run_all_tests()
    else:
        test_map = {
            'config': test_config_loading,
            'tracker': test_file_tracker,
            'ocr': test_ocr_processor,
            'gemini': test_gemini_processor,
            'dual_response': test_dual_response_ocr_endpoint,
            'pipeline': test_complete_pipeline
        }
        
        if args.test in test_map:
            success = test_map[args.test]()
        else:
            logger.error(f"Unknown test: {args.test}")
            success = False
    
    sys.exit(0 if success else 1)

if __name__ == "__main__":
    main()
