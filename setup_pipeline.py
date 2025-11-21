#!/usr/bin/env python3
"""
Setup Script for Document Processing Pipeline

This script helps set up the pipeline by:
1. Checking dependencies
2. Creating configuration files
3. Testing connections
4. Initializing the database
"""

import os
import sys
import subprocess
import shutil
from pathlib import Path
import yaml


def check_python_version():
    """Check if Python version is compatible"""
    print("🐍 Checking Python version...")
    
    if sys.version_info < (3, 8):
        print("❌ Python 3.8+ is required. Current version:", sys.version)
        return False
    
    print(f"✅ Python {sys.version_info.major}.{sys.version_info.minor} is compatible")
    return True


def check_dependencies():
    """Check if required dependencies are installed"""
    print("\n📦 Checking dependencies...")
    
    required_packages = [
        'yaml', 'requests', 'PIL', 'fitz', 'paramiko', 
        'google.generativeai', 'sqlite3'
    ]
    
    missing_packages = []
    
    for package in required_packages:
        try:
            if package == 'yaml':
                import yaml
            elif package == 'PIL':
                from PIL import Image
            elif package == 'fitz':
                import fitz
            elif package == 'google.generativeai':
                import google.generativeai as genai
            else:
                __import__(package)
            print(f"✅ {package}")
        except ImportError:
            print(f"❌ {package} - Missing")
            missing_packages.append(package)
    
    if missing_packages:
        print(f"\n⚠️  Missing packages: {', '.join(missing_packages)}")
        print("Install with: pip install -r requirements.txt")
        return False
    
    print("✅ All dependencies are installed")
    return True


def create_config_file():
    """Create configuration file from template"""
    print("\n⚙️  Setting up configuration...")
    
    config_path = Path("config.yaml")
    template_path = Path("config.template.yaml")
    
    if config_path.exists():
        response = input(f"Configuration file already exists. Overwrite? (y/N): ")
        if response.lower() != 'y':
            print("Keeping existing configuration file")
            return True
    
    if not template_path.exists():
        print("❌ Template file not found: config.template.yaml")
        return False
    
    # Copy template to config
    shutil.copy(template_path, config_path)
    print(f"✅ Created configuration file: {config_path}")
    
    # Interactive configuration
    print("\n📝 Let's configure the essential settings...")
    
    try:
        with open(config_path, 'r') as f:
            config = yaml.safe_load(f)
        
        # SFTP Configuration
        print("\n🔗 SFTP Configuration:")
        sftp_host = input("SFTP Host (e.g., sftp.example.com): ").strip()
        if sftp_host:
            config['sftp']['host'] = sftp_host
        
        sftp_user = input("SFTP Username: ").strip()
        if sftp_user:
            config['sftp']['username'] = sftp_user
        
        sftp_pass = input("SFTP Password (leave empty to use SSH key): ").strip()
        if sftp_pass:
            config['sftp']['password'] = sftp_pass
        else:
            key_path = input("SSH Private Key Path (optional): ").strip()
            if key_path:
                config['sftp']['private_key_path'] = key_path
        
        # Gemini Configuration
        print("\n🤖 Google Gemini Configuration:")
        gemini_key = input("Gemini API Key (from Google AI Studio): ").strip()
        if gemini_key:
            config['gemini']['api_key'] = gemini_key
        
        # DeepSeek OCR Configuration
        print("\n🔍 DeepSeek OCR Configuration:")
        ocr_url = input("DeepSeek OCR API URL [http://localhost:8000]: ").strip()
        if ocr_url:
            config['deepseek_ocr']['api_base_url'] = ocr_url
        
        # Save updated configuration
        with open(config_path, 'w') as f:
            yaml.dump(config, f, default_flow_style=False, indent=2)
        
        print("✅ Configuration updated successfully")
        return True
        
    except Exception as e:
        print(f"❌ Error updating configuration: {e}")
        return False


def test_connections():
    """Test connections to required services"""
    print("\n🔌 Testing connections...")
    
    try:
        # Test configuration loading
        from document_pipeline import ConfigManager
        config = ConfigManager('config.yaml')
        print("✅ Configuration loaded successfully")
        
        # Test DeepSeek OCR API
        print("Testing DeepSeek OCR API...")
        import requests
        ocr_url = config.get('deepseek_ocr.api_base_url', 'http://localhost:8000')
        
        try:
            response = requests.get(f"{ocr_url}/health", timeout=10)
            if response.status_code == 200:
                print("✅ DeepSeek OCR API is accessible")
            else:
                print(f"⚠️  DeepSeek OCR API returned status {response.status_code}")
        except requests.exceptions.RequestException as e:
            print(f"❌ DeepSeek OCR API connection failed: {e}")
            print("   Make sure the DeepSeek OCR Docker container is running:")
            print("   docker-compose up -d deepseek-ocr")
        
        # Test Gemini API
        print("Testing Gemini API...")
        gemini_key = config.get('gemini.api_key')
        
        if not gemini_key or gemini_key == "YOUR_GEMINI_API_KEY":
            print("⚠️  Gemini API key not configured")
        else:
            try:
                import google.generativeai as genai
                genai.configure(api_key=gemini_key)
                model = genai.GenerativeModel('gemini-2.0-flash-exp')
                response = model.generate_content("Hello")
                if response.text:
                    print("✅ Gemini API is accessible")
                else:
                    print("⚠️  Gemini API responded but with empty content")
            except Exception as e:
                print(f"❌ Gemini API connection failed: {e}")
        
        # Test SFTP (optional - requires credentials)
        sftp_host = config.get('sftp.host')
        if sftp_host and sftp_host != "YOUR_SFTP_SERVER_HOST":
            print("Testing SFTP connection...")
            try:
                import paramiko
                ssh = paramiko.SSHClient()
                ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                
                connect_params = {
                    'hostname': config.get('sftp.host'),
                    'port': config.get('sftp.port', 22),
                    'username': config.get('sftp.username'),
                    'timeout': 10
                }
                
                if config.get('sftp.password'):
                    connect_params['password'] = config.get('sftp.password')
                elif config.get('sftp.private_key_path'):
                    connect_params['key_filename'] = config.get('sftp.private_key_path')
                
                ssh.connect(**connect_params)
                sftp = ssh.open_sftp()
                sftp.listdir('.')  # Test basic operation
                sftp.close()
                ssh.close()
                print("✅ SFTP connection successful")
                
            except Exception as e:
                print(f"⚠️  SFTP connection failed: {e}")
                print("   This is normal if credentials are not yet configured")
        else:
            print("⚠️  SFTP not configured - skipping connection test")
        
        return True
        
    except Exception as e:
        print(f"❌ Connection testing failed: {e}")
        return False


def initialize_database():
    """Initialize the file tracking database"""
    print("\n🗄️  Initializing database...")
    
    try:
        from document_pipeline import FileTracker
        
        db_path = "processed_files.db"
        tracker = FileTracker(db_path)
        
        print(f"✅ Database initialized: {db_path}")
        return True
        
    except Exception as e:
        print(f"❌ Database initialization failed: {e}")
        return False


def create_directories():
    """Create necessary directories"""
    print("\n📁 Creating directories...")
    
    directories = [
        "temp_downloads",
        "processed_output",
        "processed_output/ocr_output",
        "processed_output/json_output"
    ]
    
    for directory in directories:
        Path(directory).mkdir(parents=True, exist_ok=True)
        print(f"✅ Created: {directory}")
    
    return True


def run_test_suite():
    """Run the test suite"""
    print("\n🧪 Running test suite...")
    
    try:
        result = subprocess.run([
            sys.executable, "test_pipeline.py", "--test", "all"
        ], capture_output=True, text=True)
        
        print(result.stdout)
        if result.stderr:
            print("Errors:", result.stderr)
        
        if result.returncode == 0:
            print("✅ All tests passed")
            return True
        else:
            print("⚠️  Some tests failed - check output above")
            return False
            
    except Exception as e:
        print(f"❌ Test suite failed to run: {e}")
        return False


def main():
    """Main setup function"""
    print("🚀 Document Processing Pipeline Setup")
    print("=" * 50)
    
    steps = [
        ("Python Version", check_python_version),
        ("Dependencies", check_dependencies),
        ("Configuration", create_config_file),
        ("Directories", create_directories),
        ("Database", initialize_database),
        ("Connections", test_connections),
    ]
    
    # Optional test suite
    run_tests = input("\nRun test suite after setup? (Y/n): ").strip().lower()
    if run_tests != 'n':
        steps.append(("Test Suite", run_test_suite))
    
    print("\n" + "=" * 50)
    print("Starting setup process...")
    print("=" * 50)
    
    failed_steps = []
    
    for step_name, step_func in steps:
        print(f"\n📋 Step: {step_name}")
        print("-" * 30)
        
        try:
            success = step_func()
            if not success:
                failed_steps.append(step_name)
        except Exception as e:
            print(f"❌ {step_name} failed with exception: {e}")
            failed_steps.append(step_name)
    
    # Summary
    print("\n" + "=" * 50)
    print("SETUP SUMMARY")
    print("=" * 50)
    
    if not failed_steps:
        print("🎉 Setup completed successfully!")
        print("\nNext steps:")
        print("1. Review and update config.yaml with your credentials")
        print("2. Ensure DeepSeek OCR Docker container is running:")
        print("   docker-compose up -d deepseek-ocr")
        print("3. Start the pipeline:")
        print("   python document_pipeline.py --mode monitor")
        
    else:
        print(f"⚠️  Setup completed with {len(failed_steps)} issues:")
        for step in failed_steps:
            print(f"   - {step}")
        print("\nPlease resolve the issues above before running the pipeline.")
    
    print("\n📚 For detailed documentation, see README_PIPELINE.md")


if __name__ == "__main__":
    main()