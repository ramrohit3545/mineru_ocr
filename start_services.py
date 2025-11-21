#!/usr/bin/env python3
"""
Service Startup Script for Document Processing Pipeline

This script helps start various components of the pipeline:
- Main pipeline monitoring
- FastAPI server
- Monitoring dashboard
- All services together
"""

import argparse
import subprocess
import sys
import time
import signal
import os
from pathlib import Path
from typing import List, Optional


class ServiceManager:
    """Manages pipeline services"""
    
    def __init__(self):
        self.processes: List[subprocess.Popen] = []
        self.running = True
        
        # Register signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
    
    def signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        print(f"\n🛑 Received signal {signum}, shutting down services...")
        self.running = False
        self.stop_all_services()
        sys.exit(0)
    
    def start_service(self, command: List[str], name: str, wait_time: int = 2) -> Optional[subprocess.Popen]:
        """Start a service with the given command"""
        try:
            print(f"🚀 Starting {name}...")
            process = subprocess.Popen(
                command,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1,
                universal_newlines=True
            )
            
            self.processes.append(process)
            time.sleep(wait_time)  # Give service time to start
            
            # Check if process is still running
            if process.poll() is None:
                print(f"✅ {name} started successfully (PID: {process.pid})")
                return process
            else:
                stdout, stderr = process.communicate()
                print(f"❌ {name} failed to start")
                print(f"   stdout: {stdout}")
                print(f"   stderr: {stderr}")
                return None
                
        except Exception as e:
            print(f"❌ Failed to start {name}: {e}")
            return None
    
    def stop_all_services(self):
        """Stop all running services"""
        print("🛑 Stopping all services...")
        
        for process in self.processes:
            if process.poll() is None:  # Process is still running
                try:
                    process.terminate()
                    # Wait for graceful shutdown
                    try:
                        process.wait(timeout=10)
                        print(f"✅ Service (PID: {process.pid}) stopped gracefully")
                    except subprocess.TimeoutExpired:
                        # Force kill if it doesn't stop gracefully
                        process.kill()
                        process.wait()
                        print(f"⚠️ Service (PID: {process.pid}) force killed")
                except Exception as e:
                    print(f"❌ Error stopping service (PID: {process.pid}): {e}")
        
        self.processes.clear()
    
    def wait_for_services(self):
        """Wait for all services and monitor them"""
        print("👀 Monitoring services... (Press Ctrl+C to stop)")
        
        try:
            while self.running and self.processes:
                # Check if any process has died
                for i, process in enumerate(self.processes[:]):
                    if process.poll() is not None:
                        stdout, stderr = process.communicate()
                        print(f"⚠️ Service (PID: {process.pid}) has stopped")
                        if stderr:
                            print(f"   Error: {stderr}")
                        self.processes.remove(process)
                
                if not self.processes:
                    print("❌ All services have stopped")
                    break
                
                time.sleep(5)  # Check every 5 seconds
                
        except KeyboardInterrupt:
            print("\n🛑 Keyboard interrupt received")
        finally:
            self.stop_all_services()
    
    def start_pipeline_monitor(self, config_file: str = "config.yaml"):
        """Start the main pipeline monitoring"""
        command = [sys.executable, "document_pipeline.py", "--mode", "monitor", "--config", config_file]
        return self.start_service(command, "Pipeline Monitor")
    
    def start_api_server(self, host: str = "0.0.0.0", port: int = 8001, config_file: str = "config.yaml"):
        """Start the FastAPI server"""
        command = [
            sys.executable, "api_server.py",
            "--host", host,
            "--port", str(port),
            "--config", config_file
        ]
        return self.start_service(command, f"API Server (http://{host}:{port})")
    
    def start_dashboard(self, host: str = "127.0.0.1", port: int = 5000, config_file: str = "config.yaml"):
        """Start the monitoring dashboard"""
        command = [
            sys.executable, "monitor_dashboard.py",
            "--mode", "web",
            "--host", host,
            "--port", str(port),
            "--config", config_file
        ]
        return self.start_service(command, f"Dashboard (http://{host}:{port})")
    
    def check_dependencies(self):
        """Check if required files exist"""
        required_files = [
            "document_pipeline.py",
            "api_server.py",
            "monitor_dashboard.py",
            "config.yaml"
        ]
        
        missing_files = []
        for file in required_files:
            if not Path(file).exists():
                missing_files.append(file)
        
        if missing_files:
            print("❌ Missing required files:")
            for file in missing_files:
                print(f"   - {file}")
            return False
        
        return True
    
    def show_service_info(self):
        """Show information about available services"""
        print("📋 Available Services:")
        print("   • Pipeline Monitor: Monitors SFTP folder and processes files")
        print("   • API Server: REST API for file processing and management")
        print("   • Dashboard: Web-based monitoring dashboard")
        print()
        print("🔗 Default URLs:")
        print("   • API Server: http://localhost:8001")
        print("   • API Docs: http://localhost:8001/docs")
        print("   • Dashboard: http://localhost:5000")


def main():
    """Main entry point"""
    parser = argparse.ArgumentParser(
        description='Start Document Processing Pipeline Services',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s --all                    # Start all services
  %(prog)s --pipeline               # Start only pipeline monitoring
  %(prog)s --api                    # Start only API server
  %(prog)s --dashboard              # Start only dashboard
  %(prog)s --api --dashboard        # Start API and dashboard
  %(prog)s --api --port 8080        # Start API on custom port
        """
    )
    
    # Service selection
    parser.add_argument('--all', action='store_true', help='Start all services')
    parser.add_argument('--pipeline', action='store_true', help='Start pipeline monitoring')
    parser.add_argument('--api', action='store_true', help='Start API server')
    parser.add_argument('--dashboard', action='store_true', help='Start monitoring dashboard')
    
    # Configuration
    parser.add_argument('--config', default='config.yaml', help='Configuration file path')
    parser.add_argument('--api-host', default='0.0.0.0', help='API server host')
    parser.add_argument('--api-port', type=int, default=8001, help='API server port')
    parser.add_argument('--dashboard-host', default='127.0.0.1', help='Dashboard host')
    parser.add_argument('--dashboard-port', type=int, default=5000, help='Dashboard port')
    
    # Options
    parser.add_argument('--info', action='store_true', help='Show service information and exit')
    parser.add_argument('--check', action='store_true', help='Check dependencies and exit')
    
    args = parser.parse_args()
    
    manager = ServiceManager()
    
    # Show info and exit
    if args.info:
        manager.show_service_info()
        return
    
    # Check dependencies
    if not manager.check_dependencies():
        print("\n💡 Run setup_pipeline.py to initialize the pipeline")
        return
    
    if args.check:
        print("✅ All dependencies are available")
        return
    
    # Determine which services to start
    start_pipeline = args.all or args.pipeline
    start_api = args.all or args.api
    start_dashboard = args.all or args.dashboard
    
    # If no specific service is requested, show help
    if not (start_pipeline or start_api or start_dashboard):
        parser.print_help()
        print("\n💡 Use --all to start all services, or specify individual services")
        return
    
    print("🚀 Document Processing Pipeline - Service Manager")
    print("=" * 60)
    
    # Start requested services
    services_started = 0
    
    if start_pipeline:
        if manager.start_pipeline_monitor(args.config):
            services_started += 1
    
    if start_api:
        if manager.start_api_server(args.api_host, args.api_port, args.config):
            services_started += 1
    
    if start_dashboard:
        if manager.start_dashboard(args.dashboard_host, args.dashboard_port, args.config):
            services_started += 1
    
    if services_started == 0:
        print("❌ No services started successfully")
        return
    
    print(f"\n✅ {services_started} service(s) started successfully")
    print("\n🔗 Service URLs:")
    
    if start_api:
        print(f"   • API Server: http://{args.api_host}:{args.api_port}")
        print(f"   • API Docs: http://{args.api_host}:{args.api_port}/docs")
    
    if start_dashboard:
        print(f"   • Dashboard: http://{args.dashboard_host}:{args.dashboard_port}")
    
    print("\n" + "=" * 60)
    
    # Monitor services
    manager.wait_for_services()


if __name__ == "__main__":
    main()