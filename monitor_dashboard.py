#!/usr/bin/env python3

"""
Simple Monitoring Dashboard for Document Processing Pipeline
"""

import json
import psycopg2
from psycopg2.extras import RealDictCursor
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, Any, List

try:
    from flask import Flask, render_template_string, jsonify, request
    FLASK_AVAILABLE = True
except ImportError:
    FLASK_AVAILABLE = False
    print("Flask not available. Install with: pip install flask")

from document_pipeline import ConfigManager, FileTracker, ProcessingStatus

class PipelineMonitor:
    def __init__(self, config_path: str = "config.yaml"):
        self.config = ConfigManager(config_path)
        self.file_tracker = FileTracker(self.config)
    
    def get_statistics(self) -> Dict[str, Any]:
        """
        ? NO CHANGES NEEDED: This method doesn't query document_type
        All queries remain the same
        """
        conn = None
        try:
            conn = self.file_tracker._get_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            
            # Total files
            cursor.execute('SELECT COUNT(*) as total FROM processed_files')
            total_files = cursor.fetchone()['total']
            
            # Status breakdown
            cursor.execute('''
                SELECT processing_status, COUNT(*) as count 
                FROM processed_files 
                GROUP BY processing_status
            ''')
            status_counts = {row['processing_status']: row['count'] for row in cursor.fetchall()}
            
            # Token and processing statistics
            cursor.execute('''
                SELECT 
                    SUM(token_usage) as total_tokens,
                    AVG(token_usage) as avg_tokens,
                    SUM(page_count) as total_pages,
                    AVG(page_count) as avg_pages,
                    AVG(processing_duration) as avg_time
                FROM processed_files 
                WHERE processing_status = 'completed'
            ''')
            token_stats = cursor.fetchone()
            
            # Recent files (last 24 hours)
            yesterday = datetime.now() - timedelta(days=1)
            cursor.execute(
                'SELECT COUNT(*) as recent FROM processed_files WHERE created_on > %s',
                (yesterday,)
            )
            recent_files = cursor.fetchone()['recent']
            
            # Failed files
            cursor.execute(
                'SELECT file_name, error_details, updated_on FROM processed_files WHERE processing_status = %s ORDER BY updated_on DESC LIMIT 10',
                ('failed',)
            )
            failed_files = [{
                'file_name': row['file_name'],
                'error_details': row['error_details'],
                'updated_on': row['updated_on'].isoformat() if row['updated_on'] else None
            } for row in cursor.fetchall()]
            
            # Recent successful files
            cursor.execute(
                'SELECT file_name, created_on, updated_on, token_usage, page_count, processing_duration, unique_id FROM processed_files ORDER BY updated_on DESC LIMIT 10'
            )
            recent_successful = [{
                'file_name': row['file_name'],
                'created_on': row['created_on'].isoformat() if row['created_on'] else None,
                'updated_on': row['updated_on'].isoformat() if row['updated_on'] else None,
                'token_usage': row['token_usage'],
                'page_count': row['page_count'],
                'processing_duration': round(row['processing_duration'], 2) if row['processing_duration'] else None,
                'unique_id': row['unique_id']
            } for row in cursor.fetchall()]
            
            return {
                'total_files': total_files,
                'status_counts': status_counts,
                'recent_files_24h': recent_files,
                'failed_files': failed_files,
                'recent_successful': recent_successful,
                'token_statistics': {
                    'total_tokens': int(token_stats['total_tokens']) if token_stats['total_tokens'] else 0,
                    'avg_tokens_per_file': round(float(token_stats['avg_tokens']), 2) if token_stats['avg_tokens'] else 0,
                    'total_pages': int(token_stats['total_pages']) if token_stats['total_pages'] else 0,
                    'avg_pages_per_file': round(float(token_stats['avg_pages']), 2) if token_stats['avg_pages'] else 0,
                    'avg_processing_time': round(float(token_stats['avg_time']), 2) if token_stats['avg_time'] else 0
                },
                'last_updated': datetime.now().isoformat()
            }
        
        except Exception as e:
            return {'error': str(e)}
        
        finally:
            if conn:
                self.file_tracker._put_connection(conn)
    
    def get_system_status(self) -> Dict[str, Any]:
        """
        ? NO CHANGES NEEDED: This method doesn't query document_type
        """
        try:
            import requests
            
            # Check OCR API
            ocr_url = self.config.get('mineru_project.api_base_url', 'http://localhost:8000')
            try:
                response = requests.get(f"{ocr_url}/health", timeout=5)
                ocr_status = {
                    'status': 'healthy' if response.status_code == 200 else 'unhealthy',
                    'response_time_ms': response.elapsed.total_seconds() * 1000
                }
            except:
                ocr_status = {'status': 'error'}
            
            # Check Gemini API
            gemini_key = self.config.get('gemini.api_key')
            if gemini_key:
                try:
                    import google.generativeai as genai
                    genai.configure(api_key=gemini_key)
                    model = genai.GenerativeModel('gemini-2.0-flash-exp')
                    t0 = time.time()
                    r = model.generate_content('test')
                    rt = (time.time() - t0) * 1000
                    gemini_status = {
                        'status': 'healthy' if r.text else 'unhealthy',
                        'response_time_ms': rt
                    }
                except:
                    gemini_status = {'status': 'error'}
            else:
                gemini_status = {'status': 'not_configured'}
            
            # Check disk usage
            output_dir = Path(self.config.get('processing.output_folder', './processed_output/'))
            if output_dir.exists():
                import shutil
                total, used, free = shutil.disk_usage(str(output_dir))
                disk_usage = {
                    'total_gb': total / 1024 / 1024 / 1024,
                    'free_gb': free / 1024 / 1024 / 1024,
                    'usage_percent': round(used / total * 100, 1)
                }
            else:
                disk_usage = {'error': 'output dir not found'}
            
            return {
                'ocr_api': ocr_status,
                'gemini_api': gemini_status,
                'disk_usage': disk_usage,
                'configuration': {
                    'max_concurrent_files': self.config.get('processing.max_concurrent_files', 5),
                    'polling_interval_minutes': self.config.get('sftp.polling_interval_minutes', 5),
                    'output_directory': str(output_dir)
                }
            }
        
        except Exception as e:
            return {'error': str(e)}

if FLASK_AVAILABLE:
    from flask import Flask, render_template_string, jsonify
    app = Flask(__name__)
    monitor = None
    
    @app.route('/')
    def dashboard():
        global monitor
        if not monitor:
            monitor = PipelineMonitor()
        
        stats = monitor.get_statistics()
        sys_status = monitor.get_system_status()
        
        return render_template_string("""
        <!DOCTYPE html>
        <html>
        <head>
            <title>Pipeline Monitoring Dashboard</title>
            <style>
                body { font-family: Arial, sans-serif; margin: 20px; }
                .stat-box { border: 1px solid #ddd; padding: 15px; margin: 10px; display: inline-block; }
                .status-ok { color: green; }
                .status-error { color: red; }
            </style>
        </head>
        <body>
            <h1>Document Processing Pipeline Dashboard</h1>
            <h2>Statistics</h2>
            <div class="stat-box">
                <h3>Total Files: {{ stats.total_files }}</h3>
            </div>
            <div class="stat-box">
                <h3>Status Breakdown</h3>
                <ul>
                {% for status, count in stats.status_counts.items() %}
                    <li>{{ status }}: {{ count }}</li>
                {% endfor %}
                </ul>
            </div>
            <h2>System Status</h2>
            <div class="stat-box">
                <h3>OCR API: <span class="{{ 'status-ok' if sys_status.ocr_api.status == 'healthy' else 'status-error' }}">{{ sys_status.ocr_api.status }}</span></h3>
            </div>
            <div class="stat-box">
                <h3>Gemini API: <span class="{{ 'status-ok' if sys_status.gemini_api.status == 'healthy' else 'status-error' }}">{{ sys_status.gemini_api.status }}</span></h3>
            </div>
        </body>
        </html>
        """, stats=stats, sys_status=sys_status)
    
    @app.route('/api/stats')
    def api_stats():
        global monitor
        if not monitor:
            monitor = PipelineMonitor()
        return jsonify(monitor.get_statistics())
    
    @app.route('/api/status')
    def api_status():
        global monitor
        if not monitor:
            monitor = PipelineMonitor()
        return jsonify(monitor.get_system_status())

def run_console():
    monitor = PipelineMonitor()
    while True:
        print("Monitoring...")
        print(json.dumps(monitor.get_statistics(), indent=2))
        time.sleep(60)

def main():
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--mode', choices=['web', 'console'], default='web')
    args = parser.parse_args()
    
    if args.mode == 'web' and FLASK_AVAILABLE:
        app.run()
    else:
        run_console()

if __name__ == '__main__':
    main()
