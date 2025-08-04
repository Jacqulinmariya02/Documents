# Migration Guide: Performance Optimizations

## Overview
This guide provides step-by-step instructions for migrating from the original realtime API code to the performance-optimized version.

## Pre-Migration Checklist

### 1. Backup Current System
```bash
# Create backup of current codebase
cp -r /path/to/current/code /path/to/backup/$(date +%Y%m%d_%H%M%S)

# Export current database (if applicable)
# PostgreSQL example:
pg_dump your_database > backup_$(date +%Y%m%d_%H%M%S).sql
```

### 2. Environment Setup
```bash
# Create new virtual environment
python -m venv venv_optimized
source venv_optimized/bin/activate  # Linux/Mac
# venv_optimized\Scripts\activate   # Windows

# Install optimized requirements
pip install -r requirements_optimized.txt
```

### 3. Configuration Review
```bash
# Review current environment variables
cat .env

# Ensure all required variables are set:
# - REALTIMEAPI_AZURE_OPENAI_SERVICE_ENDPOINT
# - REALTIMEAPI_AZURE_OPENAI_SERVICE_KEY  
# - REALTIMEAPI_AZURE_OPENAI_DEPLOYMENT_MODEL_NAME
```

## Migration Steps

### Step 1: Replace Core Import Structure

**Before:**
```python
import asyncio
import json
import pytz
from rtclient import RTLowLevelClient, SessionUpdateMessage, ...
from azure.core.credentials import AzureKeyCredential
from appointment_db_manager import *
```

**After:**
```python
import asyncio
import json
import pytz
from functools import lru_cache
from typing import Optional, Dict, Any, List
from datetime import datetime
import weakref
import logging

# Lazy imports - only import when needed
def get_rtclient_imports():
    from rtclient import (...)
    return {...}
```

**Action Items:**
1. Replace all top-level imports with lazy import functions
2. Update all usage sites to call import functions
3. Test that all imports work correctly

### Step 2: Implement Connection Management

**Replace global variables:**
```python
# OLD
active_websocket = None
client = None
patient_context: Dict[str, Dict[str, Any]] = {}
```

**With optimized managers:**
```python
# NEW
connection_manager = ConnectionManager()
patient_context_manager = PatientContextManager()
```

**Action Items:**
1. Replace global variable declarations
2. Update all references to use manager methods
3. Configure TTL and size limits based on your needs

### Step 3: Update Database Operations

**Replace individual async wrappers:**
```python
# OLD
async def async_get_doctors_by_specialization(specialization: str):
    return await asyncio.to_thread(get_doctors_by_specialization, specialization)
```

**With centralized operations:**
```python
# NEW
async_db = AsyncDBOperations()
result = await async_db.get_doctors_by_specialization(specialization)
```

**Action Items:**
1. Remove individual async wrapper functions
2. Replace calls with `async_db` methods
3. Configure thread pool size for your load

### Step 4: Update Function Call Handler

**Key changes in `handle_function_call`:**
1. Add `caller_id` parameter to `send_function_call_result`
2. Use `patient_context_manager` instead of global dict
3. Use `async_db` methods instead of individual wrappers

**Action Items:**
1. Update function signature
2. Replace context access patterns
3. Update database operation calls
4. Test all function call flows

### Step 5: Update Message Handling

**Replace message receiver:**
```python
# OLD
async def receive_messages(client: RTLowLevelClient, caller_id: str, logger):
    while not client.closed:
        message = await client.recv()
        # Handle message types with long match statement
```

**With optimized version:**
```python
# NEW
async def receive_messages(client, caller_id: str, logger):
    try:
        while not client.closed:
            message = await asyncio.wait_for(client.recv(), timeout=30.0)
            await handle_message(message, client, caller_id, logger)
    except Exception as e:
        logger.error(f"Critical error: {str(e)}")
    finally:
        connection_manager._clients.pop(caller_id, None)
```

**Action Items:**
1. Add timeout handling
2. Separate message handling logic
3. Add proper cleanup in finally block

### Step 6: Update Audio Handling

**Update function signatures:**
```python
# OLD
async def receive_audio_for_outbound(data):
async def stop_audio():
async def init_websocket(socket):

# NEW  
async def receive_audio_for_outbound(data, caller_id: str):
async def stop_audio(caller_id: str):
async def init_websocket(socket, caller_id: str):
```

**Action Items:**
1. Add `caller_id` parameters to audio functions
2. Use connection manager for websocket access
3. Update all call sites with caller_id

## Testing Strategy

### 1. Unit Tests
```bash
# Run existing tests to ensure compatibility
pytest tests/ -v

# Run performance benchmarks
pytest tests/test_performance.py --benchmark-only
```

### 2. Integration Tests
```python
# Test key workflows
async def test_patient_lookup_cached():
    # Test that repeated lookups use cache
    pass

async def test_connection_cleanup():
    # Test that connections are properly cleaned up
    pass

async def test_memory_limits():
    # Test that memory usage stays within limits
    pass
```

### 3. Load Testing
```bash
# Use locust or similar tool to test concurrent users
locust -f load_test.py --host=http://localhost:8000
```

## Configuration Tuning

### Development Settings
```python
# For development/testing
PatientContextManager(max_size=100, ttl_seconds=300)  # 5 minutes
AsyncDBOperations(max_workers=5)
```

### Production Settings
```python
# For production
PatientContextManager(max_size=5000, ttl_seconds=7200)  # 2 hours  
AsyncDBOperations(max_workers=20)
```

### Environment Variables
```bash
# Add to .env file
PATIENT_CACHE_SIZE=5000
PATIENT_CACHE_TTL=7200
DB_THREAD_POOL_SIZE=20
LOG_LEVEL=INFO
```

## Monitoring Setup

### 1. Memory Monitoring
```python
import psutil
import logging

def log_memory_usage():
    process = psutil.Process()
    memory_mb = process.memory_info().rss / 1024 / 1024
    logging.info(f"Memory usage: {memory_mb:.2f} MB")
```

### 2. Performance Metrics
```python
import time
from functools import wraps

def measure_time(func):
    @wraps(func)
    async def wrapper(*args, **kwargs):
        start = time.time()
        result = await func(*args, **kwargs)
        duration = time.time() - start
        logging.info(f"{func.__name__} took {duration:.3f}s")
        return result
    return wrapper
```

### 3. Cache Hit Rates
```python
# Add to PatientContextManager
def get_cache_stats(self):
    return {
        'size': len(self._context),
        'max_size': self.max_size,
        'hit_rate': self._hits / (self._hits + self._misses) if (self._hits + self._misses) > 0 else 0
    }
```

## Rollback Plan

### If Issues Occur:
1. **Immediate Rollback**
   ```bash
   # Stop new deployment
   kubectl rollout undo deployment/healthcare-assistant
   
   # Or restore from backup
   cp -r /path/to/backup/* /path/to/current/code/
   ```

2. **Database Rollback**
   ```bash
   # Restore database if schema changed
   psql your_database < backup_YYYYMMDD_HHMMSS.sql
   ```

3. **Configuration Rollback**
   ```bash
   # Restore previous environment
   cp .env.backup .env
   ```

## Post-Migration Validation

### 1. Functional Testing
- [ ] Patient lookup works correctly
- [ ] Appointment booking functions
- [ ] Audio streaming works
- [ ] Error handling works properly

### 2. Performance Validation
- [ ] Response times improved
- [ ] Memory usage is stable
- [ ] Database query count reduced
- [ ] No memory leaks detected

### 3. Monitoring Setup
- [ ] Logging is working
- [ ] Metrics are being collected
- [ ] Alerts are configured
- [ ] Dashboard is updated

## Common Issues & Solutions

### Issue 1: Import Errors
**Problem:** Lazy imports failing
**Solution:** 
```python
# Add error handling in import functions
def get_rtclient_imports():
    try:
        from rtclient import RTLowLevelClient
        return {'RTLowLevelClient': RTLowLevelClient}
    except ImportError as e:
        logging.error(f"Failed to import rtclient: {e}")
        raise
```

### Issue 2: Cache Memory Issues
**Problem:** Cache growing too large
**Solution:**
```python
# Reduce cache size and TTL
PatientContextManager(max_size=1000, ttl_seconds=1800)  # 30 minutes
```

### Issue 3: Connection Pool Exhaustion
**Problem:** Too many database connections
**Solution:**
```python
# Reduce thread pool size
AsyncDBOperations(max_workers=10)
```

### Issue 4: Timeout Issues
**Problem:** Operations timing out
**Solution:**
```python
# Increase timeout values
message = await asyncio.wait_for(client.recv(), timeout=60.0)
```

## Support & Troubleshooting

### Logging Configuration
```python
import logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
```

### Debug Mode
```python
# Enable debug logging for troubleshooting
logging.getLogger('healthcare_assistant').setLevel(logging.DEBUG)
```

### Performance Profiling
```python
# Add memory profiling
from memory_profiler import profile

@profile
def your_function():
    # Your code here
    pass
```

This migration guide ensures a smooth transition to the optimized codebase while maintaining system reliability and performance.