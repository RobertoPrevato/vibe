# HTTP Client - HTTP/2 with HTTP/1.1 Fallback

A ground-up implementation of an async HTTP client in Python with automatic HTTP/2 support and HTTP/1.1 fallback.

## Features

- ✅ **HTTP/2 Support**: Stream multiplexing, HPACK compression, flow control
- ✅ **HTTP/1.1 Fallback**: Automatic fallback when HTTP/2 is not available
- ✅ **Automatic Protocol Detection**: ALPN negotiation determines best protocol
- ✅ **SSL/TLS Context Management**: Secure connections with modern TLS settings
- ✅ **Connection Pooling**: Efficient connection reuse with configurable pool sizes
- ✅ **Async/Await**: Built on asyncio for non-blocking I/O
- ✅ **High-Level API**: Simple `ClientSession` class for easy use
- ✅ **Thread-Safe**: Safe for concurrent usage

## Architecture

### Components

1. **Response**: Response object with `status`, `headers`, `data`, `text`, and `ok` properties

2. **HTTP11Connection**: HTTP/1.1 connection using h11 library
   - Keep-alive connection reuse
   - Proper request/response cycle management

3. **HTTP2Connection**: HTTP/2 connection using h2 library
   - Stream multiplexing (multiple requests on one connection)
   - HPACK header compression
   - Flow control

4. **ConnectionPool**: Manages connections with automatic protocol detection
   - Per-host connection limits
   - Protocol caching to avoid repeated detection
   - Automatic idle connection cleanup

5. **ClientSession**: High-level interface (recommended)
   - Automatic protocol selection
   - Default headers
   - JSON support
   - All HTTP methods (GET, POST, PUT, PATCH, DELETE, HEAD, OPTIONS)

6. **HTTP2Client**: HTTP/2 specific client (legacy)

## Installation

```bash
pip install -r requirements.txt
```

Dependencies:
- `h2` - HTTP/2 protocol handling
- `h11` - HTTP/1.1 protocol handling

## Usage

### ClientSession (Recommended)

```python
import asyncio
from http2_client import ClientSession

async def main():
    async with ClientSession() as session:
        # GET request
        response = await session.get('https://example.com/')
        print(f"Status: {response.status}")
        print(f"Body: {response.text}")
        
        # POST with JSON
        response = await session.post(
            'https://api.example.com/data',
            json_data={'key': 'value'}
        )
        
        # POST with raw data
        response = await session.post(
            'https://api.example.com/upload',
            data=b'raw bytes here',
            headers={'Content-Type': 'application/octet-stream'}
        )

asyncio.run(main())
```

### With Default Headers

```python
async with ClientSession(
    default_headers={'User-Agent': 'MyApp/1.0'},
    timeout=60.0
) as session:
    response = await session.get('https://api.example.com/')
```

### Concurrent Requests

```python
async with ClientSession() as session:
    # Launch concurrent requests
    tasks = [
        session.get('https://api.example.com/1'),
        session.get('https://api.example.com/2'),
        session.get('https://api.example.com/3'),
    ]
    responses = await asyncio.gather(*tasks)
    
    for resp in responses:
        print(f"Status: {resp.status}")
```

### All HTTP Methods

```python
async with ClientSession() as session:
    await session.get(url)
    await session.post(url, data=b'...')
    await session.put(url, json_data={...})
    await session.patch(url, data='...')
    await session.delete(url)
    await session.head(url)
    await session.options(url)
```

### Response Object

```python
response = await session.get('https://example.com/')

response.status    # int: HTTP status code (200, 404, etc.)
response.headers   # dict: Response headers
response.data      # bytes: Raw response body
response.text      # str: Response body as string
response.ok        # bool: True if status is 2xx
```

### HTTP/2 Specific (Low-Level)

```python
from http2_client import HTTP2Client

async with HTTP2Client() as client:
    response = await client.get('https://http2-only-server.com/')
    print(f"Status: {response.status}")
```

## Protocol Detection

The client automatically detects HTTP/2 support via ALPN (Application-Layer Protocol Negotiation) during the TLS handshake:

1. Client connects and proposes `['h2', 'http/1.1']` via ALPN
2. Server selects the best supported protocol
3. Client creates the appropriate connection type
4. Protocol choice is cached for future connections to the same host

```
[Pool] Detected protocol h2 for httpbin.org:443
[Pool] Created new HTTP/2 connection to httpbin.org:443

[Pool] Detected protocol http/1.1 for legacy-server.com:443
[Pool] Created new HTTP/1.1 connection to legacy-server.com:443
```

## SSL/TLS Configuration

Default settings:
- ALPN protocols: `['h2', 'http/1.1']`
- Minimum TLS version: 1.2
- Certificate verification enabled
- Hostname verification enabled

### Custom SSL Context

```python
import ssl
from http2_client import HTTP2Connection

context = ssl.create_default_context()
context.minimum_version = ssl.TLSVersion.TLSv1_3
context.set_alpn_protocols(['h2'])

conn = HTTP2Connection('example.com', 443, ssl_context=context)
```

## Connection Pooling

### Configuration

```python
session = ClientSession(
    pool_size=20,              # Max total connections
    connections_per_host=3     # Max per host
)
```

### Pool Behavior

- Connections are reused when available
- Protocol detection results are cached
- New connections created up to `max_per_host` limit
- Idle connections cleaned up after 5 minutes
- Background task runs cleanup every 60 seconds

## Error Handling

```python
try:
    response = await session.get('https://example.com/')
except TimeoutError:
    print("Request timed out")
except ssl.SSLError:
    print("SSL error occurred")
except ConnectionError:
    print("Connection failed")
except RuntimeError:
    print("Session is closed")
```

## Testing

### Test with Public Servers

```bash
python test_public.py
```

### Test with Local Docker Server

```bash
# Setup
bash setup_test_server.sh

# Test
python test_local.py

# Cleanup
docker stop http2-server && docker rm http2-server
```

## Run Examples

```bash
python http2_client.py
```

## Requirements

- Python 3.7+
- h2 (HTTP/2 protocol)
- h11 (HTTP/1.1 protocol)
- Docker (for local testing)

## License

This is an educational example implementation.
