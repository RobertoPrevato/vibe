# HTTP/2 Client - Low-Level Implementation

A ground-up implementation of an HTTP/2 client in Python with SSL/TLS context management and connection pooling.

## Features

- ✅ **SSL/TLS Context Management**: Secure connections with modern TLS settings and ALPN negotiation
- ✅ **HTTP/2 Protocol**: Frame handling, stream multiplexing, and HPACK header compression
- ✅ **Connection Pooling**: Efficient connection reuse with configurable pool sizes
- ✅ **Flow Control**: Proper window management and data acknowledgment
- ✅ **Thread-Safe**: Safe for concurrent usage across multiple threads
- ✅ **Automatic Cleanup**: Background thread removes idle connections

## Architecture

### Components

1. **HTTP2Connection**: Manages a single HTTP/2 connection
   - SSL/TLS socket management
   - HTTP/2 frame handling using h2 library
   - Stream multiplexing (multiple requests on one connection)
   - ALPN protocol negotiation

2. **ConnectionPool**: Manages multiple connections
   - Per-host connection limits
   - Connection reuse
   - Automatic idle connection cleanup
   - Thread-safe operations

3. **HTTP2Client**: High-level interface
   - Simple GET/POST methods
   - URL parsing
   - Connection pool integration

## Installation

```bash
pip install -r requirements.txt
```

The only dependency is `h2` for HTTP/2 protocol handling. Everything else (SSL context, connection pooling, socket management) is built from scratch.

## Usage

### Basic Example

```python
from http2_client import HTTP2Client

# Create client with connection pooling
client = HTTP2Client(pool_size=10, connections_per_host=2)

try:
    # Make a GET request
    response = client.get('https://www.google.com/')
    print(f"Status: {response['status']}")
    print(f"Data: {response['data'][:100]}")
    
finally:
    client.close()
```

### Custom Headers

```python
headers = {
    'user-agent': 'MyApp/1.0',
    'accept': 'application/json'
}
response = client.get('https://api.example.com/data', headers=headers)
```

### POST Request

```python
import json

data = json.dumps({"key": "value"}).encode('utf-8')
headers = {'content-type': 'application/json'}

response = client.post('https://api.example.com/endpoint', 
                       data=data, 
                       headers=headers)
```

### Connection Reuse

```python
# Multiple requests automatically reuse connections
client = HTTP2Client()

for i in range(10):
    response = client.get('https://www.google.com/')
    # Connections are automatically pooled and reused
```

## SSL/TLS Configuration

The implementation includes:

- **ALPN Protocol Negotiation**: Advertises 'h2' (HTTP/2) during TLS handshake
- **Certificate Verification**: Validates server certificates
- **Modern TLS**: Minimum TLS 1.2
- **Hostname Verification**: Ensures certificate matches hostname

### Custom SSL Context

```python
import ssl
from http2_client import HTTP2Connection

# Create custom SSL context
context = ssl.create_default_context()
context.minimum_version = ssl.TLSVersion.TLSv1_3
context.set_alpn_protocols(['h2'])

# Use with connection
conn = HTTP2Connection('example.com', 443, ssl_context=context)
```

## Connection Pooling

### Configuration

```python
client = HTTP2Client(
    pool_size=20,              # Max total connections
    connections_per_host=3     # Max per host
)
```

### Pool Behavior

- Connections are reused when available
- New connections created up to `max_per_host` limit
- Idle connections cleaned up after 5 minutes
- Background thread runs cleanup every 60 seconds

## HTTP/2 Features

### Stream Multiplexing

Multiple requests can be sent simultaneously on a single connection:

```python
conn = HTTP2Connection('example.com', 443)
conn.connect()

# Send multiple requests without waiting
stream1 = conn.send_request('GET', '/path1')
stream2 = conn.send_request('GET', '/path2')
stream3 = conn.send_request('GET', '/path3')

# Receive responses
response1 = conn.receive_response(stream1)
response2 = conn.receive_response(stream2)
response3 = conn.receive_response(stream3)
```

### Flow Control

The implementation handles:
- Window size management
- Data acknowledgment
- Automatic flow control updates

## Error Handling

```python
try:
    response = client.get('https://example.com/')
except TimeoutError:
    print("Request timed out")
except ssl.SSLError:
    print("SSL error occurred")
except Exception as e:
    print(f"Error: {e}")
```

## Testing

### Option 1: Test with Public Servers (No Docker Required)

The quickest way to verify the client works:

```bash
python test_public.py
```

This tests against well-known HTTP/2 servers like Google, Cloudflare, and GitHub.

### Option 2: Test with Local Docker Server

Setup a local HTTP/2 test server:

**On Windows:**
```powershell
powershell -ExecutionPolicy Bypass -File setup_test_server.ps1
python test_local.py
```

**On Linux/Mac:**
```bash
bash setup_test_server.sh
python test_local.py
```

The setup script will:
1. Generate self-signed certificates
2. Create nginx configuration for HTTP/2
3. Start Docker container on port 8443

**Manual Setup:**
```bash
# Generate certificates
mkdir -p certs
openssl req -x509 -newkey rsa:4096 -nodes \
  -keyout certs/server.key -out certs/server.crt \
  -days 365 -subj "/C=US/ST=Test/L=Test/O=Test/CN=localhost"

# Start server
docker run -d -p 8443:443 --name http2-server \
  -v $(pwd)/nginx-http2.conf:/etc/nginx/nginx.conf:ro \
  -v $(pwd)/certs:/etc/nginx/ssl:ro \
  nginx:alpine
```

**Cleanup:**
```bash
docker stop http2-server && docker rm http2-server
```

## Run Examples

```bash
python http2_client.py
```

This will demonstrate:
1. Simple GET request
2. Custom headers
3. Connection reuse
4. POST request with JSON data

## Quick Start with Docker

The easiest way to test the HTTP/2 client:

```bash
# 1. Start HTTP/2 test server (choose one option)

# Option A: Using nginx with HTTP/2 (recommended)
docker run -d -p 8443:443 --name http2-server \
  -v $(pwd)/nginx-http2.conf:/etc/nginx/nginx.conf:ro \
  -v $(pwd)/certs:/etc/nginx/ssl:ro \
  nginx:alpine

# Option B: Using a dedicated HTTP/2 test server
docker run -d -p 8443:8443 --name http2-server \
  -e PORT=8443 \
  mccutchen/go-httpbin

# 2. Install dependencies
pip install -r requirements.txt

# 3. Run tests against local server
python test_local.py

# 4. Cleanup
docker stop http2-server && docker rm http2-server
```

## Requirements

- Python 3.7+
- h2 library (HTTP/2 protocol implementation)
- Docker (for local testing)

## Implementation Details

### Low-Level Components

1. **Socket Management**: Raw TCP sockets with SSL/TLS wrapping
2. **HTTP/2 Frames**: Handled by h2 library for proper encoding/decoding
3. **HPACK Compression**: Automatic header compression via h2
4. **Thread Safety**: Locks protect shared connection state

### Performance Optimizations

- Connection reuse reduces SSL/TLS handshake overhead
- Stream multiplexing allows concurrent requests
- Configurable pool sizes for different workloads
- Automatic cleanup prevents resource leaks

## License

This is an educational example implementation.
