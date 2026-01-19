"""
Test script for HTTP/2 client against local Docker server.

Before running, setup the test server:
    Windows: powershell -ExecutionPolicy Bypass -File setup_test_server.ps1
    Linux/Mac: bash setup_test_server.sh

Or manually:
    docker run -d -p 8443:443 --name http2-server \
      -v $(pwd)/nginx-http2.conf:/etc/nginx/nginx.conf:ro \
      -v $(pwd)/certs:/etc/nginx/ssl:ro \
      nginx:alpine

Alternative - Test with public HTTP/2 endpoints:
    python test_public.py
"""

import ssl
import json
from http2_client import HTTP2Client, HTTP2Connection


def disable_ssl_verification():
    """
    Create SSL context that doesn't verify certificates.
    Only use for testing with self-signed certificates!
    """
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    context.set_alpn_protocols(['h2', 'http/1.1'])
    return context


def test_local_server():
    """Test HTTP/2 client against local Docker server."""
    print("Testing HTTP/2 Client Against Local Server")
    print("=" * 60)
    
    # For self-signed certificates, disable verification
    ssl_context = disable_ssl_verification()
    
    # Test 1: Direct connection test
    print("\n1. Testing Direct Connection:")
    try:
        conn = HTTP2Connection('localhost', 8443, ssl_context=ssl_context)
        conn.connect()
        
        stream_id = conn.send_request('GET', '/get')
        response = conn.receive_response(stream_id)
        
        print(f"   ✓ Status: {response['status']}")
        print(f"   ✓ Data length: {len(response['data'])} bytes")
        print(f"   ✓ HTTP/2 connection successful")
        
        conn.close()
    except Exception as e:
        print(f"   ✗ Error: {e}")
        print("   Make sure Docker container is running:")
        print("   docker run -d -p 8443:443 --name http2-test-server kennethreitz/httpbin")
        return
    
    # Test 2: Using HTTP2Client with custom SSL context
    print("\n2. Testing HTTP2Client:")
    
    # Monkey-patch to use our SSL context for testing
    original_create_ssl_context = HTTP2Connection._create_ssl_context
    HTTP2Connection._create_ssl_context = lambda self: ssl_context
    
    try:
        client = HTTP2Client(pool_size=5, connections_per_host=2)
        
        # GET request
        print("   a) GET request:")
        response = client.get('https://localhost:8443/get')
        print(f"      ✓ Status: {response['status']}")
        
        # POST request
        print("   b) POST request:")
        post_data = json.dumps({"test": "data", "timestamp": "2026-01-19"}).encode('utf-8')
        headers = {'content-type': 'application/json'}
        response = client.post('https://localhost:8443/post', data=post_data, headers=headers)
        print(f"      ✓ Status: {response['status']}")
        
        # Multiple requests (connection reuse)
        print("   c) Connection reuse test (5 requests):")
        for i in range(5):
            response = client.get('https://localhost:8443/get')
            print(f"      ✓ Request {i+1}: Status {response['status']}")
        
        # Custom headers
        print("   d) Custom headers:")
        custom_headers = {
            'user-agent': 'HTTP2TestClient/1.0',
            'x-custom-header': 'test-value'
        }
        response = client.get('https://localhost:8443/headers', headers=custom_headers)
        print(f"      ✓ Status: {response['status']}")
        
        # Delay endpoint (if available)
        print("   e) Testing with delay endpoint:")
        try:
            response = client.get('https://localhost:8443/delay/2')
            print(f"      ✓ Status: {response['status']}")
        except Exception as e:
            print(f"      ⚠ Delay endpoint not available: {e}")
        
        client.close()
        
    finally:
        # Restore original method
        HTTP2Connection._create_ssl_context = original_create_ssl_context
    
    # Test 3: Concurrent requests
    print("\n3. Testing Stream Multiplexing:")
    try:
        conn = HTTP2Connection('localhost', 8443, ssl_context=ssl_context)
        conn.connect()
        
        # Send multiple requests without waiting
        stream_ids = []
        for i in range(3):
            stream_id = conn.send_request('GET', f'/get?request={i+1}')
            stream_ids.append(stream_id)
            print(f"   ✓ Sent request {i+1} (stream {stream_id})")
        
        # Receive all responses
        for i, stream_id in enumerate(stream_ids):
            response = conn.receive_response(stream_id)
            print(f"   ✓ Received response {i+1} (stream {stream_id}): Status {response['status']}")
        
        conn.close()
    except Exception as e:
        print(f"   ✗ Error: {e}")
    
    print("\n" + "=" * 60)
    print("Testing Complete!")
    print("\nTo stop the test server:")
    print("  docker stop http2-test-server && docker rm http2-test-server")


def test_connection_pool():
    """Test connection pool behavior."""
    print("\n4. Testing Connection Pool:")
    
    ssl_context = disable_ssl_verification()
    HTTP2Connection._create_ssl_context = lambda self: ssl_context
    
    try:
        client = HTTP2Client(pool_size=10, connections_per_host=2)
        
        print("   Making 10 requests to test pooling:")
        for i in range(10):
            response = client.get('https://localhost:8443/get')
            print(f"   ✓ Request {i+1}: Status {response['status']}")
        
        print("   ✓ Connection pool test complete")
        client.close()
        
    except Exception as e:
        print(f"   ✗ Error: {e}")


if __name__ == "__main__":
    print("\n⚠ WARNING: This test disables SSL certificate verification")
    print("⚠ Only use for testing with local self-signed certificates!\n")
    
    test_local_server()
    test_connection_pool()
    
    print("\n" + "=" * 60)
    print("All tests completed!")
