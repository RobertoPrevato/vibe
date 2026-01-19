"""
Test async HTTP/2 client against public HTTP/2 servers.
This validates the client works without needing Docker.
"""

import asyncio
from http2_client import HTTP2Client, HTTP2Connection


async def test_public_servers():
    """Test against well-known public HTTP/2 servers."""
    print("Testing HTTP/2 Client Against Public Servers")
    print("=" * 60)
    
    async with HTTP2Client(pool_size=10, connections_per_host=2) as client:
        # Test 1: Google (known HTTP/2 support)
        print("\n1. Testing with Google:")
        try:
            response = await client.get('https://www.google.com/')
            print(f"   ✓ Status: {response['status']}")
            print(f"   ✓ Data length: {len(response['data'])} bytes")
            print(f"   ✓ Headers count: {len(response['headers'])}")
        except Exception as e:
            print(f"   ✗ Error: {e}")
        
        # Test 2: Cloudflare (known HTTP/2 support)
        print("\n2. Testing with Cloudflare:")
        try:
            response = await client.get('https://cloudflare.com/')
            print(f"   ✓ Status: {response['status']}")
            print(f"   ✓ Data length: {len(response['data'])} bytes")
        except Exception as e:
            print(f"   ✗ Error: {e}")
        
        # Test 3: HTTP/2 test site
        print("\n3. Testing with HTTP2.Pro:")
        try:
            response = await client.get('https://http2.pro/doc/api')
            print(f"   ✓ Status: {response['status']}")
            print(f"   ✓ Data length: {len(response['data'])} bytes")
        except Exception as e:
            print(f"   ✗ Error: {e}")
        
        # Test 4: GitHub API (HTTP/2)
        print("\n4. Testing with GitHub API:")
        try:
            response = await client.get('https://api.github.com/')
            print(f"   ✓ Status: {response['status']}")
            print(f"   ✓ Response: {response['data'][:100].decode('utf-8', errors='ignore')}...")
        except Exception as e:
            print(f"   ✗ Error: {e}")
        
        # Test 5: Multiple requests (connection reuse)
        print("\n5. Testing Connection Reuse (5 requests to Google):")
        try:
            for i in range(5):
                response = await client.get('https://www.google.com/')
                print(f"   ✓ Request {i+1}: Status {response['status']}")
        except Exception as e:
            print(f"   ✗ Error: {e}")
        
        # Test 6: Custom headers
        print("\n6. Testing with Custom Headers:")
        try:
            headers = {
                'user-agent': 'HTTP2Client/1.0 TestScript',
                'accept': 'text/html'
            }
            response = await client.get('https://www.google.com/', headers=headers)
            print(f"   ✓ Status: {response['status']}")
            print(f"   ✓ Custom headers sent successfully")
        except Exception as e:
            print(f"   ✗ Error: {e}")
        
        # Test 7: Concurrent requests
        print("\n7. Testing Concurrent Requests (5 parallel to Google):")
        try:
            tasks = [client.get('https://www.google.com/') for _ in range(5)]
            responses = await asyncio.gather(*tasks)
            for i, response in enumerate(responses):
                print(f"   ✓ Concurrent request {i+1}: Status {response['status']}")
        except Exception as e:
            print(f"   ✗ Error: {e}")
    
    print("\n" + "=" * 60)
    print("Public server tests completed!")


async def verify_http2_protocol():
    """Verify that HTTP/2 is actually being used."""
    print("\n\nVerifying HTTP/2 Protocol Usage")
    print("=" * 60)
    
    try:
        conn = HTTP2Connection('www.google.com', 443)
        await conn.connect()
        
        # Check negotiated protocol
        ssl_object = conn.writer.get_extra_info('ssl_object')
        negotiated = ssl_object.selected_alpn_protocol()
        print(f"\nNegotiated protocol: {negotiated}")
        
        if negotiated == 'h2':
            print("✓ HTTP/2 successfully negotiated!")
        else:
            print(f"✗ Warning: Expected 'h2' but got '{negotiated}'")
        
        # Send a request
        stream_id = await conn.send_request('GET', '/')
        print(f"✓ Request sent on stream {stream_id}")
        
        response = await conn.receive_response(stream_id)
        print(f"✓ Response received: Status {response['status']}")
        
        await conn.close()
        
    except Exception as e:
        print(f"✗ Error during protocol verification: {e}")
    
    print("=" * 60)


async def main():
    await test_public_servers()
    await verify_http2_protocol()
    
    print("\n" + "=" * 60)
    print("All tests completed!")
    print("\nNote: These tests use real public servers.")
    print("For local testing with Docker, run: python test_local.py")


if __name__ == "__main__":
    asyncio.run(main())
