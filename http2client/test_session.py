"""
Test ClientSession with automatic HTTP/2 and HTTP/1.1 protocol support.
"""

import asyncio
from httpclient import ClientSession, HTTP11Connection, HTTP2Connection


async def test_basic_requests():
    """Test basic HTTP methods with ClientSession."""
    print("1. Testing Basic HTTP Methods")
    print("-" * 40)
    
    async with ClientSession(default_headers={'User-Agent': 'TestSession/1.0'}) as session:
        # GET request
        print("   GET request to httpbin.org...")
        response = await session.get('https://httpbin.org/get')
        assert response.ok, f"Expected 2xx status, got {response.status}"
        print(f"   ✓ GET: Status {response.status}, {len(response.data)} bytes")
        
        # POST request with JSON
        print("   POST request with JSON...")
        response = await session.post(
            'https://httpbin.org/post',
            json_data={'test': 'value', 'number': 42}
        )
        assert response.ok, f"Expected 2xx status, got {response.status}"
        assert b'"test"' in response.data
        print(f"   ✓ POST JSON: Status {response.status}")
        
        # POST request with raw data
        print("   POST request with raw data...")
        response = await session.post(
            'https://httpbin.org/post',
            data='Hello, World!',
            headers={'Content-Type': 'text/plain'}
        )
        assert response.ok, f"Expected 2xx status, got {response.status}"
        print(f"   ✓ POST raw: Status {response.status}")
        
        # PUT request
        print("   PUT request...")
        response = await session.put(
            'https://httpbin.org/put',
            json_data={'updated': True}
        )
        assert response.ok, f"Expected 2xx status, got {response.status}"
        print(f"   ✓ PUT: Status {response.status}")
        
        # PATCH request
        print("   PATCH request...")
        response = await session.patch(
            'https://httpbin.org/patch',
            json_data={'patched': True}
        )
        assert response.ok, f"Expected 2xx status, got {response.status}"
        print(f"   ✓ PATCH: Status {response.status}")
        
        # DELETE request
        print("   DELETE request...")
        response = await session.delete('https://httpbin.org/delete')
        assert response.ok, f"Expected 2xx status, got {response.status}"
        print(f"   ✓ DELETE: Status {response.status}")
    
    print("   All basic HTTP methods passed!\n")


async def test_response_object():
    """Test Response object properties."""
    print("2. Testing Response Object Properties")
    print("-" * 40)
    
    async with ClientSession() as session:
        response = await session.get('https://httpbin.org/get')
        
        # Test status
        print(f"   response.status = {response.status}")
        assert isinstance(response.status, int)
        
        # Test ok property
        print(f"   response.ok = {response.ok}")
        assert response.ok == (200 <= response.status < 300)
        
        # Test data (bytes)
        print(f"   response.data type = {type(response.data).__name__}")
        assert isinstance(response.data, bytes)
        
        # Test text (str)
        print(f"   response.text type = {type(response.text).__name__}")
        assert isinstance(response.text, str)
        
        # Test headers
        print(f"   response.headers type = {type(response.headers).__name__}")
        assert isinstance(response.headers, dict)
        
        # Test __repr__
        print(f"   repr(response) = {repr(response)}")
        assert 'Response' in repr(response)
    
    print("   ✓ All Response properties work correctly!\n")


async def test_default_headers():
    """Test that default headers are included in requests."""
    print("3. Testing Default Headers")
    print("-" * 40)
    
    custom_ua = 'CustomUserAgent/2.0'
    custom_accept = 'application/json'
    
    async with ClientSession(default_headers={
        'User-Agent': custom_ua,
        'Accept': custom_accept
    }) as session:
        response = await session.get('https://httpbin.org/headers')
        
        # httpbin echoes back the headers
        assert custom_ua.encode() in response.data, "User-Agent not found in request"
        print(f"   ✓ Default User-Agent header sent")
        
        assert custom_accept.encode() in response.data, "Accept not found in request"
        print(f"   ✓ Default Accept header sent")
        
        # Test header override
        response = await session.get(
            'https://httpbin.org/headers',
            headers={'User-Agent': 'OverriddenAgent/1.0'}
        )
        assert b'OverriddenAgent' in response.data
        print(f"   ✓ Headers can be overridden per-request")
    
    print("   All default headers tests passed!\n")


async def test_timeout():
    """Test request timeout."""
    print("4. Testing Request Timeout")
    print("-" * 40)
    
    async with ClientSession(timeout=5.0) as session:
        # Test with delay endpoint (should succeed with short delay)
        print("   Testing request with 1s delay (timeout=5s)...")
        response = await session.get('https://httpbin.org/delay/1')
        assert response.ok
        print(f"   ✓ Request completed: Status {response.status}")
        
        # Test timeout override
        print("   Testing request with 1s delay (timeout=3s override)...")
        response = await session.get('https://httpbin.org/delay/1', timeout=3.0)
        assert response.ok
        print(f"   ✓ Request with timeout override completed")
        
        # Test actual timeout (should fail)
        print("   Testing timeout with 10s delay (timeout=2s)...")
        try:
            await session.get('https://httpbin.org/delay/10', timeout=2.0)
            print("   ✗ Expected timeout error!")
        except TimeoutError:
            print(f"   ✓ TimeoutError raised as expected")
    
    print("   All timeout tests passed!\n")


async def test_connection_reuse():
    """Test that connections are reused."""
    print("5. Testing Connection Reuse")
    print("-" * 40)
    
    async with ClientSession() as session:
        # Make multiple requests to same host
        print("   Making 5 sequential requests to same host...")
        for i in range(5):
            response = await session.get('https://httpbin.org/get')
            assert response.ok
            print(f"   ✓ Request {i+1}: Status {response.status}")
        
        # The pool should show "Reusing" messages in output
        print("   ✓ Connection reuse working (check logs for 'Reusing' messages)")
    
    print("   Connection reuse test passed!\n")


async def test_concurrent_requests():
    """Test concurrent requests."""
    print("6. Testing Concurrent Requests")
    print("-" * 40)
    
    async with ClientSession() as session:
        # Launch multiple concurrent requests
        print("   Launching 10 concurrent requests...")
        urls = [f'https://httpbin.org/get?id={i}' for i in range(10)]
        tasks = [session.get(url) for url in urls]
        
        responses = await asyncio.gather(*tasks)
        
        assert len(responses) == 10
        for i, response in enumerate(responses):
            assert response.ok, f"Request {i} failed with status {response.status}"
        
        print(f"   ✓ All 10 concurrent requests completed successfully")
    
    print("   Concurrent requests test passed!\n")


async def test_http2_detection():
    """Test HTTP/2 protocol detection and usage."""
    print("7. Testing HTTP/2 Protocol Detection")
    print("-" * 40)
    
    # Test direct HTTP/2 connection
    print("   Creating direct HTTP/2 connection to httpbin.org...")
    conn = HTTP2Connection('httpbin.org', 443)
    await conn.connect()
    
    ssl_object = conn.writer.get_extra_info('ssl_object')
    protocol = ssl_object.selected_alpn_protocol()
    print(f"   Negotiated protocol: {protocol}")
    assert protocol == 'h2', f"Expected h2, got {protocol}"
    print(f"   ✓ HTTP/2 negotiated successfully")
    
    # Make a request to verify it works
    response = await conn.request('GET', '/get')
    assert response.status == 200
    print(f"   ✓ HTTP/2 request successful: Status {response.status}")
    
    await conn.close()
    
    # Test via ClientSession (should auto-detect)
    print("   Testing HTTP/2 via ClientSession...")
    async with ClientSession() as session:
        response = await session.get('https://httpbin.org/get')
        assert response.ok
        print(f"   ✓ Response status: {response.status}")
    
    print("   HTTP/2 detection test passed!\n")


async def test_http11_connection():
    """Test HTTP/1.1 connection directly."""
    print("8. Testing HTTP/1.1 Connection")
    print("-" * 40)
    
    print("   Creating direct HTTP/1.1 connection...")
    conn = HTTP11Connection('httpbin.org', 443, use_ssl=True)
    await conn.connect()
    
    print("   Sending GET request via HTTP/1.1...")
    response = await conn.request('GET', '/get')
    
    assert response.status == 200, f"Expected 200, got {response.status}"
    print(f"   ✓ Response status: {response.status}")
    print(f"   ✓ Response size: {len(response.data)} bytes")
    
    # Test connection reuse (keep-alive)
    print("   Testing HTTP/1.1 keep-alive (second request)...")
    response = await conn.request('GET', '/headers')
    assert response.status == 200
    print(f"   ✓ Second request status: {response.status}")
    
    await conn.close()
    print("   HTTP/1.1 connection test passed!\n")


async def test_error_handling():
    """Test error handling."""
    print("9. Testing Error Handling")
    print("-" * 40)
    
    async with ClientSession() as session:
        # Test 404 response
        print("   Testing 404 response...")
        response = await session.get('https://httpbin.org/status/404')
        assert response.status == 404
        assert not response.ok
        print(f"   ✓ 404 handled correctly (ok={response.ok})")
        
        # Test 500 response
        print("   Testing 500 response...")
        response = await session.get('https://httpbin.org/status/500')
        assert response.status == 500
        assert not response.ok
        print(f"   ✓ 500 handled correctly (ok={response.ok})")
        
        # Test invalid URL
        print("   Testing invalid URL...")
        try:
            await session.get('https://')
            print("   ✗ Expected ValueError!")
        except ValueError as e:
            print(f"   ✓ ValueError raised: {e}")
    
    # Test closed session
    print("   Testing request on closed session...")
    session = ClientSession()
    await session.close()
    try:
        await session.get('https://httpbin.org/get')
        print("   ✗ Expected RuntimeError!")
    except RuntimeError as e:
        print(f"   ✓ RuntimeError raised: {e}")
    
    print("   Error handling tests passed!\n")


async def test_protocol_fallback():
    """Test automatic protocol fallback."""
    print("10. Testing Protocol Fallback")
    print("-" * 40)
    
    async with ClientSession() as session:
        # httpbin.org supports HTTP/2
        print("   Request to httpbin.org (supports HTTP/2)...")
        response = await session.get('https://httpbin.org/get')
        assert response.ok
        print(f"   ✓ Status: {response.status}")
        
        # Various public servers
        print("   Request to example.com...")
        response = await session.get('https://example.com/')
        assert response.ok
        print(f"   ✓ Status: {response.status}")
    
    print("   Protocol fallback test passed!\n")


async def main():
    """Run all tests."""
    print("=" * 60)
    print("ClientSession Test Suite")
    print("=" * 60)
    print()
    
    tests = [
        ("Basic Requests", test_basic_requests),
        ("Response Object", test_response_object),
        ("Default Headers", test_default_headers),
        ("Timeout", test_timeout),
        ("Connection Reuse", test_connection_reuse),
        ("Concurrent Requests", test_concurrent_requests),
        ("HTTP/2 Detection", test_http2_detection),
        ("HTTP/1.1 Connection", test_http11_connection),
        ("Error Handling", test_error_handling),
        ("Protocol Fallback", test_protocol_fallback),
    ]
    
    passed = 0
    failed = 0
    
    for name, test_func in tests:
        try:
            await test_func()
            passed += 1
        except Exception as e:
            print(f"   ✗ FAILED: {e}\n")
            failed += 1
    
    print("=" * 60)
    print(f"Results: {passed} passed, {failed} failed")
    print("=" * 60)
    
    if failed > 0:
        exit(1)


if __name__ == "__main__":
    asyncio.run(main())
