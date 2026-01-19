"""
Async HTTP/2 Client Implementation using asyncio.

This implementation demonstrates:
- SSL/TLS context management
- HTTP/2 frame handling
- Async connection pooling
- Stream multiplexing
- HPACK header compression
"""

import asyncio
import ssl
import time
from typing import Dict, List, Optional, Tuple
from collections import defaultdict
from urllib.parse import urlparse

from h2.connection import H2Connection
from h2.config import H2Configuration
from h2.events import (
    ResponseReceived,
    DataReceived,
    StreamEnded,
    WindowUpdated,
    StreamReset,
)


class HTTP2Connection:
    """Represents a single async HTTP/2 connection with SSL/TLS support."""

    def __init__(self, host: str, port: int, ssl_context: Optional[ssl.SSLContext] = None):
        """
        Initialize HTTP/2 connection.

        Args:
            host: Server hostname
            port: Server port
            ssl_context: Optional SSL context, creates default if None
        """
        self.host = host
        self.port = port
        self.ssl_context = ssl_context or self._create_ssl_context()

        # Create H2 connection
        config = H2Configuration(client_side=True)
        self.h2_conn = H2Connection(config=config)

        # Async streams
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self.connected = False
        self.lock = asyncio.Lock()
        self._read_lock = asyncio.Lock()

        # Stream management with completion events
        self.streams: Dict[int, dict] = {}
        self._stream_events: Dict[int, asyncio.Event] = {}
        self.next_stream_id = 1

        # Background reader task
        self._reader_task: Optional[asyncio.Task] = None

        # Connection pool tracking
        self.last_used = time.time()
        self.request_count = 0

    def _create_ssl_context(self) -> ssl.SSLContext:
        """Create a secure SSL context with HTTP/2 support."""
        context = ssl.create_default_context()

        # Set ALPN protocols for HTTP/2
        context.set_alpn_protocols(['h2', 'http/1.1'])

        # Modern TLS settings
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.check_hostname = True
        context.verify_mode = ssl.CERT_REQUIRED

        return context

    async def connect(self):
        """Establish SSL/TLS connection and initialize HTTP/2."""
        if self.connected:
            return

        async with self.lock:
            # Double-check inside lock to prevent race condition
            if self.connected:
                return

            self.reader, self.writer = await asyncio.open_connection(
                self.host,
                self.port,
                ssl=self.ssl_context,
                server_hostname=self.host
            )

            # Verify HTTP/2 negotiation
            ssl_object = self.writer.get_extra_info('ssl_object')
            negotiated_protocol = ssl_object.selected_alpn_protocol()
            if negotiated_protocol != 'h2':
                raise Exception(f"HTTP/2 not negotiated, got: {negotiated_protocol}")

            # Initialize HTTP/2 connection
            self.h2_conn.initiate_connection()
            self.writer.write(self.h2_conn.data_to_send())
            await self.writer.drain()

            self.connected = True
            print(f"[Connection] Established HTTP/2 connection to {self.host}:{self.port}")

    async def send_request(self, method: str, path: str, headers: Optional[Dict[str, str]] = None,
                           body: Optional[bytes] = None) -> int:
        """
        Send an HTTP/2 request.

        Args:
            method: HTTP method (GET, POST, etc.)
            path: Request path
            headers: Optional custom headers
            body: Optional request body

        Returns:
            Stream ID for this request
        """
        if not self.connected:
            await self.connect()

        async with self.lock:
            stream_id = self.next_stream_id
            self.next_stream_id += 2  # Client streams are odd numbers

            # Prepare headers
            request_headers = [
                (':method', method),
                (':path', path),
                (':scheme', 'https'),
                (':authority', self.host),
            ]

            if headers:
                request_headers.extend(headers.items())

            # Initialize stream tracking with completion event
            self.streams[stream_id] = {
                'headers': {},
                'data': b'',
                'complete': False,
                'status': None
            }
            self._stream_events[stream_id] = asyncio.Event()

            # Send headers
            self.h2_conn.send_headers(stream_id, request_headers, end_stream=(body is None))
            self.writer.write(self.h2_conn.data_to_send())
            await self.writer.drain()

            # Send body if present
            if body:
                self.h2_conn.send_data(stream_id, body, end_stream=True)
                self.writer.write(self.h2_conn.data_to_send())
                await self.writer.drain()

            self.request_count += 1
            self.last_used = time.time()

            return stream_id

    async def _process_events(self, events):
        """Process H2 events and update streams."""
        for event in events:
            if isinstance(event, ResponseReceived):
                stream = self.streams.get(event.stream_id)
                if stream:
                    stream['headers'] = dict(event.headers)
                    status_header = dict(event.headers).get(b':status', b'200')
                    stream['status'] = int(status_header)

            elif isinstance(event, DataReceived):
                stream = self.streams.get(event.stream_id)
                if stream:
                    stream['data'] += event.data
                self.h2_conn.acknowledge_received_data(
                    event.flow_controlled_length, event.stream_id
                )

            elif isinstance(event, StreamEnded):
                stream = self.streams.get(event.stream_id)
                if stream:
                    stream['complete'] = True
                    # Signal completion
                    stream_event = self._stream_events.get(event.stream_id)
                    if stream_event:
                        stream_event.set()

            elif isinstance(event, WindowUpdated):
                pass

            elif isinstance(event, StreamReset):
                stream = self.streams.get(event.stream_id)
                if stream:
                    stream['complete'] = True
                    stream['error'] = f"Stream {event.stream_id} was reset"
                    stream_event = self._stream_events.get(event.stream_id)
                    if stream_event:
                        stream_event.set()

    async def _send_pending_data(self):
        """Send any pending H2 data."""
        data_to_send = self.h2_conn.data_to_send()
        if data_to_send:
            self.writer.write(data_to_send)
            await self.writer.drain()

    async def receive_response(self, stream_id: int, timeout: float = 30.0) -> dict:
        """
        Receive response for a specific stream.

        Args:
            stream_id: Stream ID to receive response for
            timeout: Timeout in seconds

        Returns:
            Dictionary with status, headers, and data
        """
        # Check if stream was already completed
        if self.streams[stream_id]['complete']:
            if 'error' in self.streams[stream_id]:
                raise Exception(self.streams[stream_id]['error'])
            return self.streams[stream_id]

        stream_event = self._stream_events[stream_id]

        async def read_until_complete():
            while not self.streams[stream_id]['complete']:
                # Only one task should read at a time
                async with self._read_lock:
                    # Re-check after acquiring lock
                    if self.streams[stream_id]['complete']:
                        break

                    data = await self.reader.read(65535)
                    if not data:
                        break

                    events = self.h2_conn.receive_data(data)
                    await self._process_events(events)
                    await self._send_pending_data()

        try:
            # Wait for either direct reading or signal from another reader
            read_task = asyncio.create_task(read_until_complete())
            wait_task = asyncio.create_task(stream_event.wait())

            done, pending = await asyncio.wait(
                [read_task, wait_task],
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED
            )

            # Cancel any pending tasks
            for task in pending:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

            if not done:
                raise TimeoutError(f"Response timeout for stream {stream_id}")

        except asyncio.TimeoutError:
            raise TimeoutError(f"Response timeout for stream {stream_id}")

        if 'error' in self.streams[stream_id]:
            raise Exception(self.streams[stream_id]['error'])

        return self.streams[stream_id]

    async def close(self):
        """Close the connection."""
        if self.connected:
            async with self.lock:
                try:
                    self.h2_conn.close_connection()
                    self.writer.write(self.h2_conn.data_to_send())
                    await self.writer.drain()
                except Exception:
                    pass
                finally:
                    if self.writer:
                        self.writer.close()
                        await self.writer.wait_closed()
                    self.connected = False
                    print(f"[Connection] Closed connection to {self.host}:{self.port}")

    def is_alive(self) -> bool:
        """Check if connection is still alive."""
        return self.connected and (time.time() - self.last_used) < 300

    def is_usable(self) -> bool:
        """Check if connection can be used (alive or not yet connected)."""
        if not self.connected:
            # Not connected yet - still usable if not explicitly closed
            return self.writer is None or not self.writer.is_closing()
        return self.is_alive()


class ConnectionPool:
    """Async HTTP/2 connection pool for managing multiple connections."""

    def __init__(self, max_connections: int = 10, max_per_host: int = 2):
        """
        Initialize connection pool.

        Args:
            max_connections: Maximum total connections
            max_per_host: Maximum connections per host
        """
        self.max_connections = max_connections
        self.max_per_host = max_per_host

        self.pools: Dict[Tuple[str, int], List[HTTP2Connection]] = defaultdict(list)
        self.lock = asyncio.Lock()
        self._cleanup_task: Optional[asyncio.Task] = None

    async def start(self):
        """Start the connection pool cleanup task."""
        if self._cleanup_task is None:
            self._cleanup_task = asyncio.create_task(self._cleanup_loop())

    async def get_connection(self, host: str, port: int = 443) -> HTTP2Connection:
        """
        Get a connection from the pool or create a new one.

        Args:
            host: Server hostname
            port: Server port

        Returns:
            HTTP2Connection instance
        """
        await self.start()
        key = (host, port)

        async with self.lock:
            pool = self.pools[key]

            # First, try to find an already-connected alive connection
            for conn in pool:
                if conn.is_alive():
                    conn.last_used = time.time()
                    print(f"[Pool] Reusing connection to {host}:{port}")
                    return conn

            # Next, try to find a usable connection (may need connecting)
            for conn in pool:
                if conn.is_usable():
                    conn.last_used = time.time()
                    print(f"[Pool] Reusing pending connection to {host}:{port}")
                    return conn

            if len(pool) < self.max_per_host:
                conn = HTTP2Connection(host, port)
                pool.append(conn)
                print(f"[Pool] Created new connection to {host}:{port}")
                return conn

            # Fall back to first connection (HTTP/2 multiplexing)
            pool[0].last_used = time.time()
            return pool[0]

    def return_connection(self, conn: HTTP2Connection):
        """Return a connection to the pool."""
        conn.last_used = time.time()

    async def _cleanup_loop(self):
        """Background task to clean up idle connections."""
        while True:
            await asyncio.sleep(60)

            async with self.lock:
                for key, pool in list(self.pools.items()):
                    for conn in list(pool):
                        if not conn.is_alive():
                            await conn.close()
                            pool.remove(conn)
                            print(f"[Pool] Cleaned up idle connection to {key[0]}:{key[1]}")

                    if not pool:
                        del self.pools[key]

    async def close_all(self):
        """Close all connections in the pool."""
        if self._cleanup_task:
            self._cleanup_task.cancel()
            try:
                await self._cleanup_task
            except asyncio.CancelledError:
                pass

        async with self.lock:
            for pool in self.pools.values():
                for conn in pool:
                    await conn.close()
            self.pools.clear()


class HTTP2Client:
    """High-level async HTTP/2 client with connection pooling."""

    def __init__(self, pool_size: int = 10, connections_per_host: int = 2):
        """
        Initialize HTTP/2 client.

        Args:
            pool_size: Maximum total connections
            connections_per_host: Maximum connections per host
        """
        self.pool = ConnectionPool(pool_size, connections_per_host)

    async def request(self, url: str, method: str = 'GET', headers: Optional[Dict[str, str]] = None,
                      body: Optional[bytes] = None, timeout: float = 30.0) -> dict:
        """
        Make an HTTP/2 request.

        Args:
            url: Target URL
            method: HTTP method
            headers: Optional headers
            body: Optional body
            timeout: Request timeout

        Returns:
            Response dictionary with status, headers, and data
        """
        parsed = urlparse(url)
        host = parsed.hostname
        port = parsed.port or 443
        path = parsed.path or '/'

        if parsed.query:
            path += f'?{parsed.query}'

        conn = await self.pool.get_connection(host, port)

        try:
            stream_id = await conn.send_request(method, path, headers, body)
            response = await conn.receive_response(stream_id, timeout)
            self.pool.return_connection(conn)

            return {
                'status': response['status'],
                'headers': response['headers'],
                'data': response['data']
            }

        except Exception as e:
            await conn.close()
            raise e

    async def get(self, url: str, headers: Optional[Dict[str, str]] = None) -> dict:
        """Perform GET request."""
        return await self.request(url, 'GET', headers=headers)

    async def post(self, url: str, data: bytes, headers: Optional[Dict[str, str]] = None) -> dict:
        """Perform POST request."""
        return await self.request(url, 'POST', headers=headers, body=data)

    async def close(self):
        """Close all connections."""
        await self.pool.close_all()

    async def __aenter__(self):
        """Async context manager entry."""
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        await self.close()


# Example usage
async def main():
    """Demonstrate async HTTP/2 client usage."""
    print("Async HTTP/2 Client Implementation\n")
    print("=" * 60)

    async with HTTP2Client(pool_size=10, connections_per_host=2) as client:
        # Example 1: Simple GET request
        print("\n1. GET Request:")
        response = await client.get('https://www.google.com/')
        print(f"   Status: {response['status']}")
        print(f"   Data length: {len(response['data'])} bytes")
        print(f"   Headers: {len(response['headers'])} headers")

        # Example 2: Request with custom headers
        print("\n2. GET with Custom Headers:")
        custom_headers = {
            'user-agent': 'HTTP2Client/1.0',
            'accept': 'application/json'
        }
        response = await client.get('https://httpbin.org/get', headers=custom_headers)
        print(f"   Status: {response['status']}")
        print(f"   Response: {response['data'][:200].decode('utf-8', errors='ignore')}...")

        # Example 3: Concurrent requests
        print("\n3. Concurrent Requests:")
        tasks = [client.get('https://www.google.com/') for _ in range(3)]
        responses = await asyncio.gather(*tasks)
        for i, resp in enumerate(responses):
            print(f"   Request {i+1} - Status: {resp['status']}")

        # Example 4: POST request
        print("\n4. POST Request:")
        post_data = b'{"test": "data"}'
        post_headers = {'content-type': 'application/json'}
        response = await client.post('https://httpbin.org/post', data=post_data, headers=post_headers)
        print(f"   Status: {response['status']}")
        print(f"   Response length: {len(response['data'])} bytes")

    print("\n" + "=" * 60)
    print("All examples completed!")


if __name__ == "__main__":
    asyncio.run(main())
