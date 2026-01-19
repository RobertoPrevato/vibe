"""
Low-level HTTP/2 Client Implementation from the ground up.

This implementation demonstrates:
- SSL/TLS context management
- HTTP/2 frame handling
- Connection pooling
- Stream multiplexing
- HPACK header compression
"""

import socket
import ssl
import threading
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
    """Represents a single HTTP/2 connection with SSL/TLS support."""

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

        # Socket and state
        self.sock: Optional[socket.socket] = None
        self.ssl_sock: Optional[ssl.SSLSocket] = None
        self.connected = False
        self.lock = threading.Lock()

        # Stream management
        self.streams: Dict[int, dict] = {}
        self.next_stream_id = 1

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

    def connect(self):
        """Establish SSL/TLS connection and initialize HTTP/2."""
        if self.connected:
            return

        with self.lock:
            # Create TCP socket
            self.sock = socket.create_connection((self.host, self.port), timeout=30)

            # Wrap with SSL/TLS
            self.ssl_sock = self.ssl_context.wrap_socket(
                self.sock,
                server_hostname=self.host
            )

            # Verify HTTP/2 negotiation
            negotiated_protocol = self.ssl_sock.selected_alpn_protocol()
            if negotiated_protocol != 'h2':
                raise Exception(f"HTTP/2 not negotiated, got: {negotiated_protocol}")

            # Initialize HTTP/2 connection
            self.h2_conn.initiate_connection()
            self.ssl_sock.sendall(self.h2_conn.data_to_send())

            self.connected = True
            print(f"[Connection] Established HTTP/2 connection to {self.host}:{self.port}")

    def send_request(self, method: str, path: str, headers: Optional[Dict[str, str]] = None,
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
            self.connect()

        with self.lock:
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

            # Initialize stream tracking
            self.streams[stream_id] = {
                'headers': {},
                'data': b'',
                'complete': False,
                'status': None
            }

            # Send headers
            self.h2_conn.send_headers(stream_id, request_headers, end_stream=(body is None))
            self.ssl_sock.sendall(self.h2_conn.data_to_send())

            # Send body if present
            if body:
                self.h2_conn.send_data(stream_id, body, end_stream=True)
                self.ssl_sock.sendall(self.h2_conn.data_to_send())

            self.request_count += 1
            self.last_used = time.time()

            return stream_id

    def receive_response(self, stream_id: int, timeout: float = 30.0) -> dict:
        """
        Receive response for a specific stream.

        Args:
            stream_id: Stream ID to receive response for
            timeout: Timeout in seconds

        Returns:
            Dictionary with status, headers, and data
        """
        start_time = time.time()

        while not self.streams[stream_id]['complete']:
            if time.time() - start_time > timeout:
                raise TimeoutError(f"Response timeout for stream {stream_id}")

            # Receive data from socket
            data = self.ssl_sock.recv(65535)
            if not data:
                break

            # Process HTTP/2 events
            events = self.h2_conn.receive_data(data)

            for event in events:
                if isinstance(event, ResponseReceived):
                    if event.stream_id == stream_id:
                        self.streams[stream_id]['headers'] = dict(event.headers)
                        # Extract status
                        status_header = dict(event.headers).get(b':status', b'200')
                        self.streams[stream_id]['status'] = int(status_header)

                elif isinstance(event, DataReceived):
                    if event.stream_id == stream_id:
                        self.streams[stream_id]['data'] += event.data
                        # Acknowledge received data
                        self.h2_conn.acknowledge_received_data(
                            event.flow_controlled_length, event.stream_id
                        )

                elif isinstance(event, StreamEnded):
                    if event.stream_id == stream_id:
                        self.streams[stream_id]['complete'] = True

                elif isinstance(event, WindowUpdated):
                    pass  # Handle flow control

                elif isinstance(event, StreamReset):
                    if event.stream_id == stream_id:
                        raise Exception(f"Stream {stream_id} was reset")

            # Send any pending data (flow control updates)
            self.ssl_sock.sendall(self.h2_conn.data_to_send())

        return self.streams[stream_id]

    def close(self):
        """Close the connection."""
        if self.connected:
            with self.lock:
                try:
                    self.h2_conn.close_connection()
                    self.ssl_sock.sendall(self.h2_conn.data_to_send())
                except:
                    pass
                finally:
                    if self.ssl_sock:
                        self.ssl_sock.close()
                    if self.sock:
                        self.sock.close()
                    self.connected = False
                    print(f"[Connection] Closed connection to {self.host}:{self.port}")

    def is_alive(self) -> bool:
        """Check if connection is still alive."""
        return self.connected and (time.time() - self.last_used) < 300  # 5 min idle timeout


class ConnectionPool:
    """HTTP/2 Connection pool for managing multiple connections."""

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
        self.lock = threading.Lock()

        # Start cleanup thread
        self.cleanup_thread = threading.Thread(target=self._cleanup_loop, daemon=True)
        self.cleanup_thread.start()

    def get_connection(self, host: str, port: int = 443) -> HTTP2Connection:
        """
        Get a connection from the pool or create a new one.

        Args:
            host: Server hostname
            port: Server port

        Returns:
            HTTP2Connection instance
        """
        key = (host, port)

        with self.lock:
            # Try to reuse existing connection
            pool = self.pools[key]

            for conn in pool:
                if conn.is_alive():
                    conn.last_used = time.time()
                    print(f"[Pool] Reusing connection to {host}:{port}")
                    return conn

            # Create new connection if under limits
            if len(pool) < self.max_per_host:
                conn = HTTP2Connection(host, port)
                pool.append(conn)
                print(f"[Pool] Created new connection to {host}:{port}")
                return conn

            # Wait for an existing connection
            # In production, implement better queuing/waiting mechanism
            return pool[0]

    def return_connection(self, conn: HTTP2Connection):
        """
        Return a connection to the pool.

        Args:
            conn: Connection to return
        """
        conn.last_used = time.time()

    def _cleanup_loop(self):
        """Background thread to clean up idle connections."""
        while True:
            time.sleep(60)  # Check every minute

            with self.lock:
                for key, pool in list(self.pools.items()):
                    for conn in list(pool):
                        if not conn.is_alive():
                            conn.close()
                            pool.remove(conn)
                            print(f"[Pool] Cleaned up idle connection to {key[0]}:{key[1]}")

                    # Remove empty pools
                    if not pool:
                        del self.pools[key]

    def close_all(self):
        """Close all connections in the pool."""
        with self.lock:
            for pool in self.pools.values():
                for conn in pool:
                    conn.close()
            self.pools.clear()


class HTTP2Client:
    """High-level HTTP/2 client with connection pooling."""

    def __init__(self, pool_size: int = 10, connections_per_host: int = 2):
        """
        Initialize HTTP/2 client.

        Args:
            pool_size: Maximum total connections
            connections_per_host: Maximum connections per host
        """
        self.pool = ConnectionPool(pool_size, connections_per_host)

    def request(self, url: str, method: str = 'GET', headers: Optional[Dict[str, str]] = None,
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
        # Parse URL
        parsed = urlparse(url)
        host = parsed.hostname
        port = parsed.port or 443
        path = parsed.path or '/'

        if parsed.query:
            path += f'?{parsed.query}'

        # Get connection from pool
        conn = self.pool.get_connection(host, port)

        try:
            # Send request
            stream_id = conn.send_request(method, path, headers, body)

            # Receive response
            response = conn.receive_response(stream_id, timeout)

            # Return connection to pool
            self.pool.return_connection(conn)

            return {
                'status': response['status'],
                'headers': response['headers'],
                'data': response['data']
            }

        except Exception as e:
            # On error, close the connection
            conn.close()
            raise e

    def get(self, url: str, headers: Optional[Dict[str, str]] = None) -> dict:
        """Perform GET request."""
        return self.request(url, 'GET', headers=headers)

    def post(self, url: str, data: bytes, headers: Optional[Dict[str, str]] = None) -> dict:
        """Perform POST request."""
        return self.request(url, 'POST', headers=headers, body=data)

    def close(self):
        """Close all connections."""
        self.pool.close_all()


# Example usage
def main():
    """Demonstrate HTTP/2 client usage."""
    print("HTTP/2 Client - Low-Level Implementation\n")
    print("=" * 60)

    # Create client with connection pooling
    client = HTTP2Client(pool_size=10, connections_per_host=2)

    try:
        # Example 1: Simple GET request
        print("\n1. GET Request:")
        response = client.get('https://www.google.com/')
        print(f"   Status: {response['status']}")
        print(f"   Data length: {len(response['data'])} bytes")
        print(f"   Headers: {len(response['headers'])} headers")

        # Example 2: Request with custom headers
        print("\n2. GET with Custom Headers:")
        custom_headers = {
            'user-agent': 'HTTP2Client/1.0',
            'accept': 'application/json'
        }
        response = client.get('https://httpbin.org/get', headers=custom_headers)
        print(f"   Status: {response['status']}")
        print(f"   Response: {response['data'][:200].decode('utf-8', errors='ignore')}...")

        # Example 3: Multiple concurrent requests (connection reuse)
        print("\n3. Multiple Requests (Connection Reuse):")
        for i in range(3):
            response = client.get('https://www.google.com/')
            print(f"   Request {i+1} - Status: {response['status']}")

        # Example 4: POST request
        print("\n4. POST Request:")
        post_data = b'{"test": "data"}'
        post_headers = {'content-type': 'application/json'}
        response = client.post('https://httpbin.org/post', data=post_data, headers=post_headers)
        print(f"   Status: {response['status']}")
        print(f"   Response length: {len(response['data'])} bytes")

    finally:
        # Clean up
        client.close()

    print("\n" + "=" * 60)
    print("All examples completed!")


if __name__ == "__main__":
    main()
