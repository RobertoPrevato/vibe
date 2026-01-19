"""
Async HTTP Client Implementation using asyncio.

This implementation demonstrates:
- SSL/TLS context management
- HTTP/2 frame handling with automatic HTTP/1.1 fallback
- Async connection pooling
- Stream multiplexing (HTTP/2)
- HPACK header compression (HTTP/2)
- High-level ClientSession API
"""

import asyncio
import ssl
import time
from typing import Dict, List, Optional, Tuple, Union
from collections import defaultdict
from urllib.parse import urlparse
from abc import ABC, abstractmethod

from h2.connection import H2Connection
from h2.config import H2Configuration
from h2.events import (
    ResponseReceived,
    DataReceived,
    StreamEnded,
    WindowUpdated,
    StreamReset,
)

import h11


class Response:
    """HTTP response object."""
    
    def __init__(self, status: int, headers: Dict[bytes, bytes], data: bytes):
        self.status = status
        self.headers = headers
        self.data = data
    
    @property
    def text(self) -> str:
        """Return response body as text."""
        return self.data.decode('utf-8', errors='replace')
    
    @property
    def ok(self) -> bool:
        """Return True if status code is 2xx."""
        return 200 <= self.status < 300
    
    def __repr__(self) -> str:
        return f"<Response [{self.status}]>"


class BaseConnection(ABC):
    """Abstract base class for HTTP connections."""
    
    @abstractmethod
    async def connect(self):
        """Establish connection."""
        pass
    
    @abstractmethod
    async def request(self, method: str, path: str, headers: Optional[Dict[str, str]] = None,
                     body: Optional[bytes] = None, timeout: float = 30.0) -> Response:
        """Send a request and receive response."""
        pass
    
    @abstractmethod
    async def close(self):
        """Close the connection."""
        pass
    
    @abstractmethod
    def is_alive(self) -> bool:
        """Check if connection is alive."""
        pass
    
    @abstractmethod
    def is_usable(self) -> bool:
        """Check if connection can be used."""
        pass


class HTTP11Connection(BaseConnection):
    """Async HTTP/1.1 connection using h11."""
    
    def __init__(self, host: str, port: int, ssl_context: Optional[ssl.SSLContext] = None,
                 use_ssl: bool = True):
        """
        Initialize HTTP/1.1 connection.
        
        Args:
            host: Server hostname
            port: Server port
            ssl_context: Optional SSL context
            use_ssl: Whether to use SSL/TLS
        """
        self.host = host
        self.port = port
        self.use_ssl = use_ssl
        self.ssl_context = ssl_context or (self._create_ssl_context() if use_ssl else None)
        
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self.connected = False
        self.lock = asyncio.Lock()
        
        # h11 connection state machine
        self._h11_conn: Optional[h11.Connection] = None
        
        self.last_used = time.time()
        self.request_count = 0
    
    def _create_ssl_context(self) -> ssl.SSLContext:
        """Create SSL context for HTTP/1.1."""
        context = ssl.create_default_context()
        context.set_alpn_protocols(['http/1.1'])
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.check_hostname = True
        context.verify_mode = ssl.CERT_REQUIRED
        return context
    
    async def connect(self):
        """Establish connection."""
        if self.connected:
            return
        
        async with self.lock:
            if self.connected:
                return
            
            self.reader, self.writer = await asyncio.open_connection(
                self.host,
                self.port,
                ssl=self.ssl_context if self.use_ssl else None,
                server_hostname=self.host if self.use_ssl else None
            )
            
            self._h11_conn = h11.Connection(our_role=h11.CLIENT)
            self.connected = True
            print(f"[Connection] Established HTTP/1.1 connection to {self.host}:{self.port}")
    
    async def request(self, method: str, path: str, headers: Optional[Dict[str, str]] = None,
                     body: Optional[bytes] = None, timeout: float = 30.0) -> Response:
        """
        Send HTTP/1.1 request and receive response.
        
        Args:
            method: HTTP method
            path: Request path
            headers: Optional headers
            body: Optional body
            timeout: Request timeout
            
        Returns:
            Response object
        """
        if not self.connected:
            await self.connect()
        
        async with self.lock:
            # Reset h11 if needed for connection reuse
            if self._h11_conn.our_state == h11.DONE:
                self._h11_conn.start_next_cycle()
            
            # Build headers
            request_headers = [
                ('Host', self.host),
                ('User-Agent', 'AsyncHTTPClient/1.0'),
                ('Accept', '*/*'),
                ('Connection', 'keep-alive'),
            ]
            
            if headers:
                request_headers.extend(headers.items())
            
            if body:
                # Check if content-length already set
                has_content_length = any(k.lower() == 'content-length' for k, _ in request_headers)
                if not has_content_length:
                    request_headers.append(('Content-Length', str(len(body))))
            
            # Create and send request
            req = h11.Request(
                method=method.encode(),
                target=path.encode(),
                headers=[(k.encode() if isinstance(k, str) else k, 
                         v.encode() if isinstance(v, str) else v) for k, v in request_headers]
            )
            
            data = self._h11_conn.send(req)
            self.writer.write(data)
            
            if body:
                data = self._h11_conn.send(h11.Data(data=body))
                self.writer.write(data)
            
            data = self._h11_conn.send(h11.EndOfMessage())
            self.writer.write(data)
            await self.writer.drain()
            
            self.request_count += 1
            self.last_used = time.time()
            
            # Receive response
            return await self._receive_response(timeout)
    
    async def _receive_response(self, timeout: float) -> Response:
        """Receive and parse HTTP/1.1 response."""
        status = None
        response_headers = {}
        response_data = b''
        
        async def read_response():
            nonlocal status, response_headers, response_data
            
            while True:
                event = self._h11_conn.next_event()
                
                if event is h11.NEED_DATA:
                    data = await self.reader.read(65535)
                    if not data:
                        raise ConnectionError("Connection closed by server")
                    self._h11_conn.receive_data(data)
                    continue
                
                if isinstance(event, h11.Response):
                    status = event.status_code
                    response_headers = {k: v for k, v in event.headers}
                
                elif isinstance(event, h11.Data):
                    response_data += event.data
                
                elif isinstance(event, h11.EndOfMessage):
                    break
                
                elif isinstance(event, h11.ConnectionClosed):
                    break
        
        try:
            await asyncio.wait_for(read_response(), timeout=timeout)
        except asyncio.TimeoutError:
            raise TimeoutError(f"Response timeout after {timeout}s")
        
        return Response(status=status, headers=response_headers, data=response_data)
    
    async def close(self):
        """Close the connection."""
        if self.connected:
            async with self.lock:
                try:
                    if self.writer:
                        self.writer.close()
                        await self.writer.wait_closed()
                except Exception:
                    pass
                finally:
                    self.connected = False
                    self._h11_conn = None
                    print(f"[Connection] Closed HTTP/1.1 connection to {self.host}:{self.port}")
    
    def is_alive(self) -> bool:
        """Check if connection is alive."""
        if not self.connected:
            return False
        if self._h11_conn and self._h11_conn.our_state == h11.CLOSED:
            return False
        return (time.time() - self.last_used) < 300
    
    def is_usable(self) -> bool:
        """Check if connection can be used."""
        if not self.connected:
            return self.writer is None or not self.writer.is_closing()
        return self.is_alive()


class HTTP2Connection(BaseConnection):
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

    async def request(self, method: str, path: str, headers: Optional[Dict[str, str]] = None,
                     body: Optional[bytes] = None, timeout: float = 30.0) -> Response:
        """
        Send HTTP/2 request and receive response (BaseConnection interface).
        
        Args:
            method: HTTP method
            path: Request path
            headers: Optional headers
            body: Optional body
            timeout: Request timeout
            
        Returns:
            Response object
        """
        stream_id = await self.send_request(method, path, headers, body)
        response = await self.receive_response(stream_id, timeout)
        
        return Response(
            status=response['status'],
            headers=response['headers'],
            data=response['data']
        )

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
    """Async connection pool supporting both HTTP/2 and HTTP/1.1."""

    def __init__(self, max_connections: int = 10, max_per_host: int = 2):
        """
        Initialize connection pool.

        Args:
            max_connections: Maximum total connections
            max_per_host: Maximum connections per host
        """
        self.max_connections = max_connections
        self.max_per_host = max_per_host

        self.pools: Dict[Tuple[str, int], List[BaseConnection]] = defaultdict(list)
        self.protocol_cache: Dict[Tuple[str, int], str] = {}  # Cache detected protocol
        self.lock = asyncio.Lock()
        self._cleanup_task: Optional[asyncio.Task] = None

    async def start(self):
        """Start the connection pool cleanup task."""
        if self._cleanup_task is None:
            self._cleanup_task = asyncio.create_task(self._cleanup_loop())

    async def _detect_protocol(self, host: str, port: int, use_ssl: bool = True) -> str:
        """
        Detect which protocol the server supports via ALPN negotiation.
        
        Returns:
            'h2' for HTTP/2, 'http/1.1' for HTTP/1.1
        """
        if not use_ssl:
            return 'http/1.1'
        
        key = (host, port)
        if key in self.protocol_cache:
            return self.protocol_cache[key]
        
        # Create context that supports both protocols
        context = ssl.create_default_context()
        context.set_alpn_protocols(['h2', 'http/1.1'])
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        
        try:
            reader, writer = await asyncio.open_connection(
                host, port, ssl=context, server_hostname=host
            )
            
            ssl_object = writer.get_extra_info('ssl_object')
            protocol = ssl_object.selected_alpn_protocol() or 'http/1.1'
            
            writer.close()
            await writer.wait_closed()
            
            self.protocol_cache[key] = protocol
            print(f"[Pool] Detected protocol {protocol} for {host}:{port}")
            return protocol
            
        except Exception as e:
            print(f"[Pool] Protocol detection failed for {host}:{port}: {e}")
            return 'http/1.1'

    async def get_connection(self, host: str, port: int = 443, 
                            use_ssl: bool = True) -> BaseConnection:
        """
        Get a connection from the pool or create a new one.

        Args:
            host: Server hostname
            port: Server port
            use_ssl: Whether to use SSL/TLS

        Returns:
            BaseConnection instance (HTTP2Connection or HTTP11Connection)
        """
        await self.start()
        key = (host, port)

        async with self.lock:
            pool = self.pools[key]

            # First, try to find an already-connected alive connection
            for conn in pool:
                if conn.is_alive():
                    conn.last_used = time.time()
                    protocol = 'HTTP/2' if isinstance(conn, HTTP2Connection) else 'HTTP/1.1'
                    print(f"[Pool] Reusing {protocol} connection to {host}:{port}")
                    return conn

            # Next, try to find a usable connection (may need connecting)
            for conn in pool:
                if conn.is_usable():
                    conn.last_used = time.time()
                    protocol = 'HTTP/2' if isinstance(conn, HTTP2Connection) else 'HTTP/1.1'
                    print(f"[Pool] Reusing pending {protocol} connection to {host}:{port}")
                    return conn

            if len(pool) < self.max_per_host:
                # Detect protocol and create appropriate connection
                detected_protocol = await self._detect_protocol(host, port, use_ssl)
                
                if detected_protocol == 'h2':
                    conn = HTTP2Connection(host, port)
                else:
                    conn = HTTP11Connection(host, port, use_ssl=use_ssl)
                
                pool.append(conn)
                protocol = 'HTTP/2' if isinstance(conn, HTTP2Connection) else 'HTTP/1.1'
                print(f"[Pool] Created new {protocol} connection to {host}:{port}")
                return conn

            # Fall back to first connection (HTTP/2 supports multiplexing)
            pool[0].last_used = time.time()
            return pool[0]

    def return_connection(self, conn: BaseConnection):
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
            self.protocol_cache.clear()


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
                      body: Optional[bytes] = None, timeout: float = 30.0) -> Response:
        """
        Make an HTTP/2 request.

        Args:
            url: Target URL
            method: HTTP method
            headers: Optional headers
            body: Optional body
            timeout: Request timeout

        Returns:
            Response object
        """
        parsed = urlparse(url)
        host = parsed.hostname
        port = parsed.port or 443
        path = parsed.path or '/'

        if parsed.query:
            path += f'?{parsed.query}'

        conn = await self.pool.get_connection(host, port)

        try:
            response = await conn.request(method, path, headers, body, timeout)
            self.pool.return_connection(conn)
            return response

        except Exception as e:
            await conn.close()
            raise e

    async def get(self, url: str, headers: Optional[Dict[str, str]] = None) -> Response:
        """Perform GET request."""
        return await self.request(url, 'GET', headers=headers)

    async def post(self, url: str, data: bytes, headers: Optional[Dict[str, str]] = None) -> Response:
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


class ClientSession:
    """
    High-level async HTTP client with automatic protocol detection and fallback.
    
    Automatically detects HTTP/2 support via ALPN negotiation and falls back
    to HTTP/1.1 when HTTP/2 is not available.
    
    Example:
        async with ClientSession() as session:
            response = await session.get('https://example.com/')
            print(response.status, response.text)
    """

    def __init__(self, pool_size: int = 10, connections_per_host: int = 2,
                 default_headers: Optional[Dict[str, str]] = None,
                 timeout: float = 30.0):
        """
        Initialize ClientSession.

        Args:
            pool_size: Maximum total connections in the pool
            connections_per_host: Maximum connections per host
            default_headers: Headers to include in all requests
            timeout: Default request timeout in seconds
        """
        self.pool = ConnectionPool(pool_size, connections_per_host)
        self.default_headers = default_headers or {}
        self.default_timeout = timeout
        self._closed = False

    def _parse_url(self, url: str) -> Tuple[str, str, int, str, bool]:
        """
        Parse URL into components.
        
        Returns:
            Tuple of (scheme, host, port, path, use_ssl)
        """
        parsed = urlparse(url)
        scheme = parsed.scheme or 'https'
        host = parsed.hostname
        
        if not host:
            raise ValueError(f"Invalid URL: {url}")
        
        use_ssl = scheme == 'https'
        default_port = 443 if use_ssl else 80
        port = parsed.port or default_port
        
        path = parsed.path or '/'
        if parsed.query:
            path += f'?{parsed.query}'
        
        return scheme, host, port, path, use_ssl

    def _merge_headers(self, headers: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        """Merge default headers with request-specific headers."""
        merged = dict(self.default_headers)
        if headers:
            merged.update(headers)
        return merged

    async def request(self, method: str, url: str, 
                      headers: Optional[Dict[str, str]] = None,
                      data: Optional[Union[bytes, str]] = None,
                      json_data: Optional[dict] = None,
                      timeout: Optional[float] = None) -> Response:
        """
        Make an HTTP request with automatic protocol selection.

        Args:
            method: HTTP method (GET, POST, PUT, DELETE, etc.)
            url: Target URL (supports both http:// and https://)
            headers: Optional request headers
            data: Optional request body (bytes or str)
            json_data: Optional JSON data (will be serialized)
            timeout: Request timeout (overrides default)

        Returns:
            Response object with status, headers, and data
        """
        if self._closed:
            raise RuntimeError("ClientSession is closed")
        
        scheme, host, port, path, use_ssl = self._parse_url(url)
        
        # Prepare headers
        request_headers = self._merge_headers(headers)
        
        # Handle body
        body: Optional[bytes] = None
        if json_data is not None:
            import json
            body = json.dumps(json_data).encode('utf-8')
            if 'content-type' not in {k.lower() for k in request_headers}:
                request_headers['Content-Type'] = 'application/json'
        elif data is not None:
            body = data.encode('utf-8') if isinstance(data, str) else data
        
        request_timeout = timeout if timeout is not None else self.default_timeout
        
        # Get connection (will auto-detect protocol)
        conn = await self.pool.get_connection(host, port, use_ssl)
        
        try:
            response = await conn.request(method, path, request_headers, body, request_timeout)
            self.pool.return_connection(conn)
            return response
            
        except Exception as e:
            await conn.close()
            raise e

    async def get(self, url: str, headers: Optional[Dict[str, str]] = None,
                  timeout: Optional[float] = None) -> Response:
        """
        Perform HTTP GET request.
        
        Args:
            url: Target URL
            headers: Optional headers
            timeout: Request timeout
            
        Returns:
            Response object
        """
        return await self.request('GET', url, headers=headers, timeout=timeout)

    async def post(self, url: str, data: Optional[Union[bytes, str]] = None,
                   json_data: Optional[dict] = None,
                   headers: Optional[Dict[str, str]] = None,
                   timeout: Optional[float] = None) -> Response:
        """
        Perform HTTP POST request.
        
        Args:
            url: Target URL
            data: Request body
            json_data: JSON data to send
            headers: Optional headers
            timeout: Request timeout
            
        Returns:
            Response object
        """
        return await self.request('POST', url, headers=headers, data=data,
                                   json_data=json_data, timeout=timeout)

    async def put(self, url: str, data: Optional[Union[bytes, str]] = None,
                  json_data: Optional[dict] = None,
                  headers: Optional[Dict[str, str]] = None,
                  timeout: Optional[float] = None) -> Response:
        """
        Perform HTTP PUT request.
        
        Args:
            url: Target URL
            data: Request body
            json_data: JSON data to send
            headers: Optional headers
            timeout: Request timeout
            
        Returns:
            Response object
        """
        return await self.request('PUT', url, headers=headers, data=data,
                                   json_data=json_data, timeout=timeout)

    async def patch(self, url: str, data: Optional[Union[bytes, str]] = None,
                    json_data: Optional[dict] = None,
                    headers: Optional[Dict[str, str]] = None,
                    timeout: Optional[float] = None) -> Response:
        """
        Perform HTTP PATCH request.
        
        Args:
            url: Target URL
            data: Request body
            json_data: JSON data to send
            headers: Optional headers
            timeout: Request timeout
            
        Returns:
            Response object
        """
        return await self.request('PATCH', url, headers=headers, data=data,
                                   json_data=json_data, timeout=timeout)

    async def delete(self, url: str, headers: Optional[Dict[str, str]] = None,
                     timeout: Optional[float] = None) -> Response:
        """
        Perform HTTP DELETE request.
        
        Args:
            url: Target URL
            headers: Optional headers
            timeout: Request timeout
            
        Returns:
            Response object
        """
        return await self.request('DELETE', url, headers=headers, timeout=timeout)

    async def head(self, url: str, headers: Optional[Dict[str, str]] = None,
                   timeout: Optional[float] = None) -> Response:
        """
        Perform HTTP HEAD request.
        
        Args:
            url: Target URL
            headers: Optional headers
            timeout: Request timeout
            
        Returns:
            Response object
        """
        return await self.request('HEAD', url, headers=headers, timeout=timeout)

    async def options(self, url: str, headers: Optional[Dict[str, str]] = None,
                      timeout: Optional[float] = None) -> Response:
        """
        Perform HTTP OPTIONS request.
        
        Args:
            url: Target URL
            headers: Optional headers
            timeout: Request timeout
            
        Returns:
            Response object
        """
        return await self.request('OPTIONS', url, headers=headers, timeout=timeout)

    async def close(self):
        """Close all connections and mark session as closed."""
        if not self._closed:
            self._closed = True
            await self.pool.close_all()

    async def __aenter__(self) -> 'ClientSession':
        """Async context manager entry."""
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        await self.close()


# Example usage
async def main():
    """Demonstrate async HTTP client usage with automatic protocol detection."""
    print("Async HTTP Client with HTTP/2 and HTTP/1.1 Support\n")
    print("=" * 60)

    # Example using the high-level ClientSession (recommended)
    print("\n>>> Using ClientSession (auto protocol detection):")
    
    async with ClientSession(default_headers={'User-Agent': 'AsyncHTTPClient/1.0'}) as session:
        # Example 1: Simple GET request
        print("\n1. GET Request:")
        response = await session.get('https://www.google.com/')
        print(f"   Status: {response.status}")
        print(f"   Data length: {len(response.data)} bytes")
        print(f"   OK: {response.ok}")

        # Example 2: Request with custom headers
        print("\n2. GET with Custom Headers:")
        custom_headers = {
            'Accept': 'application/json'
        }
        response = await session.get('https://httpbin.org/get', headers=custom_headers)
        print(f"   Status: {response.status}")
        print(f"   Response: {response.text[:200]}...")

        # Example 3: Concurrent requests
        print("\n3. Concurrent Requests:")
        tasks = [session.get('https://www.google.com/') for _ in range(3)]
        responses = await asyncio.gather(*tasks)
        for i, resp in enumerate(responses):
            print(f"   Request {i+1} - Status: {resp.status}")

        # Example 4: POST request with JSON
        print("\n4. POST Request with JSON:")
        response = await session.post(
            'https://httpbin.org/post',
            json_data={'test': 'data', 'number': 42}
        )
        print(f"   Status: {response.status}")
        print(f"   Response length: {len(response.data)} bytes")

        # Example 5: POST request with raw data
        print("\n5. POST Request with raw data:")
        response = await session.post(
            'https://httpbin.org/post',
            data='Hello, World!',
            headers={'Content-Type': 'text/plain'}
        )
        print(f"   Status: {response.status}")

    # Example using HTTP2Client (HTTP/2 only)
    print("\n" + "-" * 60)
    print("\n>>> Using HTTP2Client (HTTP/2 specific):")
    
    async with HTTP2Client(pool_size=10, connections_per_host=2) as client:
        print("\n6. HTTP/2 specific GET:")
        response = await client.get('https://www.google.com/')
        print(f"   Status: {response.status}")
        print(f"   Data length: {len(response.data)} bytes")

    print("\n" + "=" * 60)
    print("All examples completed!")


if __name__ == "__main__":
    asyncio.run(main())
