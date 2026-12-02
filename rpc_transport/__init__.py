"""rpc_transport — multiplexed RPC transport over a single local socket.

One connection carries four kinds of traffic on one byte stream:

  * unary request / response   (REQUEST / RESPONSE)
  * streaming data             (DATA + FLAG_END)
  * cancellation control       (CANCEL / CANCEL_ACK)
  * flow control / liveness    (WINDOW_UPDATE / PING / PONG)

The implementation uses blocking sockets with one reader thread and one
writer thread per connection, a priority scheduler with a fairness burst
cap, per-stream credit windows, bounded frame size and a separate control
queue.  See ``verify_scenario.py`` for the end-to-end acceptance scenario.
"""

from .framing import (
    MAGIC,
    VERSION,
    HEADER_SIZE,
    HEADER_STRUCT,
    Frame,
    FrameCodecError,
    ConnectionClosed,
    encode_frame,
    read_frame,
    write_all,
    # frame types
    HELLO,
    REQUEST,
    RESPONSE,
    DATA,
    CANCEL,
    CANCEL_ACK,
    WINDOW_UPDATE,
    PING,
    PONG,
    ERROR,
    # flags
    FLAG_END,
    FLAG_STREAM,
)
from .ledger import Ledger
from .transport import (
    Connection,
    Stream,
    StreamCancelled,
    StreamError,
    ReadGate,
    FrameItem,
    DEFAULT_INITIAL_WINDOW,
    DEFAULT_MAX_PAYLOAD,
    CONTROL_BURST_MAX,
)
from .rpc import RpcClient, RpcServer, RpcError, RpcCancelled, ServerStream

__all__ = [
    "MAGIC", "VERSION", "HEADER_SIZE", "HEADER_STRUCT", "Frame",
    "FrameCodecError", "ConnectionClosed", "encode_frame", "read_frame",
    "write_all",
    "HELLO", "REQUEST", "RESPONSE", "DATA", "CANCEL", "CANCEL_ACK",
    "WINDOW_UPDATE", "PING", "PONG", "ERROR",
    "FLAG_END", "FLAG_STREAM",
    "Ledger", "Connection", "Stream", "StreamCancelled", "StreamError",
    "ReadGate", "FrameItem", "DEFAULT_INITIAL_WINDOW", "DEFAULT_MAX_PAYLOAD",
    "CONTROL_BURST_MAX",
    "RpcClient", "RpcServer", "RpcError", "RpcCancelled", "ServerStream",
]

__version__ = "1.0.0"
