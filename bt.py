import asyncio
import time
import bencode
import os
import struct
import hashlib
from dataclasses import dataclass
from datetime import datetime
from bitstring import BitArray
from ipaddress import IPv4Address
import tracemalloc
from typing import List, Optional, Tuple, cast, Union, Dict, Any, Set

Addr = Tuple[str, int]

tracemalloc.start()
PEER_ID    = os.urandom(20)
BLOCK_SIZE = 2 ** 14  # 16 KB


nodes = asyncio.LifoQueue()  # type: asyncio.LifoQueue[Addr]
peers = asyncio.Queue()  # type: asyncio.Queue[Peer]
active_peers = asyncio.Queue()  # type: asyncio.Queue[Peer]
try_nodes = set()  # type: Set[str]
try_peers = set()  # type: Set[str]
unsaved_pieces = set()  # type: Set[int]
need_pieces = asyncio.Queue(100)  # type: asyncio.Queue[Piece]
finish_pieces = asyncio.Queue()  # type: asyncio.Queue[Piece]
retry_pieces = asyncio.Queue()  # type: asyncio.Queue[Piece]

def bytes_to_address(b: bytes | str) -> Tuple[str, int]:
    if type(b) is str:
        b = b.encode()
    b = cast(bytes, b)
    ip, port = struct.unpack('>IH', b)
    ip = IPv4Address(ip).compressed
    return (ip, port)


def to_bytes(x) -> Union[Dict[bytes, bytes], List[Any], bytes]:
    if isinstance(x, dict):
        result = {}
        for k, v in x.items():
            new_k = k.encode() if isinstance(k, str) else k
            result[new_k] = to_bytes(v)
        return result
    
    if isinstance(x, list):
        return [to_bytes(v) for v in x]

    if isinstance(x, str):
        return x.encode('utf-8')
    return x


def pprint(*values: object):
    print(datetime.now(), *values)


class Torrent:
    def __init__(self, torrent_file: str) -> None:
        with open(torrent_file, "rb") as f:
            torrent = bencode.bdecode(f.read())
            self.info_hash = hashlib.sha1(bencode.bencode(to_bytes(torrent["info"]))).digest()
            self.piece_length = torrent['info']['piece length']
            self.total_length = torrent['info']['length']
            self.piece_count = len(torrent['info']['pieces']) // 20
            self.pieces = torrent['info']['pieces']

        self.last_piece_length = self.total_length - (self.piece_count - 1) * self.piece_length  # 164 KB
        self.last_block_index = self.last_piece_length // BLOCK_SIZE  # 10
        self.last_block_size = self.last_piece_length - self.last_block_index * BLOCK_SIZE

        pprint(f"announce: {torrent.get('announce')}")
        pprint(f"announce-list: {torrent.get('announce-list')}")
        pprint(f"info name: {torrent['info']['name']}")
        pprint(f"info length: {self.total_length}")
        pprint(f"info piece length: {self.piece_length}")
        pprint(f"info hash: {self.info_hash}")
        pprint(f"info piece count: {self.piece_count}")

    def need_download_pieces(self, start: int, end: int):
        start = int(start // self.piece_length) * self.piece_length
        end = (1 + int(end // self.piece_length)) * self.piece_length
        for pos in range(start, end, self.piece_length):
            piece_index = int(pos // self.piece_length)
            piece_length = self.piece_length
            if piece_index == self.piece_count - 1:
                # last piece
                piece_length = self.last_piece_length
            piece_hash = self.pieces[piece_index*20: (piece_index+1)*20]
            offset = piece_index * self.piece_length
            yield Piece(piece_index, piece_length, offset, piece_hash)

@dataclass
class Event:
    type_: str
    piece_index: Optional[int] = None
    block_begin: Optional[int] = None
    block_length: Optional[int] = None

class Piece:
    def __init__(self, index: int, length: int, offset: int, hash: bytes):
        self.index = index
        self.hash = hash
        self.offset = offset
        self.length = length
        self.buf = bytearray(length)
        self.begin = 0
        self.downloading = False

    def prepare_block(self):
        block_size = self.length - self.begin
        if block_size > BLOCK_SIZE:
            block_size = BLOCK_SIZE

        return self.index, self.begin, block_size

    def set_block(self, begin: int, block: bytes) -> bool:
        if self.begin == begin:
            self.begin += len(block)
            self.buf[begin: begin+len(block)] = block

        if self.begin == self.length:
            if hashlib.sha1(self.buf).digest() == self.hash:
                return True
            else:
                pprint("prepare_block hash is not equal")
                self.begin = 0
        return False


class Peer:
    def __init__(self, addr: Addr, info_hash: bytes, piece_count: int) -> None:
        self.addr = addr
        self.info_hash = info_hash
        self.peer_id = b''
        self.choked = False
        self.choked_at = 0
        self.interested = False
        self.bitfield = cast(BitArray, BitArray(length=piece_count))
        self.buf = b''
        self.req_queue = asyncio.Queue()  # type: asyncio.Queue[Event]
        self.last_communicate = 0
        self.message_at = int(time.time())
        self.disconnect = False
        self.downloading_piece = dict()  # type: Dict[int, Piece]

    def have_piece(self, piece_index: int):
        return self.bitfield[piece_index]

    async def handshake(self, timeout: int=5):
        self._reader, self._writer = await asyncio.wait_for(
            asyncio.open_connection(self.addr[0], self.addr[1]),
            timeout,
        )
        self._writer.write(struct.pack(
            ">B19s8s20s20s",
            19,
            b"BitTorrent protocol",
            b"",
            self.info_hash,
            PEER_ID,	
        ))
        resp = await asyncio.wait_for(self._reader.readexactly(68), timeout)
        if len(resp) == 68:
            _, _, _, _info_hash, peer_id = struct.unpack(">B19s8s20s20s", resp)
            if self.info_hash != _info_hash:
                self._writer.close()
                raise RuntimeError(f"info_hash not equal")
            
            self.peer_id = peer_id
        else:
            self._writer.close()
            raise RuntimeError(f"handshake not match {resp}")

    async def request(self, timeout: int=5):
        while not self.disconnect:
            if int(time.time()) - self.last_communicate > 60:
                pprint(f"[peer: {str(self.addr)}] send: keep-alive")
                await self._keep_alive()
            
            if self.choked and time.time() - self.choked_at > 60:
                pprint(f"[peer: {str(self.addr)}] disconnect due to choke")
                await self.do_disconnect()
                return

            if self.choked:
                await asyncio.sleep(timeout)
                continue

            if self.req_queue.empty() and time.time() - self.message_at > 30:
                for _, piece in self.downloading_piece.items():
                    await self.request_piece(piece)
        
            try:
                event = await asyncio.wait_for(self.req_queue.get(), timeout=timeout)
            except TimeoutError:
                continue

            if event.type_ == "request":
                # pprint(f"[peer: {str(self.addr)}] send: {event}")
                await self._request(event.piece_index, event.block_begin, event.block_length)  # type: ignore
            elif event.type_ == "interested":
                # pprint(f"[peer: {str(self.addr)}] send: {event}")
                await self._interested()
            elif event.type_ == "unchoke":
                pprint(f"[peer: {str(self.addr)}] send: {event}")
                await self._unchoke()

            await asyncio.sleep(0.02)
            

    async def _request(self, piece_index: int, block_begin: int, block_length: int):
        # request: <len=0013><id=6><index><begin><length>
        self._writer.write(
            struct.pack(">IBIII", 13, 6, piece_index, block_begin, block_length)
        )
        self.last_communicate = int(time.time())

    async def _keep_alive(self):
        # keep-alive: <len=0000>
        self._writer.write(struct.pack(">I", 0))
        self.last_communicate = int(time.time())

    async def _cancel(self):
        ...

    async def _port(self):
        ...

    async def _choke(self):
        # choke: <len=0001><id=0>
        self._writer.write(struct.pack(">IB", 1, 0))
        self.last_communicate = int(time.time())

    async def _unchoke(self):
        # unchoke: <len=0001><id=1>
        self._writer.write(struct.pack(">IB", 1, 1))
        self.last_communicate = int(time.time())

    async def _interested(self):
        # interested: <len=0001><id=2>
        self._writer.write(struct.pack(">IB", 1, 2))
        self.last_communicate = int(time.time())

    async def _not_interested(self):
        # not interested: <len=0001><id=3>
        self._writer.write(struct.pack(">IB", 1, 3))
        self.last_communicate = int(time.time())

    async def _have(self, piece_index: int):
        # have: <len=0005><id=4><piece index>
        self._writer.write(struct.pack(">IBI", 1, 4, piece_index))
        self.last_communicate = int(time.time())

    async def _bitfield(self):
        ...

    async def _piece(self):
        ...

    async def do_disconnect(self):
        if self.disconnect:
            return
        
        self.disconnect = True
        for _, piece in self.downloading_piece.items():
            print(f"[peer: {str(self.addr)}] disconnect, put back piece#{piece.index}")
            await retry_pieces.put(piece)

        self.downloading_piece.clear()
        self._writer.close()

    async def request_piece(self, piece: Piece):
        self.req_queue.put_nowait(Event("interested"))
        for begin in range(0, piece.length, BLOCK_SIZE):
            length = piece.length - begin 
            if length > BLOCK_SIZE:
                length = BLOCK_SIZE
            await self.req_queue.put(Event("request", piece.index, begin, length))
        self.downloading_piece[piece.index] = piece
            
    async def response(self, timeout: int=5):
        max_empty_resp = 0
        while max_empty_resp < 5:
            try:
                resp = await asyncio.wait_for(self._reader.read(262144), timeout)
                if resp == b'':
                    max_empty_resp += 1
                self.buf += resp
            except TimeoutError:
                ...
            except (BrokenPipeError, ConnectionResetError):
                break
            
            while len(self.buf) >= 4:
                has_message = False
                length_prefix = struct.unpack(">I", self.buf[:4])[0]
                if length_prefix == 0:  # keep-alive: <len=0000>
                    self.buf = self.buf[4:]
                    pprint(f"[peer: {str(self.addr)}] receive: keep-alive")
                    continue
                
                message_id = -1
                if len(self.buf) > 5:
                    message_id = struct.unpack(">B", self.buf[4:5])[0]

                if length_prefix == 1 and message_id != -1:
                    if message_id == 0: # choke: <len=0001><id=0>
                        self.choked = True
                        self.choked_at = int(time.time())
                        self.message_at = int(time.time())
                        pprint(f"[peer: {str(self.addr)}] receive: choke")
                    elif message_id == 1: # unchoke: <len=0001><id=1>
                        self.choked = False
                        self.message_at = int(time.time())
                        pprint(f"[peer: {str(self.addr)}] receive: unchoke")
                    elif message_id == 2: # interested: <len=0001><id=2>
                        self.interested = True
                        self.message_at = int(time.time())
                        pprint(f"[peer: {str(self.addr)}] receive: interested")
                    elif message_id == 3: # not interested: <len=0001><id=3>
                        self.interested = False
                        self.message_at = int(time.time())
                        pprint(f"[peer: {str(self.addr)}] receive: not interested")
                    
                    self.buf = self.buf[5:]
                    continue
                
                if message_id == 4 and len(self.buf) >= 9: # have: <len=0005><id=4><piece index>
                    has_message = True
                    self.message_at = int(time.time())
                    index = struct.unpack(">I", self.buf[5: 9])[0]
                    self.bitfield.set(1, index)
                    self.buf = self.buf[9:]
                    pprint(f"[peer: {str(self.addr)}] receive: have {index}")

                if message_id == 5 and len(self.buf) >= length_prefix+4: # bitfield: <len=0001+X><id=5><bitfield>
                    has_message = True
                    self.message_at = int(time.time())
                    self.bitfield = cast(BitArray, BitArray(bytes=self.buf[5: length_prefix+4]))
                    self.buf = self.buf[length_prefix+4:]
                    pprint(f"[peer: {str(self.addr)}] receive: bitfield")
                
                if  message_id == 6 and len(self.buf) >= 17: # request: <len=0013><id=6><index><begin><length>
                    has_message = True
                    self.message_at = int(time.time())
                    index, begin, length = struct.unpack(">III", self.buf[5: 17])
                    self.buf = self.buf[17:]
                    pprint(f"[peer: {str(self.addr)}] receive: request {index} {begin} {length}")
                
                if message_id == 7 and len(self.buf) >= length_prefix+4: # piece: <len=0009+X><id=7><index><begin><block>
                    has_message = True
                    self.message_at = int(time.time())
                    index, begin = struct.unpack(">II", self.buf[5: 13])
                    block = self.buf[13: length_prefix+4]
                    self.buf = self.buf[length_prefix+4:]
                    if index in self.downloading_piece:
                        finish = self.downloading_piece[index].set_block(begin, block)
                        if finish:
                            pprint(f"[peer: {str(self.addr)}] finish: piece#{index}")
                            piece = self.downloading_piece[index]
                            del self.downloading_piece[index]
                            await finish_pieces.put(piece)
                    else:
                        pprint(f"[peer: {str(self.addr)}] receive: un-requested piece#{index} {begin} {len(block)=}")
                
                if message_id == 8 and len(self.buf) >= 17: # cancel: <len=0013><id=8><index><begin><length>
                    has_message = True
                    self.message_at = int(time.time())
                    index, begin, length = struct.unpack(">III", self.buf[5: 17])
                    self.buf = self.buf[17:]
                    pprint(f"[peer: {str(self.addr)}] receive: cancel {index} {begin} {length}")

                if message_id == 9 and len(self.buf) >= 7: # port: <len=0003><id=9><listen-port>
                    has_message = True
                    self.message_at = int(time.time())
                    port = struct.unpack(">I", self.buf[5: 7])
                    self.buf = self.buf[7:]
                    pprint(f"[peer: {str(self.addr)}] receive: port {port}")

                if not has_message:
                    break

        pprint(f"[peer: {str(self.addr)}] disconnect due to max_empty_resp")
        await self.do_disconnect()



class DHT:

    class DHTProtocol(asyncio.DatagramProtocol):
        def __init__(self, message, on_response, on_error=None):
            self.message = message
            self.on_response = on_response
            self.on_error = on_error or (lambda e: None)

        def connection_made(self, transport):
            self.transport = transport
            self.transport.sendto(self.message)

        def datagram_received(self, data, addr):
            self.on_response(data)
            self.transport.close()

        def error_received(self, exc):
            self.on_error(exc)
            self.transport.close()

        def connection_lost(self, exc):
            pass  # Optional: handle cleanup

    def __init__(self, node: Addr):
        self.node = node

    async def crawl(self, info_hash: bytes, piece_count: int, timeout: int=5) -> Tuple[List[Addr], List[Peer]]:
        loop = asyncio.get_running_loop() 
        message = bencode.bencode({
            b't': os.urandom(2),
            b'y': b'q',
            b'q': b'get_peers',
            b'a': {
                b'id': os.urandom(20),
                b'info_hash': info_hash
            }
        })
        response_future = loop.create_future()
        def on_response(data):
            if not response_future.done():
                try:
                    response_future.set_result(bencode.bdecode(data))
                except Exception:
                    # pprint(data)
                    response_future.set_result(dict())

        def on_error(exc):
            if not response_future.done():
                response_future.set_exception(exc)
        
        nodes = []  # type: List[Addr]
        peers = []  # type: List[Peer]
        await loop.create_datagram_endpoint(
            lambda: self.DHTProtocol(message, on_response, on_error),
            remote_addr=self.node
        )
        res = await asyncio.wait_for(response_future, timeout)
        if "nodes" in res["r"]:
            r_nodes = res["r"]["nodes"]
            for i in range(0, len(r_nodes), 26):
                node_id = r_nodes[i: i + 19]
                closer_node = bytes_to_address(r_nodes[i + 20: i + 26])
                nodes.append(closer_node)

        if "values" in res["r"]:
            for value in res["r"]["values"]:
                peers.append(Peer(bytes_to_address(value), info_hash, piece_count))
        

        return nodes, peers



async def crawl_peers_dht(torrent: Torrent):
    try:
        while True:
            if peers.qsize() < 100:
                if nodes.qsize() > 10:
                    ns = [nodes.get_nowait() for _ in range(10)]
                else:
                    ns = [await nodes.get()]

                res = await asyncio.gather(
                    *[DHT(node).crawl(torrent.info_hash, torrent.piece_count) for node in ns],
                    return_exceptions=True
                )
                for i, node in enumerate(ns):
                    r = res[i]
                    if type(r) is tuple:
                        closer_nodes, new_peers = r
                        for npeer in new_peers:
                            if npeer.addr[0] not in try_peers:
                                try_peers.add(npeer.addr[0])
                                await peers.put(npeer)
                        for cnode in closer_nodes:
                            if cnode[0] not in try_nodes:
                                try_nodes.add(cnode[0])
                                await nodes.put(cnode)
                    else:
                        if type(r) in (TimeoutError, ConnectionRefusedError, OSError, KeyError, ConnectionResetError):
                            ...
                        else:
                            pprint(f"[crawl_peers_dht] failed to connect node:{str(node):30} err: {type(r)}")
                            pass

            else:
                await asyncio.sleep(2)
    except asyncio.CancelledError:
        pass


async def peer_handshake():
    try:
        while True:
            if active_peers.qsize() < 20:
                if peers.qsize() > 10:
                    ps = [peers.get_nowait() for _ in range(10)]
                else:
                    ps = [await peers.get()]
                
                
                res = await asyncio.gather(
                    *[peer.handshake() for peer in ps],
                    return_exceptions=True
                )
                for i, peer in enumerate(ps):
                    r = res[i]
                    if r is None:
                        asyncio.create_task(peer.request())
                        asyncio.create_task(peer.response())
                        await active_peers.put(peer)
                        pprint(f"[peer_handshake] success to handshake with peer:{str(peer.addr)} {str(peer.peer_id)}")
                    elif type(r) in (TimeoutError, ConnectionRefusedError, ConnectionResetError, asyncio.IncompleteReadError):
                        pass
                    else:
                        pprint(f"[peer_handshake] failed to handshake with peer:{str(peer.addr)} err:{type(r)}")
            else:
                await asyncio.sleep(5)
    except asyncio.CancelledError:
        pass


async def debug():
    try:
        while True:
            current, peak = tracemalloc.get_traced_memory()
            pprint(f"[debug] {nodes.qsize()=} {peers.qsize()=} {active_peers.qsize()=} {retry_pieces.qsize()=} current={current/1e6:.1f}MB, peak={peak/1e6:.1f}MB")
            await asyncio.sleep(3)
    except asyncio.CancelledError:
        pass


async def piece_save(filename: str):
    try:
        with open(filename, "wb") as _:
            ... 
        while len(unsaved_pieces) > 0:
            piece = await finish_pieces.get()
            with open(filename, "r+b") as f:
                f.seek(piece.offset)
                f.write(piece.buf)

            unsaved_pieces.remove(piece.index)
            pprint(f"[piece_save] {len(unsaved_pieces)=} {finish_pieces.qsize()=} finish piece#{piece.index}")
            del piece
            await asyncio.sleep(0)
    except asyncio.CancelledError:
        pass

async def request_piece():
    try:
        while True:
            peer = await active_peers.get()
            if peer.disconnect:
                continue
            
            if not retry_pieces.empty():
                piece = await retry_pieces.get()
            else:
                piece = await need_pieces.get()
            
            if len(peer.downloading_piece) <= 5 and peer.have_piece(piece.index):
                pprint(f"[request_piece] {str(peer.addr)} request piece#{piece.index}")
                await peer.request_piece(piece)
            else:
                await retry_pieces.put(piece)

            await active_peers.put(peer)
            await asyncio.sleep(0.02)
    except asyncio.CancelledError:
        pass

async def need_download_pieces(torrent: Torrent, start_bytes: int, end_bytes: int):
    for piece in torrent.need_download_pieces(start_bytes, end_bytes):
        if retry_pieces.qsize() > 50:
            await asyncio.sleep(5)
        else:
            unsaved_pieces.add(piece.index)
            await need_pieces.put(piece)

async def download(torrent_path: str, start_bytes: int, end_bytes: int, save_file: str):
    torrent = Torrent(torrent_path)
    nodes.put_nowait(('67.215.246.10', 6881))
    # peers.put_nowait(Peer(('127.0.0.1', 26415), torrent.info_hash, torrent.piece_count))

    asyncio.create_task(debug())
    asyncio.create_task(peer_handshake())
    asyncio.create_task(crawl_peers_dht(torrent))

    asyncio.create_task(need_download_pieces(torrent, start_bytes, end_bytes))
    asyncio.create_task(request_piece())

    await asyncio.sleep(1)
    await piece_save(save_file)


async def main():
    await download("./ubuntu-24.04.3-live-server-amd64.iso.torrent", 0, 3303444480, "ubuntu.iso")


if __name__ == "__main__":
    asyncio.run(main())
