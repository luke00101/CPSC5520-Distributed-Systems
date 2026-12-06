#!/usr/bin/env python3
"""
lab5.py
Luke McClure
SeattleU CPSC 5520 – Distributed Systems

Connects to a Bitcoin full node, fetches the block at height (SU_ID % 10000),
and demonstrates how modifying a transaction output changes the Merkle root
and block hash, and why the modified block would be rejected.
"""

import socket
import time
import hashlib
from time import gmtime, strftime

# ***************************************************************
# CONSTANTS / CONFIG

MAINNET_MAGIC = bytes.fromhex("f9beb4d9")  # Bitcoin mainnet network "magic" value
HDR_SZ = 24                                # Size of the Bitcoin P2P message header
PROTOCOL_VERSION = 70015                   # Commonly used protocol version

# ***************************************************************
# INFO

SU_ID = 1155  # Sanitized demo ID preserving SU_ID % 10000 == 1155
TARGET_HEIGHT = SU_ID % 10000  # 1155 for your ID

# ***************************************************************
# NODE TO CONNECT TO

NODE_HOST = "24.35.81.15"     # ensure port connects or pick another
NODE_PORT = 8333

# ***************************************************************
# GENESIS BLOCK HASH (big endian)

# Bitcoin mainnet genesis block hash (display / big-endian form)
GENESIS_HASH_BE = bytes.fromhex(
    "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f"
)
# For sending on the wire, we use little-endian (reversed)
GENESIS_HASH_LE = GENESIS_HASH_BE[::-1]

# ***************************************************************
# BASIC ENCODING HELPERS

def uint8_t(n):
    """
    Encode an integer as an unsigned 8-bit (1-byte) little-endian value.
    """
    return int(n).to_bytes(1, byteorder='little', signed=False)


def uint16_t(n, byteorder='little'):
    """
    Encode an integer as an unsigned 16-bit (2-byte) value with the given byte order.
    """
    return int(n).to_bytes(2, byteorder=byteorder, signed=False)


def int32_t(n):
    """
    Encode an integer as a signed 32-bit (4-byte) little-endian value.
    """
    return int(n).to_bytes(4, byteorder='little', signed=True)


def uint32_t(n):
    """
    Encode an integer as an unsigned 32-bit (4-byte) little-endian value.
    """
    return int(n).to_bytes(4, byteorder='little', signed=False)


def int64_t(n):
    """
    Encode an integer as a signed 64-bit (8-byte) little-endian value.
    """
    return int(n).to_bytes(8, byteorder='little', signed=True)


def uint64_t(n):
    """
    Encode an integer as an unsigned 64-bit (8-byte) little-endian value.
    """
    return int(n).to_bytes(8, byteorder='little', signed=False)


def unmarshal_int(b):
    """
    Decode a signed integer from little-endian bytes.
    """
    return int.from_bytes(b, byteorder='little', signed=True)


def unmarshal_uint(b, byteorder='little'):
    """
    Decode an unsigned integer from bytes, using the given byte order.
    """
    return int.from_bytes(b, byteorder=byteorder, signed=False)


def compactsize_t(n):
    """
    Serialize a CompactSize (Bitcoin varint) unsigned integer.

    The encoding is:
      n < 253        -> 1 byte
      n <= 0xffff    -> 0xfd + 2 bytes
      n <= 0xffffffff-> 0xfe + 4 bytes
      else           -> 0xff + 8 bytes
    """
    if n < 252:
        return uint8_t(n)
    if n < 0xffff:
        return uint8_t(0xfd) + uint16_t(n)
    if n < 0xffffffff:
        return uint8_t(0xfe) + uint32_t(n)
    return uint8_t(0xff) + uint64_t(n)


def parse_compactsize(b, offset):
    """
    Parse a CompactSize integer starting at b[offset].

    Returns:
      (value, new_offset), where new_offset is just after the varint.
    """
    key = b[offset]
    if key < 0xfd:
        return key, offset + 1
    if key == 0xfd:
        return unmarshal_uint(b[offset + 1:offset + 3]), offset + 3
    if key == 0xfe:
        return unmarshal_uint(b[offset + 1:offset + 5]), offset + 5
    # 0xff
    return unmarshal_uint(b[offset + 1:offset + 9]), offset + 9


def unmarshal_compactsize(b):
    """
    Parse a CompactSize integer from the beginning of byte string b.

    This version returns:
      (prefix_bytes, value)
    where prefix_bytes is the raw encoded varint, and value is the decoded integer.

    This helper is used by the instructor's print_version_msg code.
    """
    key = b[0]
    if key == 0xff:
        return b[0:9], unmarshal_uint(b[1:9])
    if key == 0xfe:
        return b[0:5], unmarshal_uint(b[1:5])
    if key == 0xfd:
        return b[0:3], unmarshal_uint(b[1:3])
    # Otherwise, 1-byte integer
    return b[0:1], unmarshal_uint(b[0:1])


def checksum(payload: bytes) -> bytes:
    """
    Compute the 4-byte Bitcoin message checksum for a payload.

    checksum = first 4 bytes of double-SHA256(payload)
    """
    return hashlib.sha256(hashlib.sha256(payload).digest()).digest()[:4]


def double_sha256(b: bytes) -> bytes:
    """
    Compute Bitcoin-style double SHA-256: sha256(sha256(b)).
    """
    return hashlib.sha256(hashlib.sha256(b).digest()).digest()


def bool_t(flag):
    """
    Encode a boolean as uint8_t: 1 for True, 0 for False.
    """
    return uint8_t(1 if flag else 0)


def ipv6_from_ipv4(ipv4_str):
    """
    Map an IPv4 address string (e.g., '1.2.3.4') to an IPv6-mapped byte representation.

    Bitcoin uses IPv6 addresses, so IPv4 is embedded as ::ffff:1.2.3.4.
    """
    pchIPv4 = bytearray([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff])
    return pchIPv4 + bytearray((int(x) for x in ipv4_str.split('.')))


def ipv6_to_ipv4(ipv6):
    """
    Extract the IPv4 address string from an IPv6-mapped address.
    """
    return '.'.join([str(b) for b in ipv6[12:]])

# ***************************************************************
# P2P MESSAGE HELPERS

def make_header(command: str, payload: bytes) -> bytes:
    """
    Build a Bitcoin P2P message header for the given command and payload.

    Header layout (24 bytes total):
      4  bytes: magic
      12 bytes: ASCII command, null padded
      4  bytes: payload length (little-endian)
      4  bytes: checksum = first 4 bytes of double-SHA256(payload)
    """
    cmd_bytes = command.encode('ascii')
    cmd_padded = cmd_bytes + b'\x00' * (12 - len(cmd_bytes))
    length = uint32_t(len(payload))
    cksum = checksum(payload)
    return MAINNET_MAGIC + cmd_padded + length + cksum


def make_message(command: str, payload: bytes = b'') -> bytes:
    """
    Build a full P2P message: header + payload.
    """
    return make_header(command, payload) + payload


def recv_all(sock, nbytes) -> bytes:
    """
    Receive exactly nbytes from a blocking TCP socket, or raise if connection closes.

    This ensures we don't accidentally parse a partial header or payload.
    """
    data = b''
    while len(data) < nbytes:
        chunk = sock.recv(nbytes - len(data))
        if not chunk:
            raise ConnectionError("Socket closed while receiving")
        data += chunk
    return data


def read_message(sock):
    """
    Read one full Bitcoin P2P message from the socket.

    Returns:
      (command_string, payload_bytes)
    """
    # First read the fixed 24-byte header
    header = recv_all(sock, HDR_SZ)
    magic, cmd_raw, length_raw, cksum = header[:4], header[4:16], header[16:20], header[20:24]

    # Sanity check that we are on the expected network (mainnet)
    if magic != MAINNET_MAGIC:
        raise ValueError(f"Wrong magic: got {magic.hex()}, expected {MAINNET_MAGIC.hex()}")

    # Then read exactly payload length bytes
    length = unmarshal_uint(length_raw)
    payload = recv_all(sock, length)

    # Decode command string (strip trailing nulls)
    cmd = cmd_raw.rstrip(b"\x00").decode('ascii')

    # Optionally verify checksum
    if checksum(payload) != cksum:
        print("WARNING: checksum mismatch for command", cmd)

    return cmd, payload

# ***************************************************************
# PRINT HELPERS

def print_header(header, expected_cksum=None):
    """
    Pretty-print a P2P header for debugging.

    Returns:
      command name as a string.
    """
    magic, command_hex, payload_size, cksum = header[:4], header[4:16], header[16:20], header[20:]
    command = str(bytearray([b for b in command_hex if b != 0]), encoding='utf-8')
    psz = unmarshal_uint(payload_size)
    if expected_cksum is None:
        verified = ''
    elif expected_cksum == cksum:
        verified = '(verified)'
    else:
        verified = '(WRONG!! ' + expected_cksum.hex() + ')'
    prefix = '  '
    print(prefix + 'HEADER')
    print(prefix + '-' * 56)
    prefix *= 2
    print('{}{:32} magic'.format(prefix, magic.hex()))
    print('{}{:32} command: {}'.format(prefix, command_hex.hex(), command))
    print('{}{:32} payload size: {}'.format(prefix, payload_size.hex(), psz))
    print('{}{:32} checksum {}'.format(prefix, cksum.hex(), verified))
    return command


def print_version_msg(b):
    """
    Print the contents of a 'version' message payload.

    This uses the provided logic for parsing the version message fields.
    """
    # Pull out fields by fixed offsets
    version, my_services, epoch_time, your_services = b[:4], b[4:12], b[12:20], b[20:28]
    rec_host, rec_port, my_services2, my_host, my_port = b[28:44], b[44:46], b[46:54], b[54:70], b[70:72]
    nonce = b[72:80]

    # user_agent is a CompactSize-prefixed string
    user_agent_size, uasz = unmarshal_compactsize(b[80:])
    i = 80 + len(user_agent_size)
    user_agent = b[i:i + uasz]
    i += uasz

    # start_height and relay flag
    start_height, relay = b[i:i + 4], b[i + 4:i + 5]
    extra = b[i + 5:]

    prefix = '  '
    print(prefix + 'VERSION')
    print(prefix + '-' * 56)
    prefix *= 2
    print('{}{:32} version {}'.format(prefix, version.hex(), unmarshal_int(version)))
    print('{}{:32} my services'.format(prefix, my_services.hex()))
    time_str = strftime("%a, %d %b %Y %H:%M:%S GMT", gmtime(unmarshal_int(epoch_time)))
    print('{}{:32} epoch time {}'.format(prefix, epoch_time.hex(), time_str))
    print('{}{:32} your services'.format(prefix, your_services.hex()))
    print('{}{:32} your host {}'.format(prefix, rec_host.hex(), ipv6_to_ipv4(rec_host)))
    print('{}{:32} your port {}'.format(prefix, rec_port.hex(), unmarshal_uint(rec_port, 'big')))
    print('{}{:32} my services (again)'.format(prefix, my_services2.hex()))
    print('{}{:32} my host {}'.format(prefix, my_host.hex(), ipv6_to_ipv4(my_host)))
    print('{}{:32} my port {}'.format(prefix, my_port.hex(), unmarshal_uint(my_port, 'big')))
    print('{}{:32} nonce'.format(prefix, nonce.hex()))
    print('{}{:32} user agent size {}'.format(prefix, user_agent_size.hex(), uasz))
    print('{}{:32} user agent \'{}\''.format(prefix, user_agent.hex(),
                                             str(user_agent, encoding='utf-8', errors='ignore')))
    print('{}{:32} start height {}'.format(prefix, start_height.hex(), unmarshal_uint(start_height)))
    print('{}{:32} relay {}'.format(prefix, relay.hex(), bytes(relay) != b'\0'))
    if len(extra) > 0:
        print('{}{:32} EXTRA!!'.format(prefix, extra.hex()))


# ***************************************************************
# BUILD SPECIFIC MESSAGES

def build_version_payload(my_ip: str, my_port: int) -> bytes:
    """
    Construct the 'version' message payload.

    Fields (in order):
      - version
      - services
      - timestamp
      - addr_recv (services, ip, port)
      - addr_from (services, ip, port)
      - nonce
      - user_agent (CompactSize + string)
      - start_height
      - relay
    """
    version = int32_t(PROTOCOL_VERSION)
    services = uint64_t(0)
    timestamp = int64_t(int(time.time()))

    # addr_recv: info about the remote peer we are connecting to
    recv_services = uint64_t(0)
    recv_ip = ipv6_from_ipv4(NODE_HOST)
    recv_port = uint16_t(NODE_PORT, byteorder='big')

    # addr_from: info about this node
    from_services = uint64_t(0)
    from_ip = ipv6_from_ipv4(my_ip)
    from_port = uint16_t(my_port, byteorder='big')

    nonce = uint64_t(0)  # not used

    # user agent as a CompactSize-prefixed string, e.g. "/SU-lab5:0.1/"
    ua_str = "/SU-lab5:0.1/"
    ua_bytes = ua_str.encode('utf-8')
    ua_len = compactsize_t(len(ua_bytes))

    start_height = int32_t(0)   # pretend to be a node at height 0
    relay = bool_t(True)        # ask to receive tx relays

    payload = (
        version +
        services +
        timestamp +
        recv_services + recv_ip + recv_port +
        from_services + from_ip + from_port +
        nonce +
        ua_len + ua_bytes +
        start_height +
        relay
    )
    return payload


def build_verack_payload() -> bytes:
    """
    Construct the 'verack' payload.

    verack has an empty payload.
    """
    return b""


def build_getheaders_payload(start_hashes_le, stop_hash_le) -> bytes:
    """
    Construct a 'getheaders' payload.

    Layout:
      - uint32 version
      - CompactSize hash_count
      - hash_count * 32-byte block locator hashes (little-endian)
      - 32-byte stop hash (little-endian)
    """
    ver = uint32_t(PROTOCOL_VERSION)
    count = compactsize_t(len(start_hashes_le))
    payload = ver + count
    for h in start_hashes_le:
        payload += h
    payload += stop_hash_le
    return payload


def build_getdata_for_block(block_hash_le: bytes) -> bytes:
    """
    Construct a 'getdata' payload requesting a single block.

    Layout:
      - CompactSize count = 1
      - uint32 type = 2 (MSG_BLOCK)
      - 32 bytes block hash (little-endian)
    """
    inv_type_block = uint32_t(2)  # 2 = MSG_BLOCK
    count = compactsize_t(1)
    return count + inv_type_block + block_hash_le

# ***************************************************************
# BLOCK / TX UTILITIES

def parse_block_header(b: bytes):
    """
    Parse an 80-byte block header into a dict of fields.

    Returns:
      {
        "version": int,
        "prev_hash": hex-string (big-endian),
        "merkle_root": hex-string (big-endian),
        "timestamp": int,
        "bits": int,
        "nonce": int,
      }
    """
    if len(b) < 80:
        raise ValueError("Block header too short")

    version = unmarshal_int(b[0:4])
    # In the header, prev hash and merkle root are stored little-endian; for display we reverse to big-endian hex.
    prev_hash = b[4:36][::-1].hex()
    merkle_root = b[36:68][::-1].hex()
    timestamp = unmarshal_uint(b[68:72])
    bits = unmarshal_uint(b[72:76])
    nonce = unmarshal_uint(b[76:80])
    return {
        "version": version,
        "prev_hash": prev_hash,
        "merkle_root": merkle_root,
        "timestamp": timestamp,
        "bits": bits,
        "nonce": nonce,
    }


def merkle_root_from_txids(txids_le: list[bytes]) -> bytes:
    """
    Compute a Merkle root from a list of txids (each as bytes, little-endian).

    Algorithm:
      - If odd number of hashes at a level, duplicate the last one.
      - Concatenate pairs and double-SHA256 to get the parent level.
      - Repeat until only one hash remains.
      - Return that as the Merkle root (little-endian).
    """
    if not txids_le:
        return b"\x00" * 32

    level = txids_le[:]
    # Build the tree upward until only one hash remains
    while len(level) > 1:
        if len(level) % 2 == 1:
            # Duplicate last hash if odd number at this level
            level.append(level[-1])
        new_level = []
        for i in range(0, len(level), 2):
            new_level.append(double_sha256(level[i] + level[i + 1]))
        level = new_level
    return level[0]


def parse_transaction(block_bytes: bytes, offset: int):
    """
    Parse a single (non-SegWit) transaction starting at block_bytes[offset].

    Returns:
      (tx_dict, new_offset), where tx_dict contains:
        - version
        - vin (list of inputs)
        - vout (list of outputs)
        - locktime
        - raw_start, raw_end (byte indices for the raw tx)
        - txid_le (internal little-endian)
        - txid_be (display-ready big-endian hex string)
    """
    tx_start = offset

    # 4-byte version
    version = unmarshal_int(block_bytes[offset:offset + 4])
    offset += 4

    # vin_count as CompactSize
    vin_count, offset = parse_compactsize(block_bytes, offset)
    vin = []

    # Parse each input
    for _ in range(vin_count):
        # 32-byte previous tx hash (little-endian)
        prev_hash = block_bytes[offset:offset + 32]
        offset += 32

        # 4-byte previous output index
        prev_index = unmarshal_uint(block_bytes[offset:offset + 4])
        offset += 4

        # scriptSig (length as CompactSize + script bytes)
        script_len, offset = parse_compactsize(block_bytes, offset)
        script_start = offset
        script_sig = block_bytes[script_start:script_start + script_len]
        offset += script_len

        # 4-byte sequence value
        sequence = unmarshal_uint(block_bytes[offset:offset + 4])
        offset += 4

        vin.append({
            "prev_hash": prev_hash,
            "prev_index": prev_index,
            "script_sig": script_sig,
            "sequence": sequence,
        })

    # vout_count as CompactSize
    vout_count, offset = parse_compactsize(block_bytes, offset)
    vout = []

    # Parse each output
    for _ in range(vout_count):
        # 8-byte value in satoshis
        value = unmarshal_int(block_bytes[offset:offset + 8])
        offset += 8

        # scriptPubKey (length as CompactSize + script bytes)
        script_len, offset = parse_compactsize(block_bytes, offset)
        script_start = offset
        script_pubkey = block_bytes[script_start:script_start + script_len]
        offset += script_len

        vout.append({
            "value": value,
            "script_pubkey": script_pubkey,
            # These offsets help us locate and modify the script later
            "script_abs_offset": script_start,
            "script_len": script_len,
        })

    # 4-byte locktime
    locktime = unmarshal_uint(block_bytes[offset:offset + 4])
    offset += 4

    tx_end = offset

    # Raw transaction bytes (for txid calculation)
    raw_tx = block_bytes[tx_start:tx_end]

    # txid is double-SHA256 of the raw transaction (little-endian internally)
    txid_le = double_sha256(raw_tx)
    txid_be = txid_le[::-1].hex()  # human-readable big-endian

    tx = {
        "version": version,
        "vin": vin,
        "vout": vout,
        "locktime": locktime,
        "raw_start": tx_start,
        "raw_end": tx_end,
        "txid_le": txid_le,
        "txid_be": txid_be,
    }
    return tx, offset


def parse_block(block_payload: bytes):
    """
    Parse a full block payload (no P2P header) into header and transaction list.

    Returns:
      (header_dict, header_bytes, txs_list, txids_le_list)
    """
    # First 80 bytes are the block header
    header_bytes = block_payload[:80]
    header = parse_block_header(header_bytes)

    offset = 80

    # Transaction count as CompactSize
    tx_count, offset = parse_compactsize(block_payload, offset)

    txs = []
    txids_le = []

    # Parse each transaction in sequence
    for _ in range(tx_count):
        tx, offset = parse_transaction(block_payload, offset)
        txs.append(tx)
        txids_le.append(tx["txid_le"])

    return header, header_bytes, txs, txids_le

# ***************************************************************
# MAIN WORKFLOW

def main():
    """
    Main entry point.

    Steps:
      1. Connect to a Bitcoin full node over TCP.
      2. Perform version/verack handshake.
      3. Send getheaders from genesis and collect headers.
      4. Find the header at TARGET_HEIGHT and compute its block hash.
      5. Request the full block with getdata.
      6. Parse the block, compute and verify Merkle root.
      7. Modify one transaction output script and recompute Merkle root + block hash.
      8. Print a report explaining why the modified block is invalid to the network.
    """
    print(f"SU ID: {SU_ID}, target block height = {TARGET_HEIGHT}")
    print(f"Connecting to node {NODE_HOST}:{NODE_PORT} ...")

    # Use a context manager so the socket closes automatically
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.connect((NODE_HOST, NODE_PORT))
        local_ip, local_port = sock.getsockname()
        print(f"Connected from local {local_ip}:{local_port}")

        # 1) Send version message to start the handshake
        version_payload = build_version_payload(local_ip, local_port)
        version_msg = make_message("version", version_payload)
        sock.sendall(version_msg)
        print("Sent version message.")

        # 2) Wait for their version + verack
        got_verack = False
        got_their_version = False

        while not (got_verack and got_their_version):
            cmd, payload = read_message(sock)
            print(f"Received command: {cmd}")
            if cmd == "version":
                got_their_version = True
                # print_version_msg(payload)
            elif cmd == "verack":
                got_verack = True
            elif cmd == "ping":
                # Respond to keep the connection alive
                pong_msg = make_message("pong", payload)
                sock.sendall(pong_msg)
                print("Replied to ping.")
            else:
                # ignore other message types at this stage
                pass

        # 3) Send our verack to complete handshake
        verack_msg = make_message("verack", build_verack_payload())
        sock.sendall(verack_msg)
        print("Sent verack. Handshake complete.")

        # 4) Request headers starting from genesis using getheaders
        gh_payload = build_getheaders_payload([GENESIS_HASH_LE], b"\x00" * 32)
        gh_msg = make_message("getheaders", gh_payload)
        sock.sendall(gh_msg)
        print("Sent getheaders from genesis.")

        headers = []
        print("Waiting for headers...")

        # We expect one or more 'headers' messages in response; here we grab the first.
        while True:
            cmd, payload = read_message(sock)
            if cmd == "ping":
                sock.sendall(make_message("pong", payload))
                continue
            if cmd != "headers":
                # Ignore unrelated chatter
                continue

            # Parse headers message: first is count (CompactSize), then that many headers.
            count, offset = parse_compactsize(payload, 0)
            print(f"Received headers message with {count} headers.")

            for _ in range(count):
                if offset + 80 > len(payload):
                    break

                # Each header is 80 bytes, followed by a CompactSize tx_count (which we skip here).
                header_bytes = payload[offset:offset + 80]
                offset += 80

                # Skip tx_count varint; we only care about header bytes now.
                _, offset = parse_compactsize(payload, offset)
                headers.append(header_bytes)
            break

        # We need at least TARGET_HEIGHT headers after genesis (height 0).
        if len(headers) < TARGET_HEIGHT:
            print(f"Only got {len(headers)} headers, need at least {TARGET_HEIGHT}.")
            print("You may need to send another getheaders starting later in the chain.")
            return

        # header index 0 corresponds to block height 1 (the block after genesis)
        target_header_bytes = headers[TARGET_HEIGHT - 1]
        target_header = parse_block_header(target_header_bytes)

        # Compute the block hash from its header (double-SHA256)
        target_block_hash_le = double_sha256(target_header_bytes)
        target_block_hash_be = target_block_hash_le[::-1].hex()

        print(f"Target block height {TARGET_HEIGHT} hash = {target_block_hash_be}")
        print(f"Prev hash (from header) = {target_header['prev_hash']}")
        print(f"Merkle root (from header) = {target_header['merkle_root']}")

        # 5) Request full block via getdata
        gd_payload = build_getdata_for_block(target_block_hash_le)
        gd_msg = make_message("getdata", gd_payload)
        sock.sendall(gd_msg)
        print("Sent getdata for target block.")

        # 6) Wait for the corresponding 'block' message
        print("Waiting for block...")
        block_payload = None

        while True:
            cmd, payload = read_message(sock)
            if cmd == "ping":
                sock.sendall(make_message("pong", payload))
                continue
            if cmd == "block":
                block_payload = payload
                break
            # Ignore other messages here

        print("Received block payload.")

        # Parse the block (header + transactions)
        header, header_bytes, txs, txids_le = parse_block(block_payload)
        print(f"Block has {len(txs)} transactions.")

        # Verify Merkle root matches header (sanity check)
        computed_merkle_le = merkle_root_from_txids(txids_le)
        computed_merkle_be = computed_merkle_le[::-1].hex()
        print(f"Header Merkle root:   {header['merkle_root']}")
        print(f"Computed Merkle root: {computed_merkle_be}")
        merkle_ok = (header['merkle_root'] == computed_merkle_be)
        print(f"Merkle root matches header? {merkle_ok}")

        # Display the first few transactions (txid and basic info)
        print("\nFirst few transaction IDs (txid):")
        for i, tx in enumerate(txs[:5]):
            print(f"  tx[{i}] = {tx['txid_be']} (inputs={len(tx['vin'])}, outputs={len(tx['vout'])})")

        # ***************************************************************
        # EXTRA CREDIT: tweak one transaction output and recompute Merkle + block hash

        # For this early block there is only 1 tx, but this logic generalizes
        tx_to_mod = txs[-1]
        if not tx_to_mod["vout"]:
            print("Chosen transaction has no outputs, skipping modification.")
            return

        vout_to_mod = tx_to_mod["vout"][-1]
        script_abs_offset = vout_to_mod["script_abs_offset"]
        script_len = vout_to_mod["script_len"]

        print("\nModifying one transaction output script to simulate tampering...")
        print(f"  Original scriptPubKey (hex): {vout_to_mod['script_pubkey'].hex()}")

        # Make a mutable copy of the whole block payload so we can flip a byte in-place
        block_bytes_mut = bytearray(block_payload)

        # Flip the first byte of the chosen output script (simple deterministic change)
        if script_len > 0:
            block_bytes_mut[script_abs_offset] ^= 0x01
        else:
            print("Output script len is zero; nothing to flip.")

        # Re-parse the modified block to recompute txids and Merkle root
        _, _, txs_mod, txids_le_mod = parse_block(bytes(block_bytes_mut))
        computed_merkle_le_mod = merkle_root_from_txids(txids_le_mod)
        computed_merkle_be_mod = computed_merkle_le_mod[::-1].hex()

        # Build a modified header by changing only the Merkle root field
        new_header_bytes = bytearray(header_bytes)
        # In the on-the-wire header, Merkle root is bytes [36:68] (little-endian)
        new_header_bytes[36:68] = computed_merkle_le_mod

        # Compute original and modified block hashes
        old_block_hash_le = double_sha256(header_bytes)
        old_block_hash_be = old_block_hash_le[::-1].hex()
        new_block_hash_le = double_sha256(bytes(new_header_bytes))
        new_block_hash_be = new_block_hash_le[::-1].hex()

        # ***************************************************************
        # Final report

        print("\n=== MERKLE / BLOCK HASH REPORT ===")
        print(f"Original Merkle root (header):  {header['merkle_root']}")
        print(f"Recomputed Merkle root (orig):  {computed_merkle_be}")
        print(f"Recomputed Merkle root (mod):   {computed_merkle_be_mod}")
        print()
        print(f"Original block hash:            {old_block_hash_be}")
        print(f"Modified block hash:            {new_block_hash_be}")
        print()

        print("=== Why the modified block is rejected by the network ===")
        print("1. Every full node knows the correct block hash at height "
              f"{TARGET_HEIGHT} should be {target_block_hash_be}.")
        print("2. After we change one transaction output, the Merkle root changes,")
        print("   which changes the 80-byte header and therefore the block hash.")
        print("3. The new header hash almost certainly does not satisfy the PoW difficulty")
        print("   encoded in 'bits', so it fails proof-of-work validation.")
        print("4. The parent block still points to the original hash, so this modified block")
        print("   is not part of the valid longest chain known by the network.")
        print("5. As a result, honest peers will reject this tampered block.")

        print("\nSummary:")
        print(f"  Block height: {TARGET_HEIGHT}")
        print(f"  Original hash: {old_block_hash_be}")
        print(f"  Modified hash: {new_block_hash_be}")
        print("  Merkle root changed -> block header changed -> block is invalid.")
        print("\nDone.")


if __name__ == "__main__":
    main()
