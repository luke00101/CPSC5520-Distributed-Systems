#!/usr/bin/env python3
"""
Chord DHT Node - CS5520 Lab 4
Author: Luke McClure
chord_query.py

USAGE:
python3 chord_query.py PORT keyString

EXAMPLE:
python3 chord_query.py 34023 "00-00123452010"

ARGUMENTS:
PORT – real TCP port of any running Chord node
keyString – PlayerID + Year (column 1 + column 4 of CSV)

DESCRIPTION:
-Computes keyID = SHA-1(keyString) mod 2^M.
-Sends an RPC lookup request through the DHT.
-Prints the stored dictionary if found, otherwise prints None.
"""

import sys
import socket
import pickle
import hashlib

M = 5
NODES = 2 ** M
BASE_PORT = 60000
BUFFER = 4096

"""
Compute a SHA-1 hash for a string key and map it into the Chord ring.
Used to convert the combined playerID+year into a key ID.
"""
def chord_hash_key(s):
    h = hashlib.sha1(s.encode()).digest()
    return int.from_bytes(h, "big") % NODES

"""
Compute the Chord node ID for a given TCP port.
Hashes 'localhost:PORT' and reduces it into the ring size.
"""
def chord_hash_node(port):
    raw = f"localhost:{port}"
    h = hashlib.sha1(raw.encode()).digest()
    return int.from_bytes(h, "big") % NODES

"""
Return the network address tuple for a given Chord node ID.
Uses the BASE_PORT + node_id addressing rule from the assignment.
"""
def addr_for(node_id):
    return ("localhost", BASE_PORT + node_id)

"""
Send an RPC request to the target node and return its response.
Sends (method, a1, a2) and returns None if the call fails.
"""
def rpc(node_id, method, a1=None, a2=None):
    addr = addr_for(node_id)
    try:
        with socket.socket() as s:
            s.connect(addr)
            s.sendall(pickle.dumps((method, a1, a2)))
            return pickle.loads(s.recv(BUFFER))
    except:
        return None

"""
Perform a lookup in a running Chord DHT.
Computes the key ID from the provided key string and prints the result.
"""
def main():
    print("""
    FILES:
    chord_node.py
    chord_populate.py
    chord_query.py
    
    USAGE:
    python3 chord_query.py PORT keyString
    
    EXAMPLE:
    python3 chord_query.py 34023 "00-00123452010"    
        
    ARGUMENTS:
    PORT – real TCP port of any running Chord node
    keyString – PlayerID + Year (column 1 + column 4 of CSV)
    
    DESCRIPTION:
    -Computes keyID = SHA-1(keyString) mod 2^M.
    -Sends an RPC lookup request through the DHT.
    -Prints the stored dictionary if found, otherwise prints None.
    """)

    port = int(sys.argv[1])
    key_str = sys.argv[2]

    known_id = chord_hash_node(port)
    key_id = chord_hash_key(key_str)

    res = rpc(known_id, "lookup", key_id)
    if res is None:
        print(f"No value found for key {key_str}")
    else:
        print("Found:")
        print(res)

if __name__ == "__main__":
    main()
