#!/usr/bin/env python3
"""
Chord DHT Node - CS5520 Lab 4
Author: Luke McClure
chord_populate.py

USAGE:
python3 chord_populate.py PORT datafile.csv

EXAMPLE:
python3 chord_populate.py 34023 Career_Stats_Passing.csv

ARGUMENTS:
PORT – real TCP port of any running Chord node
datafile.csv – CSV file with NFL passing data (first column = playerid, fourth = year)

DESCRIPTION:
-Reads the CSV row by row.
-Computes the key = SHA-1(playerid + year) mod 2^M.
-Stores each row as a dictionary in the DHT using an RPC "store" call.
-If multiple rows hash to the same key, the last row wins (per assignment).

"""

import sys
import csv
import pickle
import socket
import hashlib

M = 5
NODES = 2 ** M
BASE_PORT = 60000
BUFFER = 4096

"""
Compute a SHA-1 hash for a string key and reduce it into the Chord ring.
Used to map playerid+year into a key_id in [0, NODES).
"""
def chord_hash_key(s):
    h = hashlib.sha1(s.encode()).digest()
    return int.from_bytes(h, "big") % NODES

"""
Compute the Chord node ID for a given TCP port.
Hashes the string 'localhost:PORT' and maps it into the ring.
"""
def chord_hash_node(port):
    raw = f"localhost:{port}"
    h = hashlib.sha1(raw.encode()).digest()
    return int.from_bytes(h, "big") % NODES

"""
Return the network address for the given node ID.
Uses BASE_PORT + node_id according to the assignment's addressing rule.
"""
def addr_for(node_id):
    return ("localhost", BASE_PORT + node_id)

"""
Send a simple RPC request to the specified node ID.
Sends (method, a1, a2) and returns the response or None on failure.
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
Populate a running Chord DHT using data from the CSV file.
Computes a key for each row and stores it using the node's 'store' RPC.
"""
def main():
    print("""
    FILES:
    chord_node.py
    chord_populate.py
    chord_query.py
    
    USAGE:
    python3 chord_populate.py PORT datafile.csv
    
    EXAMPLE:
    python3 chord_populate.py 34023 Career_Stats_Passing.csv 
    
    ARGUMENTS:
    PORT – real TCP port of any running Chord node
    datafile.csv – CSV file with NFL passing data (first column = playerid, fourth = year)
    
    DESCRIPTION:
    -Reads the CSV row by row.
    -Computes the key = SHA-1(playerid + year) mod 2^M.
    -Stores each row as a dictionary in the DHT using an RPC "store" call.
    -If multiple rows hash to the same key, the last row wins (per assignment).
    """)

    port = int(sys.argv[1])
    filename = sys.argv[2]

    known_id = chord_hash_node(port)

    with open(filename) as f:
        r = csv.reader(f)
        for idx, row in enumerate(r):
            if len(row) < 4:
                continue

            playerid = row[0].strip()
            year = row[3].strip()
            key = playerid + year
            key_id = chord_hash_key(key)

            value = {
                "playerid": playerid,
                "year": year,
                "cols": row[1:]
            }

            res = rpc(known_id, "store", key_id, value)
            print(f"Row {idx} -> key {key_id} => {res}")

if __name__ == "__main__":
    main()
