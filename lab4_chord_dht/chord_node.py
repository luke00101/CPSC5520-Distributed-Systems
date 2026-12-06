#!/usr/bin/env python3
"""
Chord DHT Node - CS5520 Lab 4
Author: Luke McClure
chord_node.py

USAGE:
python3 chord_node.py PORT [BuddyPORT]

EXAMPLES:
python3 chord_node.py 34023
python3 chord_node.py 31488 34023
python3 chord_node.py 7898 31488

ARGUMENTS:
PORT – the REAL TCP port this node listens on
BuddyPORT – optional; the real TCP port of an already-running Chord node

DESCRIPTION:
-This program starts a Chord DHT node.
-If only PORT is given, a new Chord ring is started.
-If BuddyPORT is given, this node joins the existing ring using that node.
-Node IDs are SHA-1("localhost:PORT") mod 2^M.
-This implementation uses the allowed “Base Port + Offset” addressing:
lookup(nodeID) = ("localhost", 60000 + nodeID)
-A periodic log prints: <nodeID: [finger entries] successor> every 10 seconds.
"""

import sys
import socket
import threading
import pickle
import hashlib
import time

# ---------------------
# CONFIGURATION CONSTANTS
# ---------------------
M = 5
NODES = 2 ** M
BASE_PORT = 60000          # All nodes: listen on BASE_PORT + nodeID
BUFFER = 4096
BACKLOG = 50


# ---------------------
# HASHING HELPER
# ---------------------
"""
Compute a Chord ring ID from a host and port.
Uses SHA-1 and reduces it modulo the ring size.
Returns an integer ID in [0, NODES).
"""
def chord_hash(host, port):
    raw = f"{host}:{port}"  # make a unique-ish string
    h = hashlib.sha1(raw.encode()).digest()
    return int.from_bytes(h, "big") % NODES # mod ring size

"""
Return the network address for a given Chord node ID.
Uses BASE_PORT + node_id addressing as required by the lab.
"""
def node_address(node_id):
    """Base port + offset addressing."""
    return ("localhost", BASE_PORT + node_id)


# ---------------------
# RANGE CLASS
# ---------------------
"""
Create a modular interval [start, end) on the ring.
Handles wrap-around cases by splitting into two ranges if needed.
"""
class ModRange:
    """Represents interval [start,end) modulo the ring."""
    def __init__(self, start, end, mod):
        self.start = start % mod
        self.end = end % mod
        self.mod = mod
        if self.start < self.end:
            self.intervals = (range(self.start, self.end),)
        elif self.start == self.end:
            self.intervals = (range(0, mod),)  # full wrap... basically whole ring
        else:
            # wrap-around interval
            self.intervals = (range(self.start, mod), range(0, self.end))

    """
    Return True if the given value lies inside this modular interval.
    Checks against one or two internal sub-ranges depending on wrap-around.
    """
    def __contains__(self, value):
        for r in self.intervals:
            if value in r:
                return True
        return False


# ---------------------
# FINGER ENTRY
# ---------------------
class FingerEntry:
    """
    Initialize a finger table entry for node_id at position k.
    Computes its start and interval boundaries and prepares the target field.
    """
    def __init__(self, node_id, k):
        # start = n + 2^(k-1), next = n + 2^k
        self.start = (node_id + 2**(k-1)) % NODES
        self.next = (node_id + 2**k) % NODES
        self.interval = ModRange(self.start, self.next, NODES)
        self.node = None    # actual Chord node that this finger points to


# ---------------------
# CHORD NODE
# ---------------------
class ChordNode:
    """
    Initialize a Chord node with a real TCP port.
    Starts the RPC listener and periodic logger threads.
    Sets up finger table entries and computes the node ID.
    """
    def __init__(self, real_port):
        self.host = "localhost"
        self.real_port = real_port
        self.node_id = chord_hash("localhost", real_port)  # hashed ID
        self.listen_addr = node_address(self.node_id)

        print(f"[Startup] RealPort={real_port}, ChordID={self.node_id}, Listen={self.listen_addr}")

        self.predecessor = None
        # finger[0] unused so finger[1] lines up w/ textbook notation
        self.finger = [None] + [FingerEntry(self.node_id, k) for k in range(1, M+1)]
        self.keys = {}   # Stored key/value pairs

        # start passive listener thread
        threading.Thread(target=self.listener, daemon=True).start()

        # periodic printer thread
        threading.Thread(target=self.periodic_log, daemon=True).start()

    def handover_keys(self, new_node_id):
        """
        Return keys that now belong to the joining node.
        Removes them from this node's local storage.
        """
        taken = {}
        for k in list(self.keys.keys()):
            if k in ModRange(self.predecessor + 1, new_node_id + 1, NODES):
                taken[k] = self.keys.pop(k)
        return taken

    # -------------
    # RPC SERVER
    # -------------
    """
    Main server loop for RPC handling.
    Accepts incoming socket connections and spawns handler threads.
    """
    def listener(self):
        s = socket.socket()
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1) # helps avoid "addr in use"
        s.bind(self.listen_addr)
        s.listen(BACKLOG)
        print(f"[Node {self.node_id}] Listening...")

        while True:
            conn, _ = s.accept()
            # each incoming RPC gets its own thread (tiny bit heavy but fine for lab)
            threading.Thread(target=self.handle_rpc, args=(conn,), daemon=True).start()

    """
    Dispatch an incoming RPC request to the target method.
    Unpacks the call, executes the method, and returns the result.
    """
    def handle_rpc(self, conn):
        try:
            # unpack the rpc call
            proc, a1, a2 = pickle.loads(conn.recv(BUFFER))

            # call method if it exists
            if hasattr(self, proc):
                method = getattr(self, proc)
                if a1 is None and a2 is None:
                    result = method()
                elif a2 is None:
                    result = method(a1)
                else:
                    result = method(a1, a2)
            else:
                result = None

            conn.sendall(pickle.dumps(result)) # send back the reply

        except Exception:
            conn.sendall(pickle.dumps(None))
        finally:
            conn.close()

    """
    Print status info every 10 seconds.
    Shows node ID, finger table targets, and current successor.
    """
    def periodic_log(self):
        """Prints the node ID, finger table, and successor every 10 seconds."""
        while True:
            time.sleep(10) # slow periodic log

            # Collect finger targets
            fingers = [self.finger[k].node for k in range(1, M + 1)]
            succ = self.get_successor()

            print(f"<{self.node_id}: {fingers} {succ}>")

    # -------------
    # RPC CLIENT
    # -------------
    """
    Send an RPC request to another node and return its response.
    Handles connection setup, send/recv, and error fallback to None.
    """

    def rpc(self, node_id, method, a1=None, a2=None):
        addr = node_address(node_id)
        try:
            # debug: outgoing call
            print(f"[Node {self.node_id}] RPC -> {node_id}.{method}({a1}, {a2}) at {addr}")
            with socket.socket() as s:
                s.connect(addr)
                s.sendall(pickle.dumps((method, a1, a2)))
                resp = pickle.loads(s.recv(BUFFER))
                # debug: incoming response
                print(f"[Node {self.node_id}] RPC <- {node_id}.{method} => {resp}")
                return resp
        except Exception as e:
            print(f"[Node {self.node_id}] RPC ERROR to {node_id}.{method}: {e}")
            return None

    # ======================
    # CHORD LOOKUP FUNCTIONS
    # ======================
    """
    Return this node’s successor, stored in finger[1].
    """
    def get_successor(self):
        return self.finger[1].node  # finger[1] is the successor

    """
    Return this node’s predecessor value.
    """
    def get_predecessor(self):
        return self.predecessor

    """
    Set this node’s predecessor to the given node ID.
    Returns simple confirmation.
    """
    def set_predecessor(self, nid):
        self.predecessor = nid
        return "OK"

    """
    Find the successor responsible for the given key ID.
    Uses the standard Chord rule: successor = succ(pred(key)).
    """
    def find_successor(self, key_id):
        pred = self.find_predecessor(key_id)
        return self.rpc(pred, "get_successor") # ask pred for its succ

    """
    Locate the predecessor node of the given key ID.
    Walks forward using closest_preceding_finger until interval matches.
    """
    def find_predecessor(self, key_id):
        nid = self.node_id
        succ = self.get_successor()
        while key_id not in ModRange(nid+1, succ+1, NODES):
            # ask current node for closest finger
            nid = self.rpc(nid, "closest_preceding_finger", key_id)
            succ = self.rpc(nid, "get_successor")
        return nid

    """
    Return a finger entry that precedes the given key ID.
    Searches fingers from highest to lowest and returns self if none match.
    """
    def closest_preceding_finger(self, key_id):
        for i in range(M, 0, -1):
            f = self.finger[i].node
            if f is not None and f in ModRange(self.node_id+1, key_id, NODES):
                return f
        return self.node_id

    # ======================
    # JOIN PROCEDURES
    # ======================
    """
    Join an existing Chord ring using the specified buddy’s port.
    Initializes the finger table and updates other nodes accordingly.
    """
    def join_network(self, buddy_port):
        buddy_id = chord_hash("localhost", buddy_port)
        self.init_finger_table(buddy_id) # initialize using buddy
        self.update_others() # notify ring

    """
    Initialize this node’s finger table using a known existing node.
    Sets successor, predecessor, and fills finger entries.
    """
    def init_finger_table(self, buddy_id):
        # find successor for first finger
        self.finger[1].node = self.rpc(buddy_id, "find_successor", self.finger[1].start)

        # set predecessor
        self.predecessor = self.rpc(self.finger[1].node, "get_predecessor")
        self.rpc(self.finger[1].node, "set_predecessor", self.node_id)

        #extra credit migration
        migrated = self.rpc(self.finger[1].node, "handover_keys", self.node_id)
        if migrated:
            for k, v in migrated.items():
                self.keys[k] = v

        # fill the rest of finger table
        for i in range(1, M):
            if self.finger[i+1].start in ModRange(
                    self.node_id,
                    self.finger[i].node,
                    NODES):
                self.finger[i+1].node = self.finger[i].node
            else:
                self.finger[i+1].node = self.rpc(buddy_id, "find_successor", self.finger[i+1].start)

    """
    Inform other nodes that this node has joined the ring.
    Updates the appropriate finger entries in other nodes.
    """
    def update_others(self):
        for i in range(1, M+1):
            # find pred that should point to me
            p = self.find_predecessor((self.node_id - 2**(i-1) + 1) % NODES)
            self.rpc(p, "update_finger_table", self.node_id, i)

    """
    Update the i-th finger entry if the joining node fits its interval.
    Propagates the update to predecessors if needed.
    """
    def update_finger_table(self, s, i):
        cur = self.finger[i].node
        if cur is None:
            cur = self.node_id

        # if s is inside interval, update finger
        if s in ModRange(self.finger[i].start, cur, NODES):
            self.finger[i].node = s
            p = self.predecessor
            if p is not None and p != self.node_id:
                # recursively update predecessor (classic chord behavior)
                self.rpc(p, "update_finger_table", s, i)
        return "OK"

    # ======================
    # KEY OPERATIONS
    # ======================
    """
    Store a (key_id, value) pair in the DHT.
    Forwards to the responsible successor if this node isn’t the owner.
    """
    def store(self, key_id, value):
        targ = self.find_successor(key_id)
        if targ == self.node_id:
            # store locally
            self.keys[key_id] = value
            return f"stored_local:{self.node_id}"
        return self.rpc(targ, "store", key_id, value)

    """
    Look up the value associated with key_id in the DHT.
    Forwards to the responsible successor if not local.
    """
    def lookup(self, key_id):
        targ = self.find_successor(key_id)
        if targ == self.node_id:
            return self.keys.get(key_id, None) # none if miss
        return self.rpc(targ, "lookup", key_id)

    # -------------------------
    # PRINTING FOR DEBUGGING
    # -------------------------
    """
    Return a formatted multi-line string showing node state.
    Includes predecessor, successor, and all finger entries.
    """
    def __repr__(self):
        out = [f"Node {self.node_id}"]
        out.append(f"  predecessor = {self.predecessor}")
        out.append(f"  successor   = {self.get_successor()}")
        for i in range(1, M+1):
            out.append(f"  finger[{i}]: start={self.finger[i].start} node={self.finger[i].node}")
        return "\n".join(out)


# ---------------------
# MAIN DRIVER
# ---------------------
"""
Entry point for launching a Chord node.
Parses arguments, creates node, and joins or boots the ring.
"""
def main():
    if len(sys.argv) not in (2, 3):
        print("""
        FILES:
        chord_node.py – runs a Chord node
        chord_populate.py – populates the DHT with key/value pairs
        chord_query.py – queries the DHT for a key
        
        USAGE:
        python3 chord_node.py PORT [BuddyPORT]
        
        EXAMPLES:
        python3 chord_node.py 34023
        python3 chord_node.py 31488 34023
        python3 chord_node.py 7898 31488
        
        ARGUMENTS:
        PORT – the REAL TCP port this node listens on
        BuddyPORT – optional; the real TCP port of an already-running Chord node
        
        DESCRIPTION:
        -This program starts a Chord DHT node.
        -If only PORT is given, a new Chord ring is started.
        -If BuddyPORT is given, this node joins the existing ring using that node.
        -Node IDs are SHA-1("localhost:PORT") mod 2^M.
        -This implementation uses the allowed “Base Port + Offset” addressing:
        lookup(nodeID) = ("localhost", 60000 + nodeID)
        -A periodic log prints: <nodeID: [finger entries] successor> every 10 seconds.
        """)
        sys.exit(1)

    my_port = int(sys.argv[1])
    buddy_port = int(sys.argv[2]) if len(sys.argv) == 3 else None

    node = ChordNode(my_port)
    time.sleep(0.2) # small delay so listener thread starts

    if buddy_port is None:
        print(f"[Node {node.node_id}] Starting a new Chord ring.")
        node.predecessor = None

        # For a single-node ring, every finger points to ourselves
        for i in range(1, M + 1):
            node.finger[i].node = node.node_id
    else:
        print(f"[Node {node.node_id}] Joining via {buddy_port}")
        node.join_network(buddy_port)
        print(node)

    while True:
        time.sleep(1)


if __name__ == "__main__":
    main()
