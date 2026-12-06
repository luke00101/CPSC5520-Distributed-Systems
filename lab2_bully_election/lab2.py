"""
Name:       Luke McClure
Filename:   lab2.py
Course:     CPSC5520 Distributed Systems, Seattle University
Date:       10/12/2025
Description:
    Implementation of a Bully algorithm node server for distributed leader
    election. Each node runs as a threaded TCP server that communicates with
    a Group Coordination Daemon (GCD) and other peers to handle elections,
    socket communication and the leader state.

    Extra Credit included for PROBE message, which is occasionally sent to
    the leader on a background thread to test health, and Feigning Failures,
    which is simulating a reoccurring failure of a node and force new election.
"""
import threading
import socket
import socketserver
import pickle
import sys
import random
import logging
import time


class Lab2TCPServer(socketserver.ThreadingTCPServer):
    """
    A threaded TCP server that represents a node in a distributed Bully algorithm.

    Attributes:
        gcd_host (str): Hostname of the Group Coordination Daemon.
        gcd_port (int): Port number of the GCD.
        process_id (tuple): Unique node identifier (days_to_birthday, su_id).
        in_election (bool): Whether this node is currently running an election.
        current_leader (tuple | None): ID of the current leader, or None.
        leader_address (tuple | None): Address of the current leader.
        members (dict): Known members mapping {id: (host, port)}.
        lock (threading.Lock): Protect shared state.
    """

    allow_reuse_address = True

    def __init__(self, server_address, RequestHandlerClass, gcd_host, gcd_port, process_id):
        # Initialize server as before and set up state variables.
        super().__init__(server_address, RequestHandlerClass)
        self.gcd_host = gcd_host
        self.gcd_port = gcd_port
        self.process_id = process_id
        self.in_election = False
        self.current_leader = None
        self.leader_address = None
        self.members = {}
        self.lock = threading.Lock()

    def connect_to_gcd(self):
        """
        Register with the Group Coordination Daemon (GCD) and retrieve an updated
        member list. The GCD is expected to return a dict mapping process IDs to
        (host, port) addresses.
        """
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(5)
                s.connect((self.gcd_host, self.gcd_port))
                logging.info(f"Connecting to GCD at {self.gcd_host}:{self.gcd_port}")
                # Send BEGIN with our identity and server address so GCD can track us
                s.sendall(pickle.dumps(('BEGIN', (self.process_id, self.server_address))))
                response = pickle.loads(s.recv(4096))

            if isinstance(response, dict):
                with self.lock:
                    self.members = response
                logging.info(f"Members received from GCD: {self.members}")
            else:
                logging.info(f"Unexpected response from GCD: {response}")
        except Exception as e:
            logging.error(f"Failed to connect to GCD: {e}")

    def start_election(self):
        """
        Start a Bully-style election:

        - Send 'ELECT' to every node with a higher ID.
        - For each connection, keep that socket open and wait for an immediate
          'GOT_IT' response on the same socket (this is reliable: replies
          travel back on the same TCP connection).
        - If any higher node replies, wait for an I_AM_LEADER announcement.
        - If no higher nodes respond, declare self leader.
        """
        with self.lock:
            if self.in_election:
                logging.info("Election is already in progress; returning.")
                return
            self.in_election = True

        logging.info(f"Node {self.process_id} is initiating an election...")

        # Ensure we have the latest membership info
        self.connect_to_gcd()

        # Build list of higher-ID members
        with self.lock:
            higher = {ident: addr for ident, addr in self.members.items() if ident > self.process_id}

        # If there are no higher members, we can become leader immediately
        if not higher:
            logging.info(f"Node {self.process_id} found no higher nodes. Declaring self leader.")
            # Reset election flag inside declare_leader
            self.declare_leader()
            return

        logging.info(f"Node {self.process_id} found higher nodes: {list(higher.keys())}")

        # Track whether any higher node responded with GOT_IT
        got_any_got_it = False

        # For each higher node, open a connection, send ELECT, and wait on that socket
        for ident, addr in higher.items():
            try:
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                s.settimeout(5)  # wait up to 5 seconds for the reply over this connection
                s.connect(addr)
                # Send message format: ('ELECT', sender_id, members_dict)
                s.sendall(pickle.dumps(('ELECT', self.process_id, self.members)))
                logging.info(f"Sent ELECT message to higher node {ident} at {addr}; waiting for GOT_IT on the same socket")

                # Try to receive an immediate response on the same socket
                try:
                    data_bytes = s.recv(4096)
                    if not data_bytes:
                        logging.info(f"No response bytes received from {ident}")
                    else:
                        reply = pickle.loads(data_bytes)
                        # Accept 'GOT_IT' as acknowledgement
                        if isinstance(reply, tuple) and reply and reply[0] in ('GOT_IT'):
                            logging.info(f"Received {reply[0]} from {ident} at {addr}")
                            got_any_got_it = True
                            # We can stop waiting for more GOT_ITs because at least one higher node exists
                            # Close this socket and break out to wait for the leader announcement
                            s.close()
                            break
                        else:
                            logging.info(f"Unexpected reply from {ident}: {reply}")
                except socket.timeout:
                    logging.info(f"Timed out waiting for GOT_IT from {ident}")
                except Exception as e:
                    logging.warning(f"Error receiving GOT_IT from {ident}: {e}")
                finally:
                    try:
                        s.close()
                    except Exception:
                        pass

            except Exception as e:
                logging.warning(f"Failed to contact higher node {ident} at {addr}: {e}")

        # If any higher node replied, we should wait for the declared leader
        if got_any_got_it:
            logging.info("At least one higher node is alive. Waiting for I_AM_LEADER message.")
            # Wait for leader announcement (other node should declare itself)
            self.wait_for_leader()
        else:
            # No higher nodes responded: declare self leader
            logging.info("No higher nodes responded to ELECT. Declaring self leader.")
            self.declare_leader()

    def handle_got_it(self):
        """
        Wait for a GOT_IT event.
        This function is not used by the revised start_election, but is kept for completeness.
        """
        timeout = 5
        self.received_got_it_event = threading.Event()

        logging.info("Waiting for GOT_IT message or timeout...")
        if self.received_got_it_event.wait(timeout):
            logging.info("Received GOT_IT message - Waiting for I_AM_LEADER.")
            self.wait_for_leader()
        else:
            logging.info("No GOT_IT received - Declaring self leader.")
            self.declare_leader()

    def handle_got_it_received(self):
        """
        Called when a GOT_IT message is observed by route_request (if that path is used).
        Sets the internal event if present. Kept for backward compatibility with other
        response patterns.
        """
        if hasattr(self, 'received_got_it_event'):
            self.received_got_it_event.set()
            logging.info("GOT_IT received, event flag set.")
        else:
            logging.info("GOT_IT received without event flag initialized.")

    def handle_election(self, sender_id, client_socket, sender_address, sender_members):
        """
        Respond to an 'ELECT' message from another node.

        Use the existing client_socket to reply (no new outgoing connect).
        Then decide whether to start a new election only if this node's ID is higher.
        """
        logging.info(f"Received ELECT from {sender_id} at {sender_address}")

        # Merge membership info in a thread-safe way
        with self.lock:
            self.members.update(sender_members)

        # Send GOT_IT back on the same connection so the initiator receives it reliably
        try:
            client_socket.sendall(pickle.dumps(('GOT_IT', None)))
            logging.info(f"Node {self.process_id} sent GOT_IT to {sender_id} via existing socket")
        except Exception as e:
            logging.error(f"Node {self.process_id} failed to send GOT_IT to {sender_id}: {e}")

        # If this node has a higher ID than the sender, it should initiate its own election.
        # If it is lower, it should not start an election (it defers).
        if self.process_id > sender_id:
            # Small pause to let the sender finish handling the reply; avoids immediate conflicts.
            time.sleep(random.uniform(0.1, 0.5))
            logging.info(f"Node {self.process_id} has higher ID than {sender_id}; starting a new election.")
            self.start_election()
        else:
            logging.info(f"Node {self.process_id} is lower or equal to {sender_id}; not starting election.")

    def declare_leader(self):
        """
        Declare this node as the leader and notify all other members.

        After this call, self.current_leader and self.leader_address are set and
        self.in_election is false.
        """
        with self.lock:
            self.current_leader = self.process_id
            self.leader_address = self.server_address
            self.in_election = False

        logging.info(f"Node {self.process_id} has declared itself the leader!")

        # Notify every known member of the new leader. Use their stored addresses.
        for ident, addr in list(self.members.items()):
            if ident == self.process_id:
                continue
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                    s.settimeout(5)
                    s.connect(addr)
                    # Format: ('I_AM_LEADER', leader_id, leader_address)
                    s.sendall(pickle.dumps(('I_AM_LEADER', self.process_id, self.server_address)))
                logging.info(f"Notified node {ident} at {addr} that {self.process_id} is the new leader.")
            except Exception as e:
                logging.warning(f"Failed to notify node {ident}: {e}")

    def handle_leader(self, new_leader_id, new_leader_address):
        """
        Handle an incoming I_AM_LEADER message and record the leader.
        """
        with self.lock:
            self.current_leader = new_leader_id
            self.leader_address = new_leader_address
            self.in_election = False
        logging.info(f"Updated leader to {new_leader_id} at {new_leader_address}")

        # If a wait_for_leader() call is blocking on a Event, wake it.
        if hasattr(self, 'received_leader_msg'):
            self.received_leader_msg.set()

    def wait_for_leader(self):
        """
        Wait for an I_AM_LEADER announcement. If none is received within timeout,
        restart the election process.
        """
        timeout = 15
        self.received_leader_msg = threading.Event()

        logging.info("Waiting for I_AM_LEADER message...")
        if not self.received_leader_msg.wait(timeout):
            logging.info("No I_AM_LEADER received. Restarting election.")
            with self.lock:
                self.in_election = False
            # Small delay to reduce immediate collisions when restarting
            time.sleep(random.uniform(0.1, 0.5))
            self.start_election()

    def start_probe(self):
        """
        Launch the background probe thread that periodically checks leader.
        """
        thread = threading.Thread(target=self.probe_leader, daemon=True)
        thread.start()
        self.probe_thread = thread

    def probe_leader(self):
        """
        Periodically send 'PROBE' messages to the current leader. If the leader
        does not respond, re-register with the GCD and start a new election.
        """
        while True:
            time.sleep(random.uniform(0.5, 3.0))
            with self.lock:
                if self.current_leader == self.process_id or not self.leader_address:
                    continue
                leader_id, leader_address = self.current_leader, self.leader_address
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                    s.settimeout(5)
                    s.connect(leader_address)
                    s.sendall(pickle.dumps(('PROBE',)))
                    # Expect GOT_IT back (string here for probe handler)
                    resp = pickle.loads(s.recv(4096))
                    if resp == 'GOT_IT':
                        logging.info(f"Leader {leader_id} responded to probe.")
                    else:
                        raise Exception("Unexpected probe response.")
            except Exception:
                logging.warning(f"Leader {leader_id} unresponsive - Starting election.")
                # Re-register to update member list, then try election
                self.connect_to_gcd()
                time.sleep(random.uniform(0.1, 0.3))
                self.start_election()

    def handle_probe(self):
        """
        Respond to a PROBE message; return the simple acknowledgment.
        """
        logging.info("Probe received from member.")
        return 'GOT_IT'

    def route_request(self, message, client_socket, client_address):
        """
        Route incoming messages to the appropriate handler.

        For messages where an immediate reply is expected (e.g., ELECT, PROBE),
        use the provided client_socket to send the reply back on the same TCP connection.
        """
        if getattr(self, "ignore_messages", False):
            logging.info("Feigning failure - ignoring message.")
            return None

        message_name = message[0]
        message_data = message[1] if len(message) > 1 else None

        if message_name == 'ELECT':
            # Incoming election: message format ('ELECT', sender_id, members_dict)
            sender_identity = message_data
            # Use the active socket (client_socket) to reply so the originator receives the reply on the same connection
            self.handle_election(sender_identity, client_socket, client_address, message[2])
            return None
        elif message_name == 'I_AM_LEADER':
            # Format: ('I_AM_LEADER', leader_id, leader_address)
            new_leader_identity = message_data
            new_leader_address = message[2]
            self.handle_leader(new_leader_identity, new_leader_address)
            return None
        elif message_name == 'GOT_IT':
            # Some implementations might deliver GOT_IT as a new incoming connection
            # rather than over the same socket; support that by setting the event.
            self.handle_got_it_received()
            return None
        elif message_name == 'PROBE':
            # Return a response for PROBE; the request handler will send this back
            response = self.handle_probe()
            return response
        else:
            logging.info(f"Unknown message type: {message_name}")
            return None

    def start_feigning_failures(self):
        """
        Start a background thread that simulates periodic failures for extra credit.
        """
        thread = threading.Thread(target=self._feign_failure_cycle, daemon=True)
        thread.start()
        self.failure_thread = thread

    def _feign_failure_cycle(self):
        """
        Periodically simulate node failure by ignoring messages for a short span,
        then recover and re-register with the GCD and trigger an election.
        """
        while True:
            time.sleep(random.uniform(0, 10))
            logging.info("Simulating node failure...")
            self.ignore_messages = True
            time.sleep(random.uniform(1, 4))
            logging.info("Recovering from failure.")
            self.ignore_messages = False
            self.connect_to_gcd()
            time.sleep(random.uniform(0.1, 0.3))
            self.start_election()


class Lab2TCPRequestHandler(socketserver.BaseRequestHandler):
    """
    Handles individual incoming TCP connections for the Lab2TCPServer.

    The BaseRequestHandler will call handle() for every client connection. We
    read a single message, dispatch it to route_request(), and if a response is
    returned (e.g., PROBE), we send it back to the requester on the same socket.
    """

    def handle(self):
        try:
            data = self.request.recv(4096)
            message = pickle.loads(data)
            logging.info(f"Received {message[0]} message from {self.client_address}")
            response = self.server.route_request(message, self.request, self.client_address)

            # If route_request returned a response (e.g., PROBE), send it on the same socket
            if response is not None:
                self.request.sendall(pickle.dumps(response))
        except Exception as e:
            logging.error(f"Error handling message from {self.client_address}: {e}")


if __name__ == "__main__":
    # Basic logging configuration for readable console output during grading
    logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(threadName)s] %(message)s')

    if len(sys.argv) < 5:
        print("Usage: python3 lab2.py GCDHOST GCDPORT SUID NUMDAYS")
        sys.exit(1)

    gcd_host, gcd_port = sys.argv[1], int(sys.argv[2])
    su_id, days_to_birthday = int(sys.argv[3]), int(sys.argv[4])
    process_id = (days_to_birthday, su_id)

    # Create and start the threaded TCP server
    server = Lab2TCPServer(('localhost', 0), Lab2TCPRequestHandler, gcd_host, gcd_port, process_id)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    logging.info(f"Server started at {server.server_address} with ID {process_id}")
    time.sleep(1)  # Give listener time to bind

    # Register with GCD once before starting election to populate members
    server.connect_to_gcd()

    # Small start delay
    time.sleep(random.uniform(0.5, 1.5))
    server.start_election()

    # Start background tasks: probing the leader and simulating failures (extra credit)
    server.start_probe()
    server.start_feigning_failures()

    try:
        while True:
            time.sleep(random.uniform(1, 5))
    except KeyboardInterrupt:
        logging.info("Shutting down server...")
        server.shutdown()
        server.server_close()

