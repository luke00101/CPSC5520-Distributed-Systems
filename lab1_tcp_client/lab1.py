# lab1.py
# CPSC 5520
# Luke McClure
# 10/2/2025

import socket
import sys
import pickle

# Constants
BUFFER_SIZE = 4096      # size of socket buffer
TIMEOUT = 1.5           # timeout for contacting group members (seconds)

"""Connect to GCD, send HOWDY, and return list of members."""
def connect_to_gcd(host, port):
    # Open a TCP socket to connect to the GCD
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as gcd_socket:
        # Establish connection to the given host and port
        gcd_socket.connect((host, port))

        # Send the initial greeting message "HOWDY" (pickled to bytes)
        gcd_socket.sendall(pickle.dumps("HOWDY"))

        # Wait for the GCD’s reply (expected: pickled list of dicts)
        response_data = gcd_socket.recv(BUFFER_SIZE)

    # Convert the received pickled byte stream back into a Python object
    return pickle.loads(response_data)


"""Connect to a group member, send BEGIN, and print response."""
def contact_member(member):
    member_host = member.get("host")
    member_port = member.get("port")
    print("HELLO", member)

    try:
        # Open a TCP socket to attempt connection with the group member
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as member_socket:
            # Limit how long we wait for the member to respond (1.5s)
            member_socket.settimeout(TIMEOUT)

            # Try to establish a connection to the given host/port
            member_socket.connect((member_host, member_port))

            # Send the "BEGIN" message (pickled) to initiate communication
            member_socket.sendall(pickle.dumps("BEGIN"))

            # Wait to receive the reply from the member (up to BUFFER_SIZE bytes)
            reply_data = member_socket.recv(BUFFER_SIZE)

            # Unpickle the reply into a Python object and print it
            response = pickle.loads(reply_data)
            print(response)

    # Handle the case where the socket times out (no response in TIMEOUT seconds)
    except socket.timeout:
        print(f"Timeout: {member}")

    # Handle any other error (connection refused, network issue, etc.)
    except Exception as e:
        print(f"Failed to connect: {member} {e}")


"""Main program"""
def main():
    # Check for proper input
    if len(sys.argv) != 3:
        print("Usage: python3 lab1.py HOST PORT")
        sys.exit(1)

    # Assign host and port per input
    gcd_host = sys.argv[1]
    gcd_port = int(sys.argv[2])

    # Call function that connects to server, and save data returned to list group_members, then print.
    group_members = connect_to_gcd(gcd_host, gcd_port)
    print("BEGIN", (gcd_host, gcd_port))

    # For each member in the list of data, call function contact_member
    for member in group_members:
        contact_member(member)

if __name__ == "__main__":
    main()
