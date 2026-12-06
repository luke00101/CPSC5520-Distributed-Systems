"""
Author:    Luke McClure
Course:    SeattleU CPSC5520 Distributed System
Filename:  lab3.py
Purpose:   Detect arbitrage opportunities in the forex market by subscribing to a forex price feed,
           building a currency graph, and identifying negative cycles using the Bellman-Ford algorithm.
Input:     Command-line argument specifying the publisher's port number.
Output:    Printed exchange rates received from the publisher, USD arbitrage opportunities when detected,
           and the profit from executing the arbitrage sequence.
"""

import socket
import fxp_bytes_subscriber
from datetime import datetime, timedelta, timezone
import math
import time
from bellman_ford import BellmanFord
import sys

# Quotes older than 1.5 seconds are considered expired
QUOTE_EXPIRY = timedelta(seconds=1.5)

class ForexSubscriber:
    """
    ForexSubscriber class encapsulates the functionality of subscribing to a forex price feed,
    processing received exchange rate quotes, building a currency graph, and detecting arbitrage
    opportunities using the Bellman-Ford algorithm.
    """

    def __init__(self, publisher_port):
        """
        Initialize the ForexSubscriber.

        Parameters:
            publisher_port (int): The port number of the forex price feed publisher.
        """

        self.publisher_port = publisher_port
        self.REQUEST_ADDRESS = ('localhost', self.publisher_port)

        # Create UDP socket to receive messages from the publisher
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(('localhost', 0))  # Bind to any available local port
        self.sock.settimeout(10)          # Timeout for waiting on messages
        self.local_address = self.sock.getsockname()

        # Dictionaries to track quotes and their timestamps
        self.quotes_dict = {}
        self.latest_timestamps = {}

        # Record last message time to handle subscription timeout
        self.last_message_time = datetime.now(timezone.utc)

    def send_subscribe(self):
        """
        Send a subscription request to the forex price feed publisher.
        """
        data = fxp_bytes_subscriber.serialize_address(self.local_address)
        request_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        request_socket.sendto(data, self.REQUEST_ADDRESS)
        request_socket.close()
        print(f"Subscribed to Forex Publisher with local address {self.local_address}")
        print("Subscriber running... waiting for messages.")

    def receive_messages(self):
        """
        Receive exchange rate quotes from the publisher.

        Returns:
            list of quote dictionaries, or [] if none received before timeout.
        """
        try:
            message, addr = self.sock.recvfrom(4096)
            quotes = fxp_bytes_subscriber.unmarshal_message(message)

            # Print each quote received
            for quote in quotes:
                cross = quote['cross']
                price = quote['price']
                timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
                print(f"{timestamp} {cross} {price}")
            return quotes

        except socket.timeout:
            # Print message when no data is received before timeout
            print("No quotes received yet — still waiting...")
            return []

    def process_quotes(self, quotes):
        """
        Update local quote storage and ignore out-of-sequence quotes.

        Parameters:
            quotes (list): List of quote dictionaries received from the publisher.
        """
        for quote in quotes:
            cross = quote['cross']
            price = quote['price']
            timestamp = quote['time']

            # Ignore older quotes for the same currency pair
            if cross in self.latest_timestamps and timestamp < self.latest_timestamps[cross]:
                print(f"Ignoring out-of-sequence quote for {cross}: {price}")
                continue

            # Update latest timestamp and quote
            self.latest_timestamps[cross] = timestamp
            self.quotes_dict[cross] = {'price': price, 'time': timestamp}
            print(f"Updated {cross} to {price}")

    def remove_stale_quotes(self):
        """
        Remove quotes older than the defined QUOTE_EXPIRY duration.
        """
        current_time = datetime.now(timezone.utc)
        for cross in list(self.quotes_dict.keys()):
            quote_time = self.quotes_dict[cross]['time']

            # Ensure timestamps are timezone-aware
            if quote_time.tzinfo is None:
                quote_time = quote_time.replace(tzinfo=timezone.utc)

            if current_time - quote_time > QUOTE_EXPIRY:
                print(f"Removing stale quote for {cross}")
                del self.quotes_dict[cross]

    def build_graph(self):
        """
        Construct a currency graph where edges represent exchange rates.
        Edge weights are negative logarithms of the rates.

        Returns:
            BellmanFord: The constructed Bellman-Ford graph.
        """
        bf = BellmanFord()
        for cross in self.quotes_dict:
            rate = self.quotes_dict[cross]['price']
            curr_a, curr_b = cross.split('/')

            # Forward edge: A → B
            bf.add_edge(curr_a, curr_b, -math.log(rate))
            # Reverse edge: B → A
            bf.add_edge(curr_b, curr_a, -math.log(1 / rate))
        return bf

    def find_arbitrage(self, bf):
        """
        Run Bellman-Ford to detect negative-weight cycles starting from USD.
        """
        start_currency = 'USD'
        if start_currency not in bf.vertices:
            return None, None

        distance, predecessor, negative_cycle_edge = bf.shortest_paths(start_currency)
        if negative_cycle_edge:
            cycle = self.reconstruct_negative_cycle(negative_cycle_edge, predecessor)
            if cycle is None:
                return None, None

            # Calculate cycle total weight
            total_weight = sum(bf.edges[cycle[i]][cycle[i + 1]] for i in range(len(cycle) - 1))
            if total_weight >= -1e-8:
                return None, None
            return negative_cycle_edge, predecessor
        return None, None

    def reconstruct_negative_cycle(self, negative_cycle_edge, predecessor):
        """
        Rebuild the negative cycle using predecessor relationships.

        Parameters:
            negative_cycle_edge (tuple): The edge that completed the negative cycle.
            predecessor (dict): Predecessor relationships from Bellman-Ford.

        Returns:
            list: Ordered list of currencies in the cycle.
        """
        u, v = negative_cycle_edge
        cycle = [v]
        current = u
        while current not in cycle:
            cycle.append(current)
            current = predecessor.get(current)
            if current is None:
                return None
        cycle.append(current)
        cycle = cycle[cycle.index(current):]
        cycle.reverse()
        return cycle

    def display_arbitrage(self, cycle):
        """
        Display arbitrage cycle details, including conversion steps and profit.

        Parameters:
            cycle (list): List of currencies forming the arbitrage cycle.
        """
        if 'USD' not in cycle:
            print("Negative cycle does not include USD. Skipping.")
            return

        for direction in ['original', 'reversed']:
            test_cycle = cycle[:] if direction == 'original' else cycle[::-1]

            # Rotate cycle so USD is first
            while test_cycle[0] != 'USD':
                test_cycle.append(test_cycle.pop(0))

            profit, amount_log = self.calculate_profit(test_cycle)
            if profit is not None and profit >= 0.01:
                self.print_arbitrage(test_cycle, amount_log, profit)
                return

        print("No USD arbitrage opportunity found.")

    def calculate_profit(self, cycle):
        """
        Compute profit and show each exchange along the arbitrage cycle.

        Parameters:
            cycle (list): Ordered list of currencies forming a potential arbitrage loop.

        Returns:
            tuple: (profit, amount_log) where profit is the net gain in USD.
        """
        starting_amount = 100.0
        amount = starting_amount
        amount_log = [f"\tstart with {cycle[0]} {amount}"]

        for i in range(len(cycle) - 1):
            curr_from = cycle[i]
            curr_to = cycle[i + 1]
            cross = f"{curr_from}/{curr_to}"
            reverse_cross = f"{curr_to}/{curr_from}"

            if cross in self.quotes_dict:
                rate = self.quotes_dict[cross]['price']
                direction = 'direct'
            elif reverse_cross in self.quotes_dict:
                rate = 1 / self.quotes_dict[reverse_cross]['price']
                direction = 'reverse'
            else:
                return None, None  # Missing rate, cannot compute

            amount *= rate
            amount_log.append(f"\texchange {curr_from} for {curr_to} at {rate} ({direction}) --> {curr_to} {amount}")

        profit = amount - starting_amount
        return profit, amount_log

    def print_arbitrage(self, cycle, amount_log, profit):
        """
        Print out the arbitrage opportunity steps and total profit.

        Parameters:
            cycle (list): Arbitrage currency cycle.
            amount_log (list): Log of transaction steps.
            profit (float): Net profit amount.
        """
        print("\nARBITRAGE OPPORTUNITY DETECTED:")
        for line in amount_log:
            print(line)
        print(f"\n\tTotal profit: {profit:.2f} {cycle[0]}\n")

    def run(self):
        """
        Main event loop:
            - Subscribes to publisher
            - Receives and processes quotes
            - Cleans stale data
            - Runs Bellman-Ford to detect arbitrage
            - Shuts down after timeout or manual interrupt
        """
        self.send_subscribe()

        try:
            while True:
                quotes = self.receive_messages()
                if not quotes:
                    # If no message for a while, check subscription time
                    if datetime.now(timezone.utc) - self.last_message_time > timedelta(minutes=10):
                        print("Subscription expired — shutting down.")
                        break
                    continue

                # Update last active time
                self.last_message_time = datetime.now(timezone.utc)

                # Process, clean, and analyze quotes
                self.process_quotes(quotes)
                self.remove_stale_quotes()
                bf = self.build_graph()
                negative_cycle_edge, predecessor = self.find_arbitrage(bf)

                # If a cycle is found, display it
                if negative_cycle_edge:
                    cycle = self.reconstruct_negative_cycle(negative_cycle_edge, predecessor)
                    if cycle and 'USD' in cycle:
                        self.display_arbitrage(cycle)
                    else:
                        print("Negative cycle found, but USD not in cycle.")
                else:
                    print("No arbitrage opportunity detected.")

                time.sleep(1)

        except KeyboardInterrupt:
            print("\nSubscriber stopped by user.")
        finally:
            self.sock.close()


def main():
    """
    Entry point: parse arguments and start subscriber.
    """
    if len(sys.argv) >= 2:
        try:
            publisher_port = int(sys.argv[1])
        except ValueError:
            print("Usage: python3 lab3.py [publisher_port]")
            sys.exit(1)
    else:
        publisher_port = 50403  # Default port for publisher

    subscriber = ForexSubscriber(publisher_port)
    subscriber.run()


if __name__ == '__main__':
    main()
