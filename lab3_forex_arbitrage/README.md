# Lab 3 — Distributed Forex Arbitrage Detector

UDP subscriber (`lab3.py`, `fxp_bytes_subscriber.py`) that ingests live forex quotes from `forex_provider.py`, expires stale rates, and applies Bellman-Ford (`bellman_ford.py`) to detect negative-weight arbitrage cycles.
