# Lab 5 — Bitcoin Peer-to-Peer Block & Merkle Verification (`lab5.py`)

Connects directly to a Bitcoin mainnet peer over TCP (`version`/`verack`/`getblocks`/`getdata`), retrieves a target block, verifies transaction hashes, and demonstrates how modifying an output invalidates the Merkle root and block hash.
