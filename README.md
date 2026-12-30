# Group 8 - Decentralized Multi-Agent AGV Dispatch (Phase 3 Prototype)

**Course:** BAXI 3113 Intelligent Agent (UTeM)  
**Group:** Group 8 (S4G1)  
**Members:**
- Mahesh A/L Paramasiva Thaver (B152520026) - Member 001
- Yuvan Raaj A/L Subramaniam (B152520081) - Member 002
- Nur Iffah Irdina Binti Bakori (B152520065) - Member 003

## Overview
This prototype implements our Phase 2 decentralized multi-agent AGV dispatch design using **SPADE 4** (Python, XMPP with built-in PyJabber server). There is no central fleet scheduler; four agent types communicate asynchronously using FIPA-ACL metadata performatives:

- `order_manager_agent.py` - Runs Contract Net Protocol (CNP) auctions, order aging, heartbeat monitoring, and breakdown re-auctioning.
- `agv_agent.py` - Uses `FSMBehaviour`, feasibility checks (availability, payload, safe round-trip battery + 15% reserve), utility-based bid scoring, and reactive aisle/charging coordination.
- `zone_sensor_agent.py` - Guards narrow single-lane aisles (`AISLE_A`, `AISLE_B`) using one access token, a lease `TimeoutBehaviour`, and periodic `CLEAR` / `CROWDED` / `BLOCKED` updates.
- `charging_station_agent.py` - Manages limited charging docks (`DOCK-1`, `DOCK-2`), off-aisle waiting queue, unique session IDs, and `T_arrive` / `T_max` timers.
- `warehouse.py` - Simulated 9x6 grid warehouse environment with BFS routing and plain-text ASCII floor snapshots.
- `protocol.py` - FIPA-ACL message builder and parser helpers.
- `config.py` - Adjustable simulation parameters (weights, drain rates, reserve, timers).
- `main.py` - Launches SPADE's embedded XMPP server and runs the full flash-sale demonstration.

## How to Run

1. Install Python 3.11 or newer.
2. Install SPADE 4:
   ```bash
   pip install -r requirements.txt
   ```
3. Run the simulation:
   ```bash
   python main.py
   ```

No external XMPP server setup is needed because `main.py` uses `spade.run(main(), embedded_xmpp_server=True)`.
