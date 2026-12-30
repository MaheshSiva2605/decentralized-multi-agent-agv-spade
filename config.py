"""
config.py
---------
Central configuration file for Group 8's Decentralized Multi-Agent AGV Dispatch
prototype (BAXI 3113 Intelligent Agent - Phase 3).

Keeping all tunable parameters in one place matches our Phase 2 assumption that
battery reserve, drain rates, utility weights, charging timers, and heartbeat
intervals are adjustable simulation parameters.
"""

# ---------------------------------------------------------------------------
# XMPP / SPADE Agent Addresses (using SPADE 4's built-in PyJabber server)
# ---------------------------------------------------------------------------
XMPP_DOMAIN = "localhost"
AGENT_PASSWORD = "group8_password"

ORDER_MANAGER_JID = f"order_manager@{XMPP_DOMAIN}"
CHARGING_STATION_JID = f"charging_station@{XMPP_DOMAIN}"

ZONE_SENSOR_JIDS = {
    "AISLE_A": f"zone_a@{XMPP_DOMAIN}",
    "AISLE_B": f"zone_b@{XMPP_DOMAIN}",
}

AGV_JIDS = [
    f"agv1@{XMPP_DOMAIN}",
    f"agv2@{XMPP_DOMAIN}",
    f"agv3@{XMPP_DOMAIN}",
    f"agv4@{XMPP_DOMAIN}",
]

# ---------------------------------------------------------------------------
# Technique 1: Contract Net Protocol (Auction) Parameters
# ---------------------------------------------------------------------------
AUCTION_TIMEOUT_SEC = 1.2       # Window for AGVs to reply PROPOSE / REFUSE
NO_BID_RETRY_DELAY_SEC = 1.5    # Wait time before re-offering an order with no bids
MAX_WAIT_AGING_SEC = 12.0       # Seconds for shelf-waiting priority to reach 1.0

# ---------------------------------------------------------------------------
# Technique 2: Utility-Based Decision-Making Weights
# Score = w1(deadline_urgency) + w2(shelf_wait_priority)
#         - w3(distance_cost) - w4(payload_strain) - w5(aisle_congestion)
# ---------------------------------------------------------------------------
UTILITY_WEIGHTS = {
    "w1_deadline": 0.40,
    "w2_shelf_wait": 0.30,
    "w3_distance": 0.25,
    "w4_payload": 0.10,
    "w5_congestion": 0.20,
}

# ---------------------------------------------------------------------------
# Battery & Energy Model Parameters (Phase 2 assumptions)
# ---------------------------------------------------------------------------
BATTERY_RESERVE_PCT = 15.0      # Fixed 15% safety reserve for detours/delays
BASE_DRAIN_PER_CELL = 1.0       # % battery drained per cell when moving empty
WEIGHT_DRAIN_FACTOR = 0.06      # Extra % drain per kg of payload per cell
SAFE_ROUND_TRIP_TARGET = 75.0   # Battery % considered enough to return to pool
MIN_SAFE_OPERATING_PCT = 35.0   # Minimum charge needed to take a typical safe trip

# ---------------------------------------------------------------------------
# Technique 3: Zone Sensor & Charging Station Timers (scaled for live demo)
# ---------------------------------------------------------------------------
AISLE_LEASE_TIMEOUT_SEC = 5.0   # Lease expires -> aisle marked BLOCKED
ZONE_BROADCAST_PERIOD_SEC = 1.5 # Periodic aisle status update to AGVs

CHARGE_T_ARRIVE_SEC = 4.0       # Max time to reach reserved dock before cancel
CHARGE_T_MAX_SEC = 4.5          # Max fast-charging session time cap
CHARGE_RATE_PER_SEC = 14.0      # Fast-charging speed (% per second in sim)

# ---------------------------------------------------------------------------
# AGV Movement & Health Monitoring (Heartbeats)
# ---------------------------------------------------------------------------
STEP_MOVE_DELAY_SEC = 0.18      # Time per grid cell movement (fast for demo)
HEARTBEAT_INTERVAL_SEC = 1.5    # PeriodicBehaviour interval for AGV heartbeats
HEARTBEAT_TIMEOUT_SEC = 4.5     # Missing heartbeats longer than this -> FAULT
