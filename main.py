"""
main.py
-------
Entry point for Group 8's Phase 3 prototype:
"Decentralized Multi-Agent AGV Dispatch for Dynamic E-Commerce Warehouses"
Course : BAXI 3113 Intelligent Agent (UTeM)
Group  : Group 8 (Mahesh, Yuvanraaj, Nur Iffah)

Runs all four SPADE agent types on SPADE 4's built-in PyJabber XMPP server:
  1. OrderManagerAgent    (Contract Net auctioneer, order aging, failure recovery)
  2. AGVAgent x4          (FSMBehaviour, feasibility gate, utility scoring, reactive control)
  3. ZoneSensorAgent x2   (Single-lane aisle tokens: CLEAR / CROWDED / BLOCKED + lease)
  4. ChargingStationAgent (Limited docks, unique session IDs, T_arrive, T_max, queue)

How to run:
    python main.py
"""

import asyncio
import spade

from agv_agent import AGVAgent, STATE_IDLE
from charging_station_agent import ChargingStationAgent
from config import (
    AGENT_PASSWORD,
    AGV_JIDS,
    CHARGING_STATION_JID,
    ORDER_MANAGER_JID,
    ZONE_SENSOR_JIDS,
)
from order_manager_agent import OrderManagerAgent
from warehouse import WarehouseEnvironment
from zone_sensor_agent import ZoneSensorAgent


async def wait_until(predicate, timeout_sec: float = 20.0, poll_sec: float = 0.25) -> bool:
    """Wait asynchronously until predicate() becomes True or timeout expires."""
    elapsed = 0.0
    while elapsed < timeout_sec:
        if predicate():
            return True
        await asyncio.sleep(poll_sec)
        elapsed += poll_sec
    return False


async def main() -> None:
    print("=" * 68)
    print("GROUP 8 - DECENTRALIZED MULTI-AGENT AGV DISPATCH (SPADE 4 / XMPP)")
    print("BAXI 3113 Intelligent Agent - Phase 3 Prototype Demonstration")
    print("=" * 68)

    # 1. Create simulated grid warehouse floor
    warehouse = WarehouseEnvironment()

    # 2. Instantiate the four SPADE agent types
    zone_a = ZoneSensorAgent(
        ZONE_SENSOR_JIDS["AISLE_A"], AGENT_PASSWORD, "AISLE_A", AGV_JIDS, warehouse
    )
    zone_b = ZoneSensorAgent(
        ZONE_SENSOR_JIDS["AISLE_B"], AGENT_PASSWORD, "AISLE_B", AGV_JIDS, warehouse
    )
    charging_station = ChargingStationAgent(
        CHARGING_STATION_JID, AGENT_PASSWORD, warehouse
    )
    order_manager = OrderManagerAgent(ORDER_MANAGER_JID, AGENT_PASSWORD, AGV_JIDS)

    # Four AGVs with distinct starting batteries and payload capacities
    agv1 = AGVAgent(AGV_JIDS[0], AGENT_PASSWORD, (0, 4), battery=88.0, max_payload_kg=25.0, warehouse=warehouse)
    agv2 = AGVAgent(AGV_JIDS[1], AGENT_PASSWORD, (4, 4), battery=82.0, max_payload_kg=15.0, warehouse=warehouse)
    agv3 = AGVAgent(AGV_JIDS[2], AGENT_PASSWORD, (6, 4), battery=28.0, max_payload_kg=25.0, warehouse=warehouse)
    agv4 = AGVAgent(AGV_JIDS[3], AGENT_PASSWORD, (2, 4), battery=85.0, max_payload_kg=25.0, warehouse=warehouse)
    agvs = [agv1, agv2, agv3, agv4]

    # 3. Start OrderManager & ChargingStation first, then AGVs, then ZoneSensors
    for agent in [order_manager, charging_station, *agvs, zone_a, zone_b]:
        await agent.start(auto_register=True)

    await asyncio.sleep(1.0)
    print(warehouse.render_ascii_map("Initial Warehouse State"))

    # ------------------------------------------------------------------
    # SCENARIO 1: Flash-Sale Spike (Contract Net, Utility Scoring, Aging,
    #             Payload Check, Battery Gate -> Timed Fast Charging,
    #             and Single-Lane Aisle Token Coordination)
    # ------------------------------------------------------------------
    print("\n>>> SCENARIO 1: Flash-sale orders, Contract Net bidding, aisle tokens & charging")
    order_manager.enqueue_order({
        "order_id": "ORD-101",
        "priority": "express",
        "payload_kg": 12.0,
        "pickup": "S1",
        "delivery": "P1",
        "deadline_sec": 15.0,
    })
    order_manager.enqueue_order({
        "order_id": "ORD-102",
        "priority": "standard",
        "payload_kg": 20.0,  # Exceeds agv2's 15 kg capacity -> demonstrates payload REFUSE
        "pickup": "S2",
        "delivery": "P1",
        "deadline_sec": 30.0,
    })
    order_manager.enqueue_order({
        "order_id": "ORD-103",
        "priority": "express",
        "payload_kg": 10.0,
        "pickup": "S2",
        "delivery": "P2",
        "deadline_sec": 15.0,
    })
    order_manager.enqueue_order({
        "order_id": "ORD-104",
        "priority": "standard",
        "payload_kg": 8.0,
        "pickup": "S3",
        "delivery": "P2",
        "deadline_sec": 35.0,
    })

    # Wait until all 4 Wave 1 orders are delivered and agv3 finishes charging
    await wait_until(
        lambda: len(order_manager.completed_orders) >= 4 and agv3.current_state == STATE_IDLE,
        timeout_sec=28.0,
    )
    print(warehouse.render_ascii_map("After Scenario 1 (Flash-Sale Wave & Fast Charging)"))

    # ------------------------------------------------------------------
    # SCENARIO 2: Unstarted AGV Breakdown -> Automatic Re-Auction
    # ------------------------------------------------------------------
    print("\n>>> SCENARIO 2: AGV breakdown before pickup -> Order Manager re-auctions order")
    # Position agv4 near S2 and arm a pre-pickup motor fault on whichever AGV is agv4
    # (also ensure agv4 is best candidate for S2 -> P1)
    agv4.pos = (1, 1)
    agv4.battery = 90.0
    agv4._sync_warehouse()
    agv4.inject_fault_mode = "before_pickup"

    order_manager.enqueue_order({
        "order_id": "ORD-105",
        "priority": "express",
        "payload_kg": 10.0,
        "pickup": "S2",
        "delivery": "P1",
        "deadline_sec": 15.0,
    })

    await wait_until(
        lambda: any(o["order_id"] == "ORD-105" for o in order_manager.completed_orders),
        timeout_sec=18.0,
    )

    # ------------------------------------------------------------------
    # SCENARIO 3: Loaded AGV Breakdown in Narrow Aisle -> STRANDED_CARGO
    #             + AISLE_A BLOCKED -> Reactive Rerouting via AISLE_B
    # ------------------------------------------------------------------
    # Wait for agv1 to finish charging (if needed after ORD-105) so it is IDLE
    await wait_until(lambda: agv1.current_state == STATE_IDLE, timeout_sec=15.0)

    print("\n>>> SCENARIO 3: Loaded AGV breakdown in AISLE_A -> STRANDED_CARGO & rerouting")
    # Place agv1 closest to S1 with a loaded in-aisle breakdown trigger
    agv1.pos = (0, 1)
    agv1.battery = 85.0
    agv1._sync_warehouse()
    agv1.inject_fault_mode = "in_aisle_loaded"

    order_manager.enqueue_order({
        "order_id": "ORD-106",
        "priority": "express",
        "payload_kg": 12.0,
        "pickup": "S1",
        "delivery": "P1",
        "deadline_sec": 15.0,
    })

    # Wait until ORD-106 enters STRANDED_CARGO and AISLE_A becomes BLOCKED
    await wait_until(
        lambda: len(order_manager.stranded_orders) >= 1 and zone_a.state == "BLOCKED",
        timeout_sec=15.0,
    )
    print(warehouse.render_ascii_map("After Loaded Breakdown (AISLE_A BLOCKED)"))

    # Now dispatch ORD-107 on the same S1 -> P1 route to show reactive rerouting via AISLE_B
    print("\n>>> SCENARIO 4: New order S1 -> P1 reactively reroutes via AISLE_B")
    order_manager.enqueue_order({
        "order_id": "ORD-107",
        "priority": "standard",
        "payload_kg": 10.0,
        "pickup": "S1",
        "delivery": "P1",
        "deadline_sec": 30.0,
    })

    await wait_until(
        lambda: any(o["order_id"] == "ORD-107" for o in order_manager.completed_orders),
        timeout_sec=20.0,
    )

    # ------------------------------------------------------------------
    # Final Summary
    # ------------------------------------------------------------------
    print(warehouse.render_ascii_map("Final Warehouse State"))
    print("\n================ SIMULATION SUMMARY ================")
    print(f"Delivered Orders ({len(order_manager.completed_orders)}):")
    for o in order_manager.completed_orders:
        print(
            f"  - {o['order_id']} ({o['priority']}, {o['payload_kg']}kg, "
            f"{o['pickup']}->{o['delivery']}) delivered by {o['assigned_to'].split('@')[0]}"
        )
    print(f"Stranded Cargo Alerts ({len(order_manager.stranded_orders)}):")
    for o in order_manager.stranded_orders:
        print(
            f"  - {o['order_id']} stranded on {o['stranded_agv']} "
            f"in {o['stranded_aisle']} (awaiting human recovery)"
        )
    print("====================================================")

    # 4. Stop all SPADE agents cleanly
    for agent in [order_manager, charging_station, zone_a, zone_b, *agvs]:
        for beh in list(agent.behaviours):
            beh.kill()
        await agent.stop()


if __name__ == "__main__":
    # SPADE 4 runs its built-in PyJabber XMPP server locally on localhost:5222
    spade.run(main(), embedded_xmpp_server=True)
