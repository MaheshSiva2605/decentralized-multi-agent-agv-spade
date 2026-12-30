"""
charging_station_agent.py
-------------------------
Charging Station Agent implementation using SPADE.

Responsibilities from Phase 2:
- Tracks limited charging docks (DOCK-1, DOCK-2) with states:
  FREE, RESERVED, CHARGING, FAULT_OCCUPIED.
- Maintains an off-aisle waiting queue ordered by lowest battery first (then
  arrival order) so waiting AGVs stay safely outside narrow aisles.
- Issues a unique session_id (e.g. CHG-0001) per booking.
- Enforces two SPADE TimeoutBehaviours:
    1. T_arrive: cancels reservation and frees dock if AGV fails to arrive in time.
    2. T_max   : ends fast-charging session at the time cap so docks free up
                 quickly during flash-sale spikes.
"""

import datetime
from typing import Any, Dict, List, Optional

from spade.agent import Agent
from spade.behaviour import CyclicBehaviour, TimeoutBehaviour
from spade.template import Template

from config import CHARGE_T_ARRIVE_SEC, CHARGE_T_MAX_SEC
from protocol import PROTO_CHARGING, build_message, parse_payload, short_name
from warehouse import WarehouseEnvironment


class ChargingStationAgent(Agent):
    """Manages limited charging docks, waiting queue, session IDs, and timers."""

    def __init__(
        self,
        jid: str,
        password: str,
        warehouse: WarehouseEnvironment,
    ) -> None:
        super().__init__(jid, password)
        self.warehouse = warehouse

        # Dock status dictionary
        self.docks: Dict[str, Dict[str, Any]] = {
            dock_id: {
                "state": "FREE",          # FREE | RESERVED | CHARGING | FAULT_OCCUPIED
                "agv_jid": None,
                "session_id": None,
                "pos": pos,
            }
            for dock_id, pos in warehouse.charging_docks.items()
        }

        # Waiting queue of dicts: {"agv_jid": str, "battery": float, "order": int}
        self.waiting_queue: List[Dict[str, Any]] = []
        self.session_counter: int = 0
        self.queue_seq: int = 0

    def _sync_warehouse_docks(self) -> None:
        """Update simulated environment dock statuses for snapshot display."""
        for dock_id, info in self.docks.items():
            self.warehouse.dock_statuses[dock_id] = info["state"]

    def _find_free_dock(self) -> Optional[str]:
        """Return the ID of the first FREE charging dock, or None if all busy."""
        for dock_id, info in self.docks.items():
            if info["state"] == "FREE":
                return dock_id
        return None

    def _next_session_id(self, dock_id: str) -> str:
        """Generate a unique charging session ID (e.g. CHG-DOCK-1-0001)."""
        self.session_counter += 1
        return f"CHG-{dock_id}-{self.session_counter:04d}"

    # ------------------------------------------------------------------
    # TimeoutBehaviour 1: Arrival Deadline (T_arrive)
    # ------------------------------------------------------------------
    class ArrivalTimeoutBehaviour(TimeoutBehaviour):
        """Cancels a dock reservation if the AGV does not arrive before T_arrive."""

        def __init__(self, start_at: datetime.datetime, dock_id: str, session_id: str) -> None:
            super().__init__(start_at=start_at)
            self.dock_id = dock_id
            self.session_id = session_id

        async def run(self) -> None:
            agent: ChargingStationAgent = self.agent
            dock = agent.docks[self.dock_id]
            if dock["state"] == "RESERVED" and dock["session_id"] == self.session_id:
                missed_agv = dock["agv_jid"]
                print(
                    f"[ChargingStation] T_arrive expired for {short_name(missed_agv)} "
                    f"({self.session_id}) -> cancelling reservation on {self.dock_id}"
                )
                dock["state"] = "FREE"
                dock["agv_jid"] = None
                dock["session_id"] = None
                agent._sync_warehouse_docks()

                # Notify the AGV that its session expired so it can re-queue
                notice = build_message(
                    to_jid=missed_agv,
                    performative="inform",
                    protocol=PROTO_CHARGING,
                    payload={
                        "status": "SESSION_CANCELLED",
                        "reason": "T_arrive_expired",
                        "session_id": self.session_id,
                    },
                    thread=self.session_id,
                )
                await self.send(notice)
                await agent.assign_next_queued_agv(self)

    # ------------------------------------------------------------------
    # TimeoutBehaviour 2: Maximum Fast-Charging Time Cap (T_max)
    # ------------------------------------------------------------------
    class MaxChargeTimeoutBehaviour(TimeoutBehaviour):
        """Ends a fast-charging session when T_max expires to free the dock."""

        def __init__(self, start_at: datetime.datetime, dock_id: str, session_id: str) -> None:
            super().__init__(start_at=start_at)
            self.dock_id = dock_id
            self.session_id = session_id

        async def run(self) -> None:
            agent: ChargingStationAgent = self.agent
            dock = agent.docks[self.dock_id]
            if dock["state"] == "CHARGING" and dock["session_id"] == self.session_id:
                agv_jid = dock["agv_jid"]
                print(
                    f"[ChargingStation] T_max reached for {short_name(agv_jid)} "
                    f"on {self.dock_id} ({self.session_id}) -> ending session to free dock"
                )
                notice = build_message(
                    to_jid=agv_jid,
                    performative="inform",
                    protocol=PROTO_CHARGING,
                    payload={
                        "status": "T_MAX_EXPIRED",
                        "dock_id": self.dock_id,
                        "session_id": self.session_id,
                    },
                    thread=self.session_id,
                )
                await self.send(notice)

    async def reserve_dock_for_agv(self, behaviour: CyclicBehaviour, dock_id: str, agv_jid: str) -> None:
        """Reserve a dock with a unique session ID and start the T_arrive timer."""
        session_id = self._next_session_id(dock_id)
        dock = self.docks[dock_id]
        dock["state"] = "RESERVED"
        dock["agv_jid"] = agv_jid
        dock["session_id"] = session_id
        self._sync_warehouse_docks()

        print(
            f"[ChargingStation] Reserved {dock_id} for {short_name(agv_jid)} "
            f"(session={session_id}, T_arrive={CHARGE_T_ARRIVE_SEC}s, T_max={CHARGE_T_MAX_SEC}s)"
        )

        reply = build_message(
            to_jid=agv_jid,
            performative="agree",
            protocol=PROTO_CHARGING,
            payload={
                "status": "AGREE",
                "dock_id": dock_id,
                "dock_pos": list(dock["pos"]),
                "session_id": session_id,
                "t_arrive": CHARGE_T_ARRIVE_SEC,
                "t_max": CHARGE_T_MAX_SEC,
            },
            thread=session_id,
        )
        await behaviour.send(reply)

        # Start T_arrive TimeoutBehaviour
        arrive_deadline = datetime.datetime.now() + datetime.timedelta(
            seconds=CHARGE_T_ARRIVE_SEC
        )
        self.add_behaviour(
            self.ArrivalTimeoutBehaviour(
                start_at=arrive_deadline,
                dock_id=dock_id,
                session_id=session_id,
            )
        )

    async def assign_next_queued_agv(self, behaviour: Any) -> None:
        """If a dock is FREE and AGVs are waiting, assign the most urgent AGV."""
        if not self.waiting_queue:
            return
        free_dock = self._find_free_dock()
        if not free_dock:
            return

        # Priority: lowest battery first, then earliest queue order
        self.waiting_queue.sort(key=lambda item: (item["battery"], item["order"]))
        next_entry = self.waiting_queue.pop(0)
        print(
            f"[ChargingStation] Dock {free_dock} freed -> calling queued "
            f"{short_name(next_entry['agv_jid'])} (battery={next_entry['battery']:.1f}%)"
        )
        await self.reserve_dock_for_agv(behaviour, free_dock, next_entry["agv_jid"])

    # ------------------------------------------------------------------
    # CyclicBehaviour: Handle Charging Requests, Arrivals, Releases, Faults
    # ------------------------------------------------------------------
    class ChargingManagerBehaviour(CyclicBehaviour):
        """Processes all FIPA-ACL charging messages."""

        async def run(self) -> None:
            msg = await self.receive(timeout=0.5)
            if not msg:
                return

            agent: ChargingStationAgent = self.agent
            performative = msg.metadata.get("performative", "")
            data = parse_payload(msg)
            sender = str(msg.sender)
            sender_short = short_name(sender)
            action = data.get("action", "")

            # 1. AGV requests a charging slot
            if performative == "request" and action == "request_charge":
                battery = float(data.get("battery", 0.0))

                # Ignore duplicate requests if AGV already holds a dock or is queued
                already_queued = any(item["agv_jid"] == sender for item in agent.waiting_queue)
                already_has_dock = any(d["agv_jid"] == sender for d in agent.docks.values())
                if already_queued or already_has_dock:
                    return

                free_dock = agent._find_free_dock()
                if free_dock:
                    await agent.reserve_dock_for_agv(self, free_dock, sender)
                else:
                    agent.queue_seq += 1
                    agent.waiting_queue.append(
                        {"agv_jid": sender, "battery": battery, "order": agent.queue_seq}
                    )
                    pos_in_queue = len(agent.waiting_queue)
                    print(
                        f"[ChargingStation] All docks busy -> {sender_short} QUEUED "
                        f"at safe staging bay {agent.warehouse.charging_waiting_bay} "
                        f"(queue pos #{pos_in_queue}, battery={battery:.1f}%)"
                    )
                    reply = build_message(
                        to_jid=sender,
                        performative="inform",
                        protocol=PROTO_CHARGING,
                        payload={
                            "status": "QUEUED",
                            "staging_pos": list(agent.warehouse.charging_waiting_bay),
                            "queue_position": pos_in_queue,
                        },
                        thread=msg.thread,
                    )
                    await self.send(reply)

            # 2. AGV confirms arrival at reserved dock before T_arrive
            elif performative == "inform" and action == "arrived_dock":
                dock_id = data.get("dock_id")
                session_id = data.get("session_id")
                dock = agent.docks.get(dock_id)

                if dock and dock["state"] == "RESERVED" and dock["session_id"] == session_id:
                    dock["state"] = "CHARGING"
                    agent._sync_warehouse_docks()
                    print(
                        f"[ChargingStation] {sender_short} plugged into {dock_id} "
                        f"({session_id}) -> fast-charging started (T_max={CHARGE_T_MAX_SEC}s)"
                    )
                    # Start T_max TimeoutBehaviour
                    max_end = datetime.datetime.now() + datetime.timedelta(
                        seconds=CHARGE_T_MAX_SEC
                    )
                    agent.add_behaviour(
                        agent.MaxChargeTimeoutBehaviour(
                            start_at=max_end,
                            dock_id=dock_id,
                            session_id=session_id,
                        )
                    )

            # 3. AGV releases dock after reaching safe battery level or T_max
            elif performative == "inform" and action == "release_dock":
                dock_id = data.get("dock_id")
                session_id = data.get("session_id")
                battery = float(data.get("battery", 0.0))
                dock = agent.docks.get(dock_id)

                if dock and dock["session_id"] == session_id:
                    dock["state"] = "FREE"
                    dock["agv_jid"] = None
                    dock["session_id"] = None
                    agent._sync_warehouse_docks()
                    print(
                        f"[ChargingStation] {sender_short} released {dock_id} "
                        f"({session_id}, battery={battery:.1f}%) -> dock FREE"
                    )
                    await agent.assign_next_queued_agv(self)

            # 4. AGV failed: cancel RESERVED booking or mark CHARGING dock FAULT_OCCUPIED
            elif performative == "inform" and action == "agv_fault":
                # Remove from waiting queue if waiting
                agent.waiting_queue = [
                    item for item in agent.waiting_queue if item["agv_jid"] != sender
                ]
                for dock_id, dock in agent.docks.items():
                    if dock["agv_jid"] == sender:
                        if dock["state"] == "RESERVED":
                            dock["state"] = "FREE"
                            dock["agv_jid"] = None
                            dock["session_id"] = None
                            print(
                                f"[ChargingStation] Fault from {sender_short} -> "
                                f"cancelled RESERVED {dock_id}, dock FREE"
                            )
                            agent._sync_warehouse_docks()
                            await agent.assign_next_queued_agv(self)
                        elif dock["state"] == "CHARGING":
                            dock["state"] = "FAULT_OCCUPIED"
                            print(
                                f"[ChargingStation] Fault from {sender_short} at {dock_id} -> "
                                f"marked FAULT_OCCUPIED for technician"
                            )
                            agent._sync_warehouse_docks()

    async def setup(self) -> None:
        self._sync_warehouse_docks()
        charge_template = Template()
        charge_template.set_metadata("protocol", PROTO_CHARGING)
        self.add_behaviour(self.ChargingManagerBehaviour(), charge_template)
        print(
            f"[ChargingStation] Online as {self.jid} "
            f"(docks={list(self.docks.keys())})"
        )
