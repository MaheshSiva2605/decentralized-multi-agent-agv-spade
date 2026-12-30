"""
agv_agent.py
------------
Autonomous Guided Vehicle (AGV) Agent implementation using SPADE.

Implements all three Phase 2 intelligent agent techniques inside each AGV:
1. Contract Net Protocol participant (receives CFP, runs hard pass/fail checks,
   sends PROPOSE or REFUSE, executes accepted order, reports INFORM / FAILURE).
2. Utility-Based Decision-Making:
   Score = w1(deadline_urgency) + w2(shelf_wait_priority)
           - w3(distance_cost) - w4(payload_strain) - w5(aisle_congestion)
3. Reactive Behaviour & Coordination via SPADE FSMBehaviour:
   - States: IDLE, EXECUTING_TASK, REQUESTING_CHARGE, WAITING_FOR_DOCK,
             DRIVING_TO_DOCK, CHARGING, STRANDED_CARGO, FAULT.
   - Before any narrow aisle, requests the Zone Sensor token:
       * CLEAR   -> enters aisle with token, sends exit INFORM on leaving.
       * CROWDED -> waits at a safe staging node outside and retries.
       * BLOCKED -> reactively reroutes via an alternate clear aisle.
   - Charges only when it cannot complete another safe round trip.
   - Sends periodic heartbeats (PeriodicBehaviour) and updates SPADE presence.
"""

import asyncio
import datetime
import time
from typing import Any, Dict, List, Optional, Set, Tuple

from spade.agent import Agent
from spade.behaviour import CyclicBehaviour, FSMBehaviour, PeriodicBehaviour, State
from spade.template import Template

from config import (
    BASE_DRAIN_PER_CELL,
    BATTERY_RESERVE_PCT,
    CHARGE_RATE_PER_SEC,
    CHARGING_STATION_JID,
    HEARTBEAT_INTERVAL_SEC,
    MAX_WAIT_AGING_SEC,
    MIN_SAFE_OPERATING_PCT,
    ORDER_MANAGER_JID,
    SAFE_ROUND_TRIP_TARGET,
    STEP_MOVE_DELAY_SEC,
    UTILITY_WEIGHTS,
    WEIGHT_DRAIN_FACTOR,
    ZONE_SENSOR_JIDS,
)
from protocol import (
    PROTO_AISLE_TOKEN,
    PROTO_CHARGING,
    PROTO_CONTRACT_NET,
    PROTO_HEARTBEAT,
    PROTO_ZONE_STATUS,
    build_message,
    parse_payload,
    short_name,
)
from warehouse import Pos, WarehouseEnvironment

# FSM state name constants (matching Phase 2 Behaviour Flowchart)
STATE_IDLE = "IDLE"
STATE_EXECUTING = "EXECUTING_TASK"
STATE_REQ_CHARGE = "REQUESTING_CHARGE"
STATE_WAIT_DOCK = "WAITING_FOR_DOCK"
STATE_DRIVE_DOCK = "DRIVING_TO_DOCK"
STATE_CHARGING = "CHARGING"
STATE_STRANDED = "STRANDED_CARGO"
STATE_FAULT = "FAULT"


class AGVAgent(Agent):
    """Autonomous warehouse robot agent built with SPADE behaviours and FSM."""

    def __init__(
        self,
        jid: str,
        password: str,
        start_pos: Pos,
        battery: float,
        max_payload_kg: float,
        warehouse: WarehouseEnvironment,
    ) -> None:
        super().__init__(jid, password)
        self.agv_id = short_name(jid)
        self.pos: Pos = start_pos
        self.battery: float = battery
        self.max_payload_kg: float = max_payload_kg
        self.warehouse = warehouse

        # Runtime state variables
        self.current_state: str = STATE_IDLE
        self.current_order: Optional[Dict[str, Any]] = None
        self.carrying_cargo: bool = False
        self.pending_bid_order_id: Optional[str] = None
        self.needs_charging: bool = False

        # Local belief of aisle statuses updated from Zone Sensor broadcasts
        self.known_aisle_states: Dict[str, str] = {
            "AISLE_A": "CLEAR",
            "AISLE_B": "CLEAR",
        }
        self.held_aisle_token: Optional[Tuple[str, str]] = None  # (aisle_id, token_id)

        # Charging session tracking
        self.charge_dock_id: Optional[str] = None
        self.charge_dock_pos: Optional[Pos] = None
        self.charge_session_id: Optional[str] = None
        self.t_max_triggered: bool = False
        self.session_cancelled: bool = False

        # Fault injection flags (for demonstrating Figure 2D breakdown scenarios)
        self.inject_fault_mode: Optional[str] = None  # "before_pickup" | "in_aisle_loaded"
        self.fault_triggered: bool = False

        # Async queues connecting SPADE CyclicBehaviour listeners to the FSM states
        self.aisle_reply_queue: asyncio.Queue = asyncio.Queue()
        self.charging_reply_queue: asyncio.Queue = asyncio.Queue()

        self._sync_warehouse()

    def _sync_warehouse(self) -> None:
        """Update simulated floor state for plain-text snapshot rendering."""
        self.warehouse.agv_positions[self.agv_id] = self.pos
        self.warehouse.agv_batteries[self.agv_id] = self.battery
        self.warehouse.agv_states[self.agv_id] = self.current_state

    # ------------------------------------------------------------------
    # Battery & Utility Scoring Calculations (Techniques 1 & 2)
    # ------------------------------------------------------------------
    def estimate_leg_energy(self, steps: int, payload_kg: float = 0.0) -> float:
        """
        Estimate battery % required for 'steps' grid cells.
        Heavier payloads drain the battery faster per cell.
        """
        drain_per_cell = BASE_DRAIN_PER_CELL + (payload_kg * WEIGHT_DRAIN_FACTOR)
        return steps * drain_per_cell

    def estimate_round_trip_energy(
        self,
        pickup_pos: Pos,
        delivery_pos: Pos,
        payload_kg: float,
    ) -> Tuple[float, int, List[str]]:
        """
        Calculate full safe round-trip energy from Phase 2:
          Leg 1: current -> pickup (empty)
          Leg 2: pickup  -> delivery (loaded with payload)
          Leg 3: delivery -> nearest charger (empty)
          + fixed 15% safety reserve.

        Also returns total trip distance and narrow aisles crossed.
        """
        blocked = {
            aisle for aisle, st in self.known_aisle_states.items() if st == "BLOCKED"
        }

        path1 = self.warehouse.find_path(self.pos, pickup_pos, avoid_aisles=blocked)
        path2 = self.warehouse.find_path(pickup_pos, delivery_pos, avoid_aisles=blocked)
        charger_pos = self.warehouse.nearest_charger_pos(delivery_pos)
        path3 = self.warehouse.find_path(delivery_pos, charger_pos, avoid_aisles=blocked)

        if not path1 or not path2 or not path3:
            return float("inf"), 999, []

        steps1 = len(path1) - 1
        steps2 = len(path2) - 1
        steps3 = len(path3) - 1

        energy_req = (
            self.estimate_leg_energy(steps1, 0.0)
            + self.estimate_leg_energy(steps2, payload_kg)
            + self.estimate_leg_energy(steps3, 0.0)
            + BATTERY_RESERVE_PCT
        )

        aisles_used = list(
            dict.fromkeys(
                self.warehouse.aisles_along_path(path1)
                + self.warehouse.aisles_along_path(path2)
            )
        )
        return energy_req, (steps1 + steps2), aisles_used

    def compute_utility_score(
        self,
        order: Dict[str, Any],
        trip_distance: int,
        aisles_used: List[str],
    ) -> float:
        """
        Phase 2 Utility Formula:
        Score = w1(deadline_urgency) + w2(shelf_wait_priority)
                - w3(distance_cost) - w4(payload_strain) - w5(aisle_congestion)
        """
        # 1. Deadline urgency (higher when deadline is tighter / express order)
        deadline_sec = max(5.0, float(order.get("deadline_sec", 30.0)))
        deadline_urgency = min(1.0, 15.0 / deadline_sec)
        if order.get("priority") == "express":
            deadline_urgency = min(1.0, deadline_urgency + 0.25)

        # 2. Shelf-waiting priority (grows linearly with wait time to stop starvation)
        wait_sec = float(order.get("wait_time_sec", 0.0))
        shelf_wait_priority = min(1.0, wait_sec / MAX_WAIT_AGING_SEC)

        # 3. Distance cost normalized across grid span
        distance_cost = min(1.0, trip_distance / 22.0)

        # 4. Payload strain relative to this AGV's capacity
        payload_strain = min(1.0, float(order["payload_kg"]) / self.max_payload_kg)

        # 5. Aisle congestion penalty if any aisle along route is CROWDED
        congestion_hits = sum(
            1 for a in aisles_used if self.known_aisle_states.get(a) == "CROWDED"
        )
        aisle_congestion = min(1.0, congestion_hits * 0.7)

        w = UTILITY_WEIGHTS
        score = (
            w["w1_deadline"] * deadline_urgency
            + w["w2_shelf_wait"] * shelf_wait_priority
            - w["w3_distance"] * distance_cost
            - w["w4_payload"] * payload_strain
            - w["w5_congestion"] * aisle_congestion
        )
        return round(score, 4)

    def can_do_another_safe_round_trip(self) -> bool:
        """Check whether battery is sufficient for another typical safe round trip."""
        return self.battery >= MIN_SAFE_OPERATING_PCT

    # ------------------------------------------------------------------
    # Reactive Movement with Zone Sensor Token Coordination (Figure 2B)
    # ------------------------------------------------------------------
    async def move_to_target(
        self,
        behaviour: State,
        goal: Pos,
        payload_kg: float = 0.0,
    ) -> bool:
        """
        Move step-by-step from current position to 'goal'.
        Before stepping into any narrow single-lane aisle, requests the access
        token from the corresponding ZoneSensorAgent:
        - AGREE   : enters aisle, moves through it, sends exit INFORM.
        - CROWDED : waits at safe staging node outside and retries.
        - BLOCKED : recalculates BFS route avoiding the blocked aisle.
        Returns True if goal reached, False if interrupted by fault.
        """
        avoid_aisles: Set[str] = {
            a for a, st in self.known_aisle_states.items() if st == "BLOCKED"
        }

        while self.pos != goal and not behaviour.is_killed():
            path = self.warehouse.find_path(self.pos, goal, avoid_aisles=avoid_aisles)
            if not path or len(path) < 2:
                # All routes blocked — wait safely and retry
                await asyncio.sleep(0.5)
                avoid_aisles = {
                    a for a, st in self.known_aisle_states.items() if st == "BLOCKED"
                }
                continue

            next_cell = path[1]
            next_aisle = self.warehouse.get_aisle_for_cell(next_cell)
            curr_aisle = self.warehouse.get_aisle_for_cell(self.pos)

            # Entering a narrow aisle -> request token from Zone Sensor first
            if next_aisle and next_aisle != curr_aisle:
                granted = await self._acquire_aisle_token(behaviour, next_aisle)
                if granted == "BLOCKED":
                    avoid_aisles.add(next_aisle)
                    print(
                        f"[{self.agv_id}] {next_aisle} is BLOCKED -> reactively "
                        f"rerouting around {next_aisle}!"
                    )
                    continue
                elif granted == "CROWDED":
                    # Wait at safe staging node outside aisle before retrying
                    await asyncio.sleep(0.6)
                    continue

            # Step into next cell and consume battery
            await asyncio.sleep(STEP_MOVE_DELAY_SEC)
            self.pos = next_cell
            self.battery = max(0.0, self.battery - self.estimate_leg_energy(1, payload_kg))
            self._sync_warehouse()

            # Check for simulated breakdown WHILE CARRYING CARGO inside narrow aisle
            if (
                self.inject_fault_mode == "in_aisle_loaded"
                and self.carrying_cargo
                and next_aisle is not None
            ):
                self.fault_triggered = True
                return False

            # Check if we just exited a narrow aisle -> send exit INFORM to release token
            if curr_aisle and next_aisle != curr_aisle and self.held_aisle_token:
                held_aisle, token_id = self.held_aisle_token
                if held_aisle == curr_aisle:
                    await self._release_aisle_token(behaviour, held_aisle, token_id)

        # Ensure any token still held at goal is released
        if self.held_aisle_token and self.warehouse.get_aisle_for_cell(self.pos) is None:
            held_aisle, token_id = self.held_aisle_token
            await self._release_aisle_token(behaviour, held_aisle, token_id)

        return True

    async def _acquire_aisle_token(self, behaviour: State, aisle_id: str) -> str:
        """Send REQUEST to ZoneSensorAgent and wait for AGREE / CROWDED / BLOCKED."""
        # Clear any stale replies
        while not self.aisle_reply_queue.empty():
            self.aisle_reply_queue.get_nowait()

        req = build_message(
            to_jid=ZONE_SENSOR_JIDS[aisle_id],
            performative="request",
            protocol=PROTO_AISLE_TOKEN,
            payload={"action": "enter_aisle", "aisle_id": aisle_id},
            thread=f"{aisle_id}-{self.agv_id}",
        )
        await behaviour.send(req)

        try:
            reply = await asyncio.wait_for(self.aisle_reply_queue.get(), timeout=2.0)
        except asyncio.TimeoutError:
            return "CROWDED"

        status = reply.get("status", "CROWDED")
        if status == "AGREE":
            self.held_aisle_token = (aisle_id, reply["token_id"])
            return "AGREE"
        if status == "BLOCKED":
            self.known_aisle_states[aisle_id] = "BLOCKED"
        return status

    async def _release_aisle_token(
        self, behaviour: State, aisle_id: str, token_id: str
    ) -> None:
        """Send exit INFORM to ZoneSensorAgent to free the narrow aisle token."""
        exit_msg = build_message(
            to_jid=ZONE_SENSOR_JIDS[aisle_id],
            performative="inform",
            protocol=PROTO_AISLE_TOKEN,
            payload={
                "action": "exit_aisle",
                "aisle_id": aisle_id,
                "token_id": token_id,
            },
            thread=f"{aisle_id}-{self.agv_id}",
        )
        await behaviour.send(exit_msg)
        self.held_aisle_token = None

    # ------------------------------------------------------------------
    # SPADE CyclicBehaviour Listeners (one per protocol, zero conflicts)
    # ------------------------------------------------------------------
    class ZoneStatusListener(CyclicBehaviour):
        """Receives periodic CLEAR / CROWDED / BLOCKED updates from Zone Sensors."""

        async def run(self) -> None:
            msg = await self.receive(timeout=0.5)
            if not msg:
                return
            data = parse_payload(msg)
            aisle_id = data.get("aisle_id")
            state = data.get("state")
            if aisle_id and state:
                self.agent.known_aisle_states[aisle_id] = state

    class AisleTokenListener(CyclicBehaviour):
        """Forwards Zone Sensor token replies to the AGV FSM."""

        async def run(self) -> None:
            msg = await self.receive(timeout=0.5)
            if not msg:
                return
            await self.agent.aisle_reply_queue.put(parse_payload(msg))

    class ChargingListener(CyclicBehaviour):
        """Handles replies and timeout notices from the ChargingStationAgent."""

        async def run(self) -> None:
            msg = await self.receive(timeout=0.5)
            if not msg:
                return
            data = parse_payload(msg)
            status = data.get("status", "")
            if status == "T_MAX_EXPIRED" and data.get("session_id") == self.agent.charge_session_id:
                self.agent.t_max_triggered = True
            elif status == "SESSION_CANCELLED" and data.get("session_id") == self.agent.charge_session_id:
                self.agent.session_cancelled = True
            else:
                await self.agent.charging_reply_queue.put(data)

    class ContractNetListener(CyclicBehaviour):
        """
        Handles Contract Net Protocol messages (CFP, ACCEPT-PROPOSAL, REJECT-PROPOSAL).
        Runs Stage 1 hard feasibility checks before computing the utility bid.
        """

        async def run(self) -> None:
            msg = await self.receive(timeout=0.5)
            if not msg:
                return

            agent: AGVAgent = self.agent
            perf = msg.metadata.get("performative", "")
            data = parse_payload(msg)
            order_id = msg.thread

            if perf == "cfp":
                order = data["order"]

                # Check 1: Availability (must be IDLE and not already bidding/faulted)
                if (
                    agent.current_state != STATE_IDLE
                    or agent.current_order is not None
                    or agent.pending_bid_order_id is not None
                    or agent.needs_charging
                ):
                    refuse = build_message(
                        to_jid=ORDER_MANAGER_JID,
                        performative="refuse",
                        protocol=PROTO_CONTRACT_NET,
                        payload={"order_id": order_id, "reason": f"busy ({agent.current_state})"},
                        thread=order_id,
                    )
                    await self.send(refuse)
                    return

                # Check 2: Payload capacity
                payload_kg = float(order["payload_kg"])
                if payload_kg > agent.max_payload_kg:
                    refuse = build_message(
                        to_jid=ORDER_MANAGER_JID,
                        performative="refuse",
                        protocol=PROTO_CONTRACT_NET,
                        payload={
                            "order_id": order_id,
                            "reason": f"over_payload ({payload_kg}kg > {agent.max_payload_kg}kg)",
                        },
                        thread=order_id,
                    )
                    await self.send(refuse)
                    return

                # Check 3: Safe round-trip battery feasibility (trip + charger + 15% reserve)
                pickup_pos = agent.warehouse.shelves[order["pickup"]]
                delivery_pos = agent.warehouse.packing_stations[order["delivery"]]
                energy_req, trip_dist, aisles_used = agent.estimate_round_trip_energy(
                    pickup_pos, delivery_pos, payload_kg
                )

                if agent.battery < energy_req:
                    refuse = build_message(
                        to_jid=ORDER_MANAGER_JID,
                        performative="refuse",
                        protocol=PROTO_CONTRACT_NET,
                        payload={
                            "order_id": order_id,
                            "reason": f"low_battery ({agent.battery:.1f}% < {energy_req:.1f}% needed)",
                        },
                        thread=order_id,
                    )
                    await self.send(refuse)

                    # Following Phase 1 & 2: trigger charging when AGV cannot do a safe round trip
                    if not agent.can_do_another_safe_round_trip() or agent.battery < energy_req:
                        agent.needs_charging = True
                    return

                # All 3 hard checks passed -> compute utility score and reply PROPOSE
                score = agent.compute_utility_score(order, trip_dist, aisles_used)
                agent.pending_bid_order_id = order_id
                propose = build_message(
                    to_jid=ORDER_MANAGER_JID,
                    performative="propose",
                    protocol=PROTO_CONTRACT_NET,
                    payload={
                        "order_id": order_id,
                        "score": score,
                        "battery": round(agent.battery, 2),
                    },
                    thread=order_id,
                )
                await self.send(propose)

            elif perf == "accept-proposal":
                order = data["order"]
                agent.pending_bid_order_id = None
                agent.current_order = order
                print(
                    f"[{agent.agv_id}] Accepted {order['order_id']} "
                    f"({order['pickup']} -> {order['delivery']}, {order['payload_kg']}kg)"
                )

            elif perf == "reject-proposal":
                if agent.pending_bid_order_id == order_id:
                    agent.pending_bid_order_id = None

    # ------------------------------------------------------------------
    # PeriodicBehaviour: Sends Heartbeats to Order Manager
    # ------------------------------------------------------------------
    class HeartbeatBehaviour(PeriodicBehaviour):
        """Sends periodic health heartbeats while the AGV is operational."""

        async def run(self) -> None:
            agent: AGVAgent = self.agent
            if agent.current_state in (STATE_FAULT, STATE_STRANDED):
                return  # Stop heartbeats after breakdown
            hb = build_message(
                to_jid=ORDER_MANAGER_JID,
                performative="inform",
                protocol=PROTO_HEARTBEAT,
                payload={
                    "agv": agent.agv_id,
                    "state": agent.current_state,
                    "battery": round(agent.battery, 1),
                    "pos": list(agent.pos),
                },
            )
            await self.send(hb)

    # ------------------------------------------------------------------
    # FSMBehaviour States (Figure 2 Behaviour Flowchart)
    # ------------------------------------------------------------------
    class IdleState(State):
        async def run(self) -> None:
            agent: AGVAgent = self.agent
            agent.current_state = STATE_IDLE
            agent._sync_warehouse()

            while not self.is_killed():
                if agent.current_order is not None:
                    self.set_next_state(STATE_EXECUTING)
                    return
                if agent.needs_charging:
                    self.set_next_state(STATE_REQ_CHARGE)
                    return
                await asyncio.sleep(0.15)

    class ExecutingTaskState(State):
        async def run(self) -> None:
            agent: AGVAgent = self.agent
            agent.current_state = STATE_EXECUTING
            agent._sync_warehouse()
            order = agent.current_order
            assert order is not None

            order_id = order["order_id"]
            pickup_pos = agent.warehouse.shelves[order["pickup"]]
            delivery_pos = agent.warehouse.packing_stations[order["delivery"]]
            payload_kg = float(order["payload_kg"])

            # Step 1: Travel to pickup shelf (empty)
            if agent.inject_fault_mode == "before_pickup":
                await asyncio.sleep(0.35)
                print(f"[{agent.agv_id}] BREAKDOWN before pickup of {order_id}!")
                await agent._report_failure(self, order_id, carrying_cargo=False)
                self.set_next_state(STATE_FAULT)
                return

            ok = await agent.move_to_target(self, pickup_pos, payload_kg=0.0)
            if not ok:
                await agent._report_failure(self, order_id, carrying_cargo=False)
                self.set_next_state(STATE_FAULT)
                return

            # Picked up cargo at shelf
            agent.carrying_cargo = True
            picked_msg = build_message(
                to_jid=ORDER_MANAGER_JID,
                performative="inform",
                protocol=PROTO_CONTRACT_NET,
                payload={"event": "picked_up", "order_id": order_id},
                thread=order_id,
            )
            await self.send(picked_msg)
            print(
                f"[{agent.agv_id}] Picked up {order_id} ({payload_kg}kg) at {order['pickup']} "
                f"(battery={agent.battery:.1f}%)"
            )

            # Step 2: Travel to packing/delivery station (loaded)
            ok = await agent.move_to_target(self, delivery_pos, payload_kg=payload_kg)
            if not ok:
                # Breakdown while carrying cargo -> STRANDED_CARGO + aisle BLOCKED
                aisle_id = agent.warehouse.get_aisle_for_cell(agent.pos)
                print(
                    f"[{agent.agv_id}] BREAKDOWN while carrying {order_id} "
                    f"at {agent.pos} (aisle={aisle_id}) -> entering STRANDED_CARGO!"
                )
                if aisle_id:
                    block_msg = build_message(
                        to_jid=ZONE_SENSOR_JIDS[aisle_id],
                        performative="inform",
                        protocol=PROTO_AISLE_TOKEN,
                        payload={
                            "action": "aisle_blocked",
                            "aisle_id": aisle_id,
                            "reason": f"{agent.agv_id} stranded with cargo ({order_id})",
                        },
                        thread=aisle_id,
                    )
                    await self.send(block_msg)
                await agent._report_failure(
                    self, order_id, carrying_cargo=True, aisle_id=aisle_id
                )
                self.set_next_state(STATE_STRANDED)
                return

            # Delivered!
            agent.carrying_cargo = False
            agent.current_order = None
            deliver_msg = build_message(
                to_jid=ORDER_MANAGER_JID,
                performative="inform",
                protocol=PROTO_CONTRACT_NET,
                payload={"event": "delivered", "order_id": order_id},
                thread=order_id,
            )
            await self.send(deliver_msg)
            print(
                f"[{agent.agv_id}] Delivered {order_id} at {order['delivery']} "
                f"(battery left={agent.battery:.1f}%)"
            )

            # Figure 2C check: battery enough for next safe round trip?
            if agent.can_do_another_safe_round_trip():
                self.set_next_state(STATE_IDLE)
            else:
                print(
                    f"[{agent.agv_id}] Battery ({agent.battery:.1f}%) below safe round-trip "
                    f"level -> requesting charging"
                )
                agent.needs_charging = True
                self.set_next_state(STATE_REQ_CHARGE)

    class RequestingChargeState(State):
        async def run(self) -> None:
            agent: AGVAgent = self.agent
            agent.current_state = STATE_REQ_CHARGE
            agent._sync_warehouse()

            while not agent.charging_reply_queue.empty():
                agent.charging_reply_queue.get_nowait()

            req = build_message(
                to_jid=CHARGING_STATION_JID,
                performative="request",
                protocol=PROTO_CHARGING,
                payload={"action": "request_charge", "battery": round(agent.battery, 1)},
                thread=f"CHG-REQ-{agent.agv_id}",
            )
            await self.send(req)

            reply = await agent.charging_reply_queue.get()
            status = reply.get("status")
            if status == "AGREE":
                agent.charge_dock_id = reply["dock_id"]
                agent.charge_dock_pos = tuple(reply["dock_pos"])
                agent.charge_session_id = reply["session_id"]
                agent.t_max_triggered = False
                agent.session_cancelled = False
                self.set_next_state(STATE_DRIVE_DOCK)
            else:
                # QUEUED -> wait at safe off-aisle staging bay
                self.set_next_state(STATE_WAIT_DOCK)

    class WaitingForDockState(State):
        async def run(self) -> None:
            agent: AGVAgent = self.agent
            agent.current_state = STATE_WAIT_DOCK
            agent._sync_warehouse()

            # Move safely to the charging staging bay outside narrow aisles
            await agent.move_to_target(self, agent.warehouse.charging_waiting_bay, payload_kg=0.0)
            print(f"[{agent.agv_id}] Waiting safely at staging bay {agent.pos} for a free dock...")

            # Wait until ChargingStation sends AGREE when a dock opens
            while not self.is_killed():
                try:
                    reply = await asyncio.wait_for(agent.charging_reply_queue.get(), timeout=0.5)
                except asyncio.TimeoutError:
                    continue
                if reply.get("status") == "AGREE":
                    agent.charge_dock_id = reply["dock_id"]
                    agent.charge_dock_pos = tuple(reply["dock_pos"])
                    agent.charge_session_id = reply["session_id"]
                    agent.t_max_triggered = False
                    agent.session_cancelled = False
                    self.set_next_state(STATE_DRIVE_DOCK)
                    return

    class DrivingToDockState(State):
        async def run(self) -> None:
            agent: AGVAgent = self.agent
            agent.current_state = STATE_DRIVE_DOCK
            agent._sync_warehouse()

            assert agent.charge_dock_pos is not None
            await agent.move_to_target(self, agent.charge_dock_pos, payload_kg=0.0)

            if agent.session_cancelled:
                print(f"[{agent.agv_id}] Arrival missed T_arrive -> re-requesting charge")
                self.set_next_state(STATE_REQ_CHARGE)
                return

            # Inform Charging Station that we arrived before T_arrive
            arrived = build_message(
                to_jid=CHARGING_STATION_JID,
                performative="inform",
                protocol=PROTO_CHARGING,
                payload={
                    "action": "arrived_dock",
                    "dock_id": agent.charge_dock_id,
                    "session_id": agent.charge_session_id,
                },
                thread=agent.charge_session_id,
            )
            await self.send(arrived)
            self.set_next_state(STATE_CHARGING)

    class ChargingState(State):
        async def run(self) -> None:
            agent: AGVAgent = self.agent
            agent.current_state = STATE_CHARGING
            agent._sync_warehouse()

            # Fast-charge until enough for safe round trip + reserve OR T_max expires
            while (
                agent.battery < SAFE_ROUND_TRIP_TARGET
                and not agent.t_max_triggered
                and not self.is_killed()
            ):
                await asyncio.sleep(0.25)
                agent.battery = min(100.0, agent.battery + CHARGE_RATE_PER_SEC * 0.25)
                agent._sync_warehouse()

            if self.is_killed():
                return

            stop_reason = "T_max reached" if agent.t_max_triggered else "safe charge target reached"
            print(
                f"[{agent.agv_id}] Finished charging at {agent.charge_dock_id} "
                f"({stop_reason}, battery={agent.battery:.1f}%) -> returning to available pool"
            )

            release = build_message(
                to_jid=CHARGING_STATION_JID,
                performative="inform",
                protocol=PROTO_CHARGING,
                payload={
                    "action": "release_dock",
                    "dock_id": agent.charge_dock_id,
                    "session_id": agent.charge_session_id,
                    "battery": round(agent.battery, 1),
                },
                thread=agent.charge_session_id,
            )
            await self.send(release)

            agent.charge_dock_id = None
            agent.charge_dock_pos = None
            agent.charge_session_id = None
            agent.needs_charging = False
            agent.t_max_triggered = False

            # Move back to wide transit lane outside dock
            await agent.move_to_target(self, agent.warehouse.charging_waiting_bay, payload_kg=0.0)
            self.set_next_state(STATE_IDLE)

    class StrandedCargoState(State):
        async def run(self) -> None:
            agent: AGVAgent = self.agent
            agent.current_state = STATE_STRANDED
            agent._sync_warehouse()
            agent.presence.set_unavailable()
            # Remains halted until human recovery

    class FaultState(State):
        async def run(self) -> None:
            agent: AGVAgent = self.agent
            agent.current_state = STATE_FAULT
            agent._sync_warehouse()
            agent.presence.set_unavailable()

    async def _report_failure(
        self,
        behaviour: State,
        order_id: str,
        carrying_cargo: bool,
        aisle_id: Optional[str] = None,
    ) -> None:
        """Notify Order Manager and Charging Station of an AGV breakdown."""
        fail_msg = build_message(
            to_jid=ORDER_MANAGER_JID,
            performative="failure",
            protocol=PROTO_CONTRACT_NET,
            payload={
                "order_id": order_id,
                "carrying_cargo": carrying_cargo,
                "aisle_id": aisle_id,
                "reason": "motor_fault",
            },
            thread=order_id,
        )
        await behaviour.send(fail_msg)

        # Also notify Charging Station in case a dock/queue entry existed
        charge_fault = build_message(
            to_jid=CHARGING_STATION_JID,
            performative="inform",
            protocol=PROTO_CHARGING,
            payload={"action": "agv_fault"},
        )
        await behaviour.send(charge_fault)
        self.current_order = None

    # ------------------------------------------------------------------
    # SPADE Agent Setup
    # ------------------------------------------------------------------
    async def setup(self) -> None:
        self.presence.set_available()

        # 1. Separate protocol listeners (CyclicBehaviour + Template)
        t_cnp = Template()
        t_cnp.set_metadata("protocol", PROTO_CONTRACT_NET)
        self.add_behaviour(self.ContractNetListener(), t_cnp)

        t_zone = Template()
        t_zone.set_metadata("protocol", PROTO_ZONE_STATUS)
        self.add_behaviour(self.ZoneStatusListener(), t_zone)

        t_aisle = Template()
        t_aisle.set_metadata("protocol", PROTO_AISLE_TOKEN)
        self.add_behaviour(self.AisleTokenListener(), t_aisle)

        t_charge = Template()
        t_charge.set_metadata("protocol", PROTO_CHARGING)
        self.add_behaviour(self.ChargingListener(), t_charge)

        # 2. Heartbeat PeriodicBehaviour (starts 1.5s after boot so OrderManager is ready)
        first_hb = datetime.datetime.now() + datetime.timedelta(seconds=1.5)
        self.add_behaviour(
            self.HeartbeatBehaviour(period=HEARTBEAT_INTERVAL_SEC, start_at=first_hb)
        )

        # 3. AGV State Machine (FSMBehaviour)
        fsm = FSMBehaviour()
        fsm.add_state(name=STATE_IDLE, state=self.IdleState(), initial=True)
        fsm.add_state(name=STATE_EXECUTING, state=self.ExecutingTaskState())
        fsm.add_state(name=STATE_REQ_CHARGE, state=self.RequestingChargeState())
        fsm.add_state(name=STATE_WAIT_DOCK, state=self.WaitingForDockState())
        fsm.add_state(name=STATE_DRIVE_DOCK, state=self.DrivingToDockState())
        fsm.add_state(name=STATE_CHARGING, state=self.ChargingState())
        fsm.add_state(name=STATE_STRANDED, state=self.StrandedCargoState())
        fsm.add_state(name=STATE_FAULT, state=self.FaultState())

        # Valid transitions matching Figure 2
        fsm.add_transition(source=STATE_IDLE, dest=STATE_EXECUTING)
        fsm.add_transition(source=STATE_IDLE, dest=STATE_REQ_CHARGE)
        fsm.add_transition(source=STATE_EXECUTING, dest=STATE_IDLE)
        fsm.add_transition(source=STATE_EXECUTING, dest=STATE_REQ_CHARGE)
        fsm.add_transition(source=STATE_EXECUTING, dest=STATE_FAULT)
        fsm.add_transition(source=STATE_EXECUTING, dest=STATE_STRANDED)
        fsm.add_transition(source=STATE_REQ_CHARGE, dest=STATE_DRIVE_DOCK)
        fsm.add_transition(source=STATE_REQ_CHARGE, dest=STATE_WAIT_DOCK)
        fsm.add_transition(source=STATE_WAIT_DOCK, dest=STATE_DRIVE_DOCK)
        fsm.add_transition(source=STATE_DRIVE_DOCK, dest=STATE_CHARGING)
        fsm.add_transition(source=STATE_DRIVE_DOCK, dest=STATE_REQ_CHARGE)
        fsm.add_transition(source=STATE_CHARGING, dest=STATE_IDLE)

        self.add_behaviour(fsm)
        print(
            f"[{self.agv_id}] Online at {self.pos} "
            f"(battery={self.battery:.0f}%, capacity={self.max_payload_kg}kg)"
        )
