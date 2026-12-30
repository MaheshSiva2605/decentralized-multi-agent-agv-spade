"""
order_manager_agent.py
----------------------
Order Manager Agent implementation using SPADE.

Following our Phase 2 design, there is NO central fleet scheduler:
- The OrderManagerAgent acts strictly as a Contract Net Protocol (CNP)
  auctioneer for incoming customer orders.
- It tracks order priority (express vs standard), deadline, and waiting time
  (order aging so standard orders do not starve during flash sales).
- For each order, it broadcasts CFP to AGVs, collects PROPOSE / REFUSE bids
  until a SPADE TimeoutBehaviour closes the auction, selects the highest utility
  score (tie-breaker: higher remaining battery), and sends ACCEPT-PROPOSAL to
  the winner and REJECT-PROPOSAL to others.
- If no AGV bids, it re-queues the order with increased waiting-time priority.
- It monitors AGV heartbeats and FAILURE reports:
    * Unstarted order (before pickup): immediately re-auctions with boosted priority.
    * Carrying cargo: marks order STRANDED_CARGO and raises a human recovery alert.
"""

import datetime
import time
from typing import Any, Dict, List, Optional

from spade.agent import Agent
from spade.behaviour import CyclicBehaviour, PeriodicBehaviour, TimeoutBehaviour
from spade.template import Template

from config import (
    AUCTION_TIMEOUT_SEC,
    HEARTBEAT_TIMEOUT_SEC,
    NO_BID_RETRY_DELAY_SEC,
)
from protocol import (
    PROTO_CONTRACT_NET,
    PROTO_HEARTBEAT,
    build_message,
    parse_payload,
    short_name,
)


class OrderManagerAgent(Agent):
    """Decentralized Contract Net auctioneer for e-commerce warehouse orders."""

    def __init__(self, jid: str, password: str, agv_jids: List[str]) -> None:
        super().__init__(jid, password)
        self.agv_jids = agv_jids

        # Pending orders waiting to be auctioned
        self.pending_orders: List[Dict[str, Any]] = []

        # Active auctions keyed by order_id
        self.active_auctions: Dict[str, Dict[str, Any]] = {}

        # Orders currently assigned to an AGV (order_id -> order dict)
        self.in_progress_orders: Dict[str, Dict[str, Any]] = {}

        # Completed and stranded orders for final summary
        self.completed_orders: List[Dict[str, Any]] = []
        self.stranded_orders: List[Dict[str, Any]] = []

        # Heartbeat timestamps per AGV JID (for breakdown detection)
        self.last_heartbeat: Dict[str, float] = {}
        self.failed_agvs: set[str] = set()

        # Prevent launching overlapping auctions simultaneously so AGVs do not
        # double-book across two auctions closing at the exact same moment
        self.auction_in_progress: Optional[str] = None

    def enqueue_order(self, order: Dict[str, Any]) -> None:
        """Add a new customer order (express or standard) to the pending list."""
        order = dict(order)
        order.setdefault("created_at", time.time())
        order.setdefault("priority_boost", 0.0)
        order.setdefault("attempts", 0)
        order.setdefault("picked_up", False)
        self.pending_orders.append(order)
        print(
            f"[OrderManager] New order queued: {order['order_id']} "
            f"({order['priority'].upper()}, {order['payload_kg']}kg, "
            f"{order['pickup']} -> {order['delivery']}, deadline={order['deadline_sec']}s)"
        )

    def _effective_order_rank(self, order: Dict[str, Any]) -> float:
        """
        Rank pending orders using base priority plus waiting-time aging so
        standard orders rise in priority instead of starving during flash sales.
        """
        base = 1.0 if order["priority"] == "express" else 0.45
        wait_sec = time.time() - order["created_at"]
        aging_bonus = min(0.85, wait_sec * 0.08)
        return base + aging_bonus + order.get("priority_boost", 0.0)

    # ------------------------------------------------------------------
    # TimeoutBehaviour: Closes Each Contract Net Auction Window
    # ------------------------------------------------------------------
    class CloseAuctionTimeoutBehaviour(TimeoutBehaviour):
        """Evaluates collected PROPOSE bids when the auction window expires."""

        def __init__(self, start_at: datetime.datetime, order_id: str) -> None:
            super().__init__(start_at=start_at)
            self.order_id = order_id

        async def run(self) -> None:
            agent: OrderManagerAgent = self.agent
            auction = agent.active_auctions.pop(self.order_id, None)
            if not auction:
                return

            order = auction["order"]
            proposals: List[Dict[str, Any]] = auction["proposals"]

            if not proposals:
                # No AGV could bid -> re-queue with higher priority
                order["priority_boost"] = order.get("priority_boost", 0.0) + 0.25
                order["retry_after"] = time.time() + NO_BID_RETRY_DELAY_SEC
                agent.pending_orders.append(order)
                print(
                    f"[OrderManager] Auction {self.order_id} closed with 0 bids -> "
                    f"re-queued with boosted priority (+0.25)"
                )
            else:
                # Pick highest utility score; break ties by higher remaining battery
                proposals.sort(
                    key=lambda p: (p["score"], p["battery"]),
                    reverse=True,
                )
                winner = proposals[0]
                winner_jid = winner["agv_jid"]

                print(
                    f"[OrderManager] Auction {self.order_id} winner: "
                    f"{short_name(winner_jid)} (score={winner['score']:.3f}, "
                    f"battery={winner['battery']:.1f}%)"
                )

                order["assigned_to"] = winner_jid
                order["picked_up"] = False
                agent.in_progress_orders[self.order_id] = order

                # Send ACCEPT-PROPOSAL to winner
                accept_msg = build_message(
                    to_jid=winner_jid,
                    performative="accept-proposal",
                    protocol=PROTO_CONTRACT_NET,
                    payload={"order": order},
                    thread=self.order_id,
                )
                await self.send(accept_msg)

                # Send REJECT-PROPOSAL to all other bidders
                for loser in proposals[1:]:
                    reject_msg = build_message(
                        to_jid=loser["agv_jid"],
                        performative="reject-proposal",
                        protocol=PROTO_CONTRACT_NET,
                        payload={"order_id": self.order_id},
                        thread=self.order_id,
                    )
                    await self.send(reject_msg)

            # Free the auction slot for the next pending order
            if agent.auction_in_progress == self.order_id:
                agent.auction_in_progress = None

    # ------------------------------------------------------------------
    # PeriodicBehaviour: Dispatches Next Pending Order via CFP
    # ------------------------------------------------------------------
    class AuctionDispatcherBehaviour(PeriodicBehaviour):
        """Starts the next Contract Net CFP when orders are waiting."""

        async def run(self) -> None:
            agent: OrderManagerAgent = self.agent
            if agent.auction_in_progress is not None or not agent.pending_orders:
                return

            now = time.time()
            ready_orders = [
                o for o in agent.pending_orders if o.get("retry_after", 0.0) <= now
            ]
            if not ready_orders:
                return

            # Rank by priority + waiting-time aging
            ready_orders.sort(key=agent._effective_order_rank, reverse=True)
            order = ready_orders[0]
            agent.pending_orders.remove(order)

            order_id = order["order_id"]
            order["attempts"] += 1
            wait_sec = round(now - order["created_at"], 2)
            order["wait_time_sec"] = wait_sec

            agent.auction_in_progress = order_id
            agent.active_auctions[order_id] = {
                "order": order,
                "proposals": [],
                "refusals": [],
            }

            print(
                f"\n[OrderManager] Broadcasting CFP for {order_id} "
                f"(priority={order['priority']}, wait={wait_sec:.1f}s, "
                f"payload={order['payload_kg']}kg, {order['pickup']}->{order['delivery']})"
            )

            # Send CFP to all healthy AGVs
            for agv_jid in agent.agv_jids:
                if agv_jid in agent.failed_agvs:
                    continue
                cfp = build_message(
                    to_jid=agv_jid,
                    performative="cfp",
                    protocol=PROTO_CONTRACT_NET,
                    payload={"order": order},
                    thread=order_id,
                )
                await self.send(cfp)

            # Schedule SPADE TimeoutBehaviour to close the bidding round
            close_at = datetime.datetime.now() + datetime.timedelta(
                seconds=AUCTION_TIMEOUT_SEC
            )
            agent.add_behaviour(
                agent.CloseAuctionTimeoutBehaviour(start_at=close_at, order_id=order_id)
            )

    # ------------------------------------------------------------------
    # CyclicBehaviour: Receives PROPOSE, REFUSE, INFORM, and FAILURE
    # ------------------------------------------------------------------
    class ContractNetReceiverBehaviour(CyclicBehaviour):
        """Handles all Contract Net replies from AGVs."""

        async def run(self) -> None:
            msg = await self.receive(timeout=0.5)
            if not msg:
                return

            agent: OrderManagerAgent = self.agent
            perf = msg.metadata.get("performative", "")
            data = parse_payload(msg)
            sender = str(msg.sender)
            sender_short = short_name(sender)
            order_id = msg.thread or data.get("order_id")

            if perf == "propose":
                auction = agent.active_auctions.get(order_id)
                if auction is not None:
                    score = float(data.get("score", 0.0))
                    battery = float(data.get("battery", 0.0))
                    auction["proposals"].append(
                        {
                            "agv_jid": sender,
                            "score": score,
                            "battery": battery,
                        }
                    )
                    print(
                        f"  <- PROPOSE from {sender_short} for {order_id}: "
                        f"score={score:.3f}, battery={battery:.1f}%"
                    )

            elif perf == "refuse":
                auction = agent.active_auctions.get(order_id)
                reason = data.get("reason", "unavailable")
                if auction is not None:
                    auction["refusals"].append({"agv_jid": sender, "reason": reason})
                print(
                    f"  <- REFUSE  from {sender_short} for {order_id}: reason={reason}"
                )

            elif perf == "inform":
                event = data.get("event", "")
                if event == "picked_up":
                    order = agent.in_progress_orders.get(order_id)
                    if order:
                        order["picked_up"] = True
                elif event == "delivered":
                    order = agent.in_progress_orders.pop(order_id, None)
                    if order:
                        order["completed_at"] = time.time()
                        agent.completed_orders.append(order)
                        print(
                            f"[OrderManager] INFORM: {order_id} DELIVERED by "
                            f"{sender_short} (total time="
                            f"{order['completed_at'] - order['created_at']:.1f}s)"
                        )

            elif perf == "failure":
                carrying_cargo = bool(data.get("carrying_cargo", False))
                aisle_id = data.get("aisle_id")
                reason = data.get("reason", "agv_fault")
                agent._handle_agv_failure(
                    agv_jid=sender,
                    order_id=order_id,
                    carrying_cargo=carrying_cargo,
                    aisle_id=aisle_id,
                    reason=reason,
                )

    def _handle_agv_failure(
        self,
        agv_jid: str,
        order_id: Optional[str],
        carrying_cargo: bool,
        aisle_id: Optional[str],
        reason: str,
    ) -> None:
        """
        Follows Figure 2D (Exception: AGV failure):
        - If the AGV has NOT picked up cargo yet -> re-auction order with higher priority.
        - If the AGV IS carrying cargo -> mark order STRANDED_CARGO for human recovery.
        """
        self.failed_agvs.add(agv_jid)
        agv_short = short_name(agv_jid)

        # Find any order currently held by this AGV
        target_order_id = order_id
        if not target_order_id:
            for oid, ord_data in self.in_progress_orders.items():
                if ord_data.get("assigned_to") == agv_jid:
                    target_order_id = oid
                    break

        if not target_order_id or target_order_id not in self.in_progress_orders:
            print(f"[OrderManager] FAILURE detected on {agv_short} ({reason}), no active order.")
            return

        order = self.in_progress_orders.pop(target_order_id)
        was_loaded = carrying_cargo or order.get("picked_up", False)

        if not was_loaded:
            order["assigned_to"] = None
            order["priority_boost"] = order.get("priority_boost", 0.0) + 0.60
            self.pending_orders.append(order)
            print(
                f"[OrderManager] FAILURE from {agv_short} on unstarted {target_order_id} "
                f"({reason}) -> re-auctioning {target_order_id} with boosted priority!"
            )
        else:
            order["status"] = "STRANDED_CARGO"
            order["stranded_agv"] = agv_short
            order["stranded_aisle"] = aisle_id
            self.stranded_orders.append(order)
            print(
                f"[OrderManager] STRANDED_CARGO ALERT! {agv_short} failed while carrying "
                f"{target_order_id} (aisle={aisle_id or 'open floor'}). "
                f"Awaiting human recovery!"
            )

    # ------------------------------------------------------------------
    # Heartbeat Listener + Watchdog (Detects Silent AGV Failures)
    # ------------------------------------------------------------------
    class HeartbeatReceiverBehaviour(CyclicBehaviour):
        """Records incoming periodic heartbeats from AGVs."""

        async def run(self) -> None:
            msg = await self.receive(timeout=0.5)
            if not msg:
                return
            sender = str(msg.sender)
            self.agent.last_heartbeat[sender] = time.time()

    class HeartbeatWatchdogBehaviour(PeriodicBehaviour):
        """Checks if any active AGV has gone silent past HEARTBEAT_TIMEOUT_SEC."""

        async def run(self) -> None:
            agent: OrderManagerAgent = self.agent
            now = time.time()
            for agv_jid, last_seen in list(agent.last_heartbeat.items()):
                if agv_jid in agent.failed_agvs:
                    continue
                if now - last_seen > HEARTBEAT_TIMEOUT_SEC:
                    print(
                        f"[OrderManager] Watchdog: missed heartbeats from "
                        f"{short_name(agv_jid)} (>{HEARTBEAT_TIMEOUT_SEC}s)"
                    )
                    agent._handle_agv_failure(
                        agv_jid=agv_jid,
                        order_id=None,
                        carrying_cargo=False,
                        aisle_id=None,
                        reason="missed_heartbeat",
                    )

    async def setup(self) -> None:
        # 1. Contract Net receiver (separate protocol template)
        cnp_template = Template()
        cnp_template.set_metadata("protocol", PROTO_CONTRACT_NET)
        self.add_behaviour(self.ContractNetReceiverBehaviour(), cnp_template)

        # 2. Heartbeat receiver (separate protocol template)
        hb_template = Template()
        hb_template.set_metadata("protocol", PROTO_HEARTBEAT)
        self.add_behaviour(self.HeartbeatReceiverBehaviour(), hb_template)

        # 3. Periodic auction dispatcher & heartbeat watchdog
        self.add_behaviour(self.AuctionDispatcherBehaviour(period=0.5))
        self.add_behaviour(self.HeartbeatWatchdogBehaviour(period=1.5))

        print(f"[OrderManager] Online as {self.jid} (auctioneer ready)")
