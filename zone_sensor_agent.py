"""
zone_sensor_agent.py
--------------------
Zone Sensor Agent implementation using SPADE.

Each ZoneSensorAgent guards ONE narrow single-lane aisle (AISLE_A or AISLE_B)
with a single access token and a lease timer (TimeoutBehaviour):
- CLEAR   : Token is free; next requesting AGV receives AGREE + token_id.
- CROWDED : Another AGV currently holds the token; requesting AGVs wait at a
            safe staging node outside the aisle.
- BLOCKED : An obstruction, AGV breakdown, or expired lease locked the aisle;
            AGVs must reroute via another aisle or hold safely.

Also runs a PeriodicBehaviour to broadcast current aisle status to all AGVs so
they can include aisle congestion in their utility-based bidding score.
"""

import datetime
from typing import List, Optional

from spade.agent import Agent
from spade.behaviour import CyclicBehaviour, PeriodicBehaviour, TimeoutBehaviour
from spade.template import Template

from config import (
    AISLE_LEASE_TIMEOUT_SEC,
    ZONE_BROADCAST_PERIOD_SEC,
)
from protocol import (
    PROTO_AISLE_TOKEN,
    PROTO_ZONE_STATUS,
    build_message,
    parse_payload,
    short_name,
)
from warehouse import WarehouseEnvironment


class ZoneSensorAgent(Agent):
    """Guards one narrow single-lane aisle using a token and lease timer."""

    def __init__(
        self,
        jid: str,
        password: str,
        aisle_id: str,
        agv_jids: List[str],
        warehouse: WarehouseEnvironment,
    ) -> None:
        super().__init__(jid, password)
        self.aisle_id = aisle_id
        self.agv_jids = agv_jids
        self.warehouse = warehouse

        # Aisle state: CLEAR, CROWDED, or BLOCKED
        self.state: str = "CLEAR"
        self.current_holder: Optional[str] = None
        self.current_token_id: Optional[str] = None
        self.token_counter: int = 0

    def _sync_warehouse_status(self) -> None:
        """Keep the shared simulated environment status in sync for display."""
        self.warehouse.aisle_statuses[self.aisle_id] = self.state

    # ------------------------------------------------------------------
    # TimeoutBehaviour: Lease Timer for Active Aisle Token
    # ------------------------------------------------------------------
    class LeaseTimeoutBehaviour(TimeoutBehaviour):
        """
        Enforces the single-lane aisle transit lease. If an AGV enters the
        narrow aisle and fails to send an exit INFORM before the lease expires
        (for example due to a breakdown), the aisle is marked BLOCKED.
        """

        def __init__(self, start_at: datetime.datetime, token_id: str, holder: str) -> None:
            super().__init__(start_at=start_at)
            self.token_id = token_id
            self.holder = holder

        async def run(self) -> None:
            agent: ZoneSensorAgent = self.agent
            if (
                agent.state == "CROWDED"
                and agent.current_token_id == self.token_id
                and agent.current_holder == self.holder
            ):
                agent.state = "BLOCKED"
                agent._sync_warehouse_status()
                print(
                    f"[ZoneSensor {agent.aisle_id}] Lease expired for "
                    f"{short_name(self.holder)} ({self.token_id}) -> aisle set to BLOCKED!"
                )
                await agent.broadcast_status()

    # ------------------------------------------------------------------
    # PeriodicBehaviour: Broadcast Aisle State to AGVs
    # ------------------------------------------------------------------
    class BroadcastStatusBehaviour(PeriodicBehaviour):
        """Periodically informs all AGVs of CLEAR / CROWDED / BLOCKED state."""

        async def run(self) -> None:
            await self.agent.broadcast_status()

    async def broadcast_status(self) -> None:
        """Send current aisle state to every AGV so utility scoring stays fresh."""
        payload = {
            "aisle_id": self.aisle_id,
            "state": self.state,
            "holder": short_name(self.current_holder) if self.current_holder else None,
        }
        # Use a one-shot helper only if behaviours are running; otherwise send directly
        for agv_jid in self.agv_jids:
            msg = build_message(
                to_jid=agv_jid,
                performative="inform",
                protocol=PROTO_ZONE_STATUS,
                payload=payload,
                thread=self.aisle_id,
            )
            if self.behaviours:
                await self.behaviours[0].send(msg)

    # ------------------------------------------------------------------
    # CyclicBehaviour: Handle Entry REQUEST and Exit / Fault INFORM
    # ------------------------------------------------------------------
    class TokenGatekeeperBehaviour(CyclicBehaviour):
        """Listens for aisle entry requests, exit notices, and obstruction alerts."""

        async def run(self) -> None:
            msg = await self.receive(timeout=0.5)
            if not msg:
                return

            agent: ZoneSensorAgent = self.agent
            performative = msg.metadata.get("performative", "")
            data = parse_payload(msg)
            sender = str(msg.sender)
            sender_short = short_name(sender)

            # 1. AGV requests entry token before entering the narrow aisle
            if performative == "request" and data.get("action") == "enter_aisle":
                if agent.state == "CLEAR":
                    agent.token_counter += 1
                    token_id = f"TKN-{agent.aisle_id}-{agent.token_counter:03d}"
                    agent.state = "CROWDED"
                    agent.current_holder = sender
                    agent.current_token_id = token_id
                    agent._sync_warehouse_status()

                    print(
                        f"[ZoneSensor {agent.aisle_id}] CLEAR -> AGREE token {token_id} "
                        f"granted to {sender_short} (state now CROWDED)"
                    )

                    reply = build_message(
                        to_jid=sender,
                        performative="agree",
                        protocol=PROTO_AISLE_TOKEN,
                        payload={
                            "aisle_id": agent.aisle_id,
                            "status": "AGREE",
                            "token_id": token_id,
                            "lease_sec": AISLE_LEASE_TIMEOUT_SEC,
                        },
                        thread=msg.thread,
                    )
                    await self.send(reply)

                    # Start a SPADE TimeoutBehaviour for the aisle transit lease
                    lease_end = datetime.datetime.now() + datetime.timedelta(
                        seconds=AISLE_LEASE_TIMEOUT_SEC
                    )
                    agent.add_behaviour(
                        agent.LeaseTimeoutBehaviour(
                            start_at=lease_end,
                            token_id=token_id,
                            holder=sender,
                        )
                    )
                    await agent.broadcast_status()

                elif agent.state == "CROWDED":
                    print(
                        f"[ZoneSensor {agent.aisle_id}] CROWDED (held by "
                        f"{short_name(agent.current_holder)}) -> told {sender_short} to wait safely outside"
                    )
                    reply = build_message(
                        to_jid=sender,
                        performative="refuse",
                        protocol=PROTO_AISLE_TOKEN,
                        payload={
                            "aisle_id": agent.aisle_id,
                            "status": "CROWDED",
                            "holder": short_name(agent.current_holder),
                        },
                        thread=msg.thread,
                    )
                    await self.send(reply)

                else:  # BLOCKED
                    print(
                        f"[ZoneSensor {agent.aisle_id}] BLOCKED -> refused entry to "
                        f"{sender_short} (must reroute or hold)"
                    )
                    reply = build_message(
                        to_jid=sender,
                        performative="refuse",
                        protocol=PROTO_AISLE_TOKEN,
                        payload={
                            "aisle_id": agent.aisle_id,
                            "status": "BLOCKED",
                        },
                        thread=msg.thread,
                    )
                    await self.send(reply)

            # 2. AGV sends INFORM upon exiting the aisle to release the token
            elif performative == "inform" and data.get("action") == "exit_aisle":
                token_id = data.get("token_id")
                if agent.current_token_id == token_id and agent.state == "CROWDED":
                    agent.state = "CLEAR"
                    agent.current_holder = None
                    agent.current_token_id = None
                    agent._sync_warehouse_status()
                    print(
                        f"[ZoneSensor {agent.aisle_id}] Exit INFORM from {sender_short} "
                        f"({token_id}) -> token released, aisle CLEAR"
                    )
                    await agent.broadcast_status()

            # 3. AGV breakdown inside aisle (or obstruction) marks aisle BLOCKED
            elif performative == "inform" and data.get("action") == "aisle_blocked":
                reason = data.get("reason", "obstruction")
                agent.state = "BLOCKED"
                agent._sync_warehouse_status()
                print(
                    f"[ZoneSensor {agent.aisle_id}] ALERT from {sender_short}: "
                    f"{reason} -> aisle marked BLOCKED until human recovery!"
                )
                await agent.broadcast_status()

    async def setup(self) -> None:
        self._sync_warehouse_status()

        # Template ensures this behaviour only processes aisle token messages
        token_template = Template()
        token_template.set_metadata("protocol", PROTO_AISLE_TOKEN)
        self.add_behaviour(self.TokenGatekeeperBehaviour(), token_template)

        # Periodic status broadcasts for utility-based congestion awareness
        # Start 1 second after boot so all AGV listeners are registered first
        first_broadcast = datetime.datetime.now() + datetime.timedelta(seconds=1.0)
        self.add_behaviour(
            self.BroadcastStatusBehaviour(
                period=ZONE_BROADCAST_PERIOD_SEC,
                start_at=first_broadcast,
            )
        )
        print(f"[ZoneSensor {self.aisle_id}] Online as {self.jid} (state={self.state})")
