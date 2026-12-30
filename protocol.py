"""
protocol.py
-----------
Helper functions for creating and reading FIPA-ACL messages in SPADE.

In Phase 2, we defined standard FIPA performatives (cfp, propose, refuse,
accept-proposal, reject-proposal, request, agree, inform, failure) carried in
SPADE message metadata, with JSON payloads in the message body and unique
thread IDs separating each order or charging session.
"""

import json
from typing import Any, Dict, Optional
from spade.message import Message

# Standard protocol names stored in SPADE message metadata
PROTO_CONTRACT_NET = "fipa-contract-net"
PROTO_AISLE_TOKEN = "aisle-token-control"
PROTO_CHARGING = "charging-reservation"
PROTO_HEARTBEAT = "agv-heartbeat"
PROTO_ZONE_STATUS = "zone-status-update"


def build_message(
    to_jid: str,
    performative: str,
    protocol: str,
    payload: Dict[str, Any],
    thread: Optional[str] = None,
) -> Message:
    """
    Create a SPADE Message with FIPA-ACL metadata and a JSON body.

    Args:
        to_jid: Recipient agent JID (e.g. 'agv1@localhost').
        performative: FIPA-ACL performative (e.g. 'cfp', 'propose', 'inform').
        protocol: Interaction protocol name used for message routing/templates.
        payload: Dictionary of structured message data.
        thread: Conversation thread ID (such as order_id or session_id).
    """
    msg = Message(to=str(to_jid))
    msg.set_metadata("performative", performative)
    msg.set_metadata("protocol", protocol)
    if thread:
        msg.thread = str(thread)
    msg.body = json.dumps(payload)
    return msg


def parse_payload(msg: Message) -> Dict[str, Any]:
    """Safely decode the JSON body of an incoming SPADE message."""
    if not msg or not msg.body:
        return {}
    try:
        return json.loads(msg.body)
    except json.JSONDecodeError:
        return {"raw": msg.body}


def short_name(jid: Any) -> str:
    """Return a clean short agent name (e.g. 'agv1@localhost/res' -> 'agv1')."""
    text = str(jid)
    return text.split("@")[0] if "@" in text else text
