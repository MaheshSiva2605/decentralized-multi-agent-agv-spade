"""
warehouse.py
------------
Simulated 2D grid warehouse environment for Phase 3.

Layout (9 columns x 6 rows):
- Row 0: Storage shelves / pickup points (S1, S2, S3, S4)
- Row 1: Upper wide transit lane (safe staging outside narrow aisles)
- Rows 2-3: Rack divider wall with two narrow single-lane aisles:
    * AISLE_A at cells (1, 2) and (1, 3), guarded by Zone Sensor A
    * AISLE_B at cells (7, 2) and (7, 3), guarded by Zone Sensor B
- Row 4: Lower wide transit lane (safe staging + charging waiting bay)
- Row 5: Packing / delivery stations (P1, P2) and Charging Docks (DOCK-1, DOCK-2)

Only AGV, Zone Sensor, and Charging Station agents interact with this simulated
physical floor, matching Figure 1 in Phase 2.
"""

from collections import deque
from typing import Dict, List, Optional, Set, Tuple

Pos = Tuple[int, int]


class WarehouseEnvironment:
    """
    Represents the physical e-commerce fulfillment floor, providing grid
    geometry, shortest-path routing (BFS), distance estimation, and a clean
    plain-text map printout for demonstration.
    """

    def __init__(self) -> None:
        self.width = 9
        self.height = 6

        # Storage shelves (order pickup points)
        self.shelves: Dict[str, Pos] = {
            "S1": (0, 0),
            "S2": (3, 0),
            "S3": (6, 0),
            "S4": (8, 0),
        }

        # Packing / delivery drop-off stations
        self.packing_stations: Dict[str, Pos] = {
            "P1": (0, 5),
            "P2": (4, 5),
        }

        # Limited fast-charging docks
        self.charging_docks: Dict[str, Pos] = {
            "DOCK-1": (7, 5),
            "DOCK-2": (8, 5),
        }

        # Safe off-aisle staging bay for AGVs queued for charging
        self.charging_waiting_bay: Pos = (6, 4)

        # Two narrow single-lane aisles guarded by Zone Sensor agents
        self.aisle_cells: Dict[str, List[Pos]] = {
            "AISLE_A": [(1, 2), (1, 3)],
            "AISLE_B": [(7, 2), (7, 3)],
        }

        # Safe staging nodes directly outside each narrow aisle
        self.aisle_staging_nodes: Dict[str, List[Pos]] = {
            "AISLE_A": [(1, 1), (1, 4)],
            "AISLE_B": [(7, 1), (7, 4)],
        }

        # Impassable rack wall cells on rows 2 and 3 (except the two aisles)
        aisle_all = set(self.aisle_cells["AISLE_A"] + self.aisle_cells["AISLE_B"])
        self.walls: Set[Pos] = {
            (x, y)
            for y in (2, 3)
            for x in range(self.width)
            if (x, y) not in aisle_all
        }

        # Live visual tracking updated by agents when they sense/move on floor
        self.agv_positions: Dict[str, Pos] = {}
        self.agv_batteries: Dict[str, float] = {}
        self.agv_states: Dict[str, str] = {}
        self.aisle_statuses: Dict[str, str] = {
            "AISLE_A": "CLEAR",
            "AISLE_B": "CLEAR",
        }
        self.dock_statuses: Dict[str, str] = {
            "DOCK-1": "FREE",
            "DOCK-2": "FREE",
        }

    # ------------------------------------------------------------------
    # Spatial & Routing Helpers
    # ------------------------------------------------------------------
    def get_aisle_for_cell(self, cell: Pos) -> Optional[str]:
        """Return the aisle ID if 'cell' is inside a narrow aisle, else None."""
        for aisle_id, cells in self.aisle_cells.items():
            if cell in cells:
                return aisle_id
        return None

    def nearest_charger_pos(self, from_pos: Pos) -> Pos:
        """Return coordinates of the closest charging dock to 'from_pos'."""
        return min(
            self.charging_docks.values(),
            key=lambda dock: self.manhattan_distance(from_pos, dock),
        )

    @staticmethod
    def manhattan_distance(a: Pos, b: Pos) -> int:
        """Simple grid Manhattan distance between two coordinates."""
        return abs(a[0] - b[0]) + abs(a[1] - b[1])

    def find_path(
        self,
        start: Pos,
        goal: Pos,
        avoid_aisles: Optional[Set[str]] = None,
    ) -> Optional[List[Pos]]:
        """
        Breadth-First Search (BFS) shortest path on the warehouse grid.
        Returns a list of cells from start to goal (inclusive), or None if no
        passable route exists.

        Setting 'avoid_aisles' lets AGVs reactively reroute around BLOCKED
        narrow aisles.
        """
        if start == goal:
            return [start]

        blocked_cells = set(self.walls)
        if avoid_aisles:
            for aisle_id in avoid_aisles:
                blocked_cells.update(self.aisle_cells.get(aisle_id, []))

        queue = deque([(start, [start])])
        visited = {start}

        while queue:
            (x, y), path = queue.popleft()
            for dx, dy in ((0, -1), (0, 1), (-1, 0), (1, 0)):
                nx, ny = x + dx, y + dy
                nxt = (nx, ny)
                if not (0 <= nx < self.width and 0 <= ny < self.height):
                    continue
                if nxt in blocked_cells or nxt in visited:
                    continue
                new_path = path + [nxt]
                if nxt == goal:
                    return new_path
                visited.add(nxt)
                queue.append((nxt, new_path))

        return None

    def aisles_along_path(self, path: Optional[List[Pos]]) -> List[str]:
        """Return ordered unique narrow aisle IDs crossed by a given path."""
        if not path:
            return []
        found: List[str] = []
        for cell in path:
            aisle = self.get_aisle_for_cell(cell)
            if aisle and aisle not in found:
                found.append(aisle)
        return found

    # ------------------------------------------------------------------
    # Clean Plain-Text Warehouse Snapshot (for terminal demo & recording)
    # ------------------------------------------------------------------
    def render_ascii_map(self, title: str = "Warehouse Floor Snapshot") -> str:
        """
        Render a neat, plain-text ASCII view of the warehouse grid showing
        shelves, narrow aisles, packing stations, docks, and live AGV locations.
        """
        grid = [[" . " for _ in range(self.width)] for _ in range(self.height)]

        for x, y in self.walls:
            grid[y][x] = "###"

        for name, (x, y) in self.shelves.items():
            grid[y][x] = f" {name}"

        for name, (x, y) in self.packing_stations.items():
            grid[y][x] = f" {name}"

        grid[self.charging_docks["DOCK-1"][1]][self.charging_docks["DOCK-1"][0]] = " D1"
        grid[self.charging_docks["DOCK-2"][1]][self.charging_docks["DOCK-2"][0]] = " D2"

        # Mark narrow aisles with their current Zone Sensor state
        aisle_markers = {
            "CLEAR": " A ",
            "CROWDED": "*A*",
            "BLOCKED": "XAX",
        }
        for x, y in self.aisle_cells["AISLE_A"]:
            grid[y][x] = aisle_markers.get(self.aisle_statuses["AISLE_A"], " A ")

        aisle_b_markers = {
            "CLEAR": " B ",
            "CROWDED": "*B*",
            "BLOCKED": "XBX",
        }
        for x, y in self.aisle_cells["AISLE_B"]:
            grid[y][x] = aisle_b_markers.get(self.aisle_statuses["AISLE_B"], " B ")

        # Overlay active AGV positions (e.g., R1..R4)
        for agv_name, (x, y) in self.agv_positions.items():
            tag = "R" + agv_name[-1]  # agv1 -> R1
            grid[y][x] = f"[{tag}]" if len(tag) == 2 else f" {tag}"

        lines = [f"\n--- {title} ---"]
        for y in range(self.height):
            row_str = " ".join(f"{cell:>4}" for cell in grid[y])
            lines.append(f"Row {y} | {row_str}")

        # Compact status summary underneath the map
        aisle_info = ", ".join(
            f"{k}={v}" for k, v in self.aisle_statuses.items()
        )
        dock_info = ", ".join(
            f"{k}={v}" for k, v in self.dock_statuses.items()
        )
        agv_info = " | ".join(
            f"{name}: {self.agv_states.get(name, '?')} "
            f"({self.agv_batteries.get(name, 0):.0f}%, pos={self.agv_positions.get(name)})"
            for name in sorted(self.agv_positions.keys())
        )
        lines.append(f"Aisles : {aisle_info}")
        lines.append(f"Docks  : {dock_info}")
        lines.append(f"Fleet  : {agv_info}")
        lines.append("-" * 60)
        return "\n".join(lines)
