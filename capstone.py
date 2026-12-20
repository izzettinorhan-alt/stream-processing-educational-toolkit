"""Finite SQLite capstone: deduplicated event-time windows and restart.

Synthetic contiguous source positions, explicit exclusive progress frontier.
Reference assignment is supplied upstream as immutable district. No native engine.
"""
import json
import sqlite3
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass(frozen=True)
class Input:
    kind: str
    stamp: int
    id: str = ""
    district: str = ""
    wh: int = 0

    def __post_init__(self):
        if type(self.stamp) is not int or self.stamp < 0:
            raise ValueError("nonnegative integer timestamp required")
        if self.kind == "event":
            if not self.id or not self.district or type(self.wh) is not int or self.wh < 0:
                raise ValueError("invalid observation")
        elif self.kind == "frontier":
            if self.id or self.district or self.wh != 0:
                raise ValueError("invalid frontier control")
        else:
            raise ValueError("invalid input kind")


class LostAck(RuntimeError):
    pass


class Capstone:
    WIDTH, GRACE = 10, 3

    def __init__(self, path):
        self.path = path
        with sqlite3.connect(path) as c:
            c.executescript("""
                CREATE TABLE IF NOT EXISTS progress (id INTEGER PRIMARY KEY CHECK(id=1),
                    pos INTEGER NOT NULL, frontier INTEGER);
                INSERT OR IGNORE INTO progress VALUES (1,0,NULL);
                CREATE TABLE IF NOT EXISTS receipts (pos INTEGER PRIMARY KEY, payload TEXT NOT NULL,
                    status TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS identities (id TEXT PRIMARY KEY, payload TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS windows (district TEXT, start INTEGER, wh INTEGER NOT NULL,
                    PRIMARY KEY(district,start));
                CREATE TABLE IF NOT EXISTS finalized (district TEXT, start INTEGER, wh INTEGER NOT NULL,
                    PRIMARY KEY(district,start));
            """)

    def apply(self, position, item, fail=None):
        if type(position) is not int or position < 0 or fail not in (None,"before","after"):
            raise ValueError("invalid position or failure mode")
        payload = json.dumps(asdict(item), sort_keys=True, separators=(",",":"))
        c = sqlite3.connect(self.path)
        try:
            c.execute("BEGIN IMMEDIATE")
            pos, frontier = c.execute("SELECT pos,frontier FROM progress WHERE id=1").fetchone()
            if position < pos:
                old = c.execute("SELECT payload FROM receipts WHERE pos=?", (position,)).fetchone()
                if old != (payload,):
                    raise ValueError("receipt conflict")
                c.commit()
                return "replayed"
            if position != pos:
                raise ValueError("position gap")
            if item.kind == "event":
                old = c.execute("SELECT payload FROM identities WHERE id=?", (item.id,)).fetchone()
                if old is not None:
                    if old != (payload,):
                        raise ValueError("identity conflict")
                    status = "duplicate"
                else:
                    c.execute("INSERT INTO identities VALUES (?,?)",(item.id,payload))
                    start = item.stamp // self.WIDTH * self.WIDTH
                    if frontier is not None and frontier >= start+self.WIDTH+self.GRACE:
                        status = "late"
                    else:
                        status = "accepted"
                        c.execute("INSERT INTO windows VALUES (?,?,?) ON CONFLICT(district,start) "
                                  "DO UPDATE SET wh=wh+excluded.wh",(item.district,start,item.wh))
            else:
                if frontier is not None and item.stamp < frontier:
                    raise ValueError("frontier regression")
                frontier = item.stamp
                cutoff = frontier-self.WIDTH-self.GRACE
                c.execute("INSERT INTO finalized SELECT district,start,wh FROM windows WHERE start<=?",
                          (cutoff,))
                c.execute("DELETE FROM windows WHERE start<=?",(cutoff,))
                status = "frontier"
            c.execute("INSERT INTO receipts VALUES (?,?,?)",(position,payload,status))
            c.execute("UPDATE progress SET pos=?,frontier=? WHERE id=1",(pos+1,frontier))
            if fail == "before":
                raise LostAck("before commit")
            c.commit()
            if fail == "after":
                raise LostAck("after commit")
            return status
        finally:
            c.close()

    def inspect(self):
        with sqlite3.connect(self.path) as c:
            pos, frontier = c.execute("SELECT pos,frontier FROM progress").fetchone()
            return {
                "position": pos, "frontier": frontier,
                "final": c.execute("SELECT * FROM finalized ORDER BY district,start").fetchall(),
                "pending": c.execute("SELECT * FROM windows ORDER BY district,start").fetchall(),
                "statuses": c.execute("SELECT status,COUNT(*) FROM receipts GROUP BY status ORDER BY status").fetchall(),
            }


FIXTURE = (
    Input("event",2,"e1","north",20),
    Input("event",10,"e2","north",7),
    Input("event",8,"e3","north",35),
    Input("event",2,"e1","north",20),
    Input("event",4,"e4","south",9),
    Input("frontier",13),
    Input("event",9,"e5","north",99),
    Input("event",11,"e6","south",6),
    Input("frontier",23),
)


def run(path, fail_index=None, fail_mode=None):
    for i, item in enumerate(FIXTURE):
        try:
            Capstone(path).apply(i,item,fail_mode if i == fail_index else None)
        except LostAck:
            Capstone(path).apply(i,item)
    return Capstone(path).inspect()


def demo():
    with tempfile.TemporaryDirectory() as d:
        p = Path(d)
        clean = run(p/"clean.db")
        print("clean:", clean)
        for i in (2,5):
            for mode in ("before","after"):
                result = run(p/f"{i}-{mode}.db",i,mode)
                print("recovered",i,mode,result == clean)


if __name__ == "__main__":
    demo()
