"""SQLite-backed finite protocol oracle, not a Flink/Kafka transaction."""
import sqlite3
import tempfile
from pathlib import Path


class EpochStore:
    """Serial, single-writer, contiguous synthetic source positions.

    Prepare, completion decision and publication are separate SQL commits.
    Recovery reads the last decision and resolves pending output.
    """
    def __init__(self, path):
        self.path = path
        with sqlite3.connect(path) as c:
            c.executescript("""
                CREATE TABLE IF NOT EXISTS checkpoint (
                    epoch INTEGER PRIMARY KEY, position INTEGER NOT NULL,
                    total INTEGER NOT NULL, completed INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS output (
                    epoch INTEGER PRIMARY KEY, total INTEGER NOT NULL);
                INSERT OR IGNORE INTO checkpoint VALUES (0,0,0,1);
            """)

    def state(self):
        with sqlite3.connect(self.path) as c:
            return c.execute("SELECT epoch,position,total FROM checkpoint "
                             "WHERE completed=1 ORDER BY epoch DESC LIMIT 1").fetchone()

    def visible(self):
        with sqlite3.connect(self.path) as c:
            return c.execute("SELECT epoch,total FROM output ORDER BY epoch").fetchall()

    def prepare(self, epoch, records):
        """Records are (position, amount); caller supplies validated facts."""
        with sqlite3.connect(self.path) as c:
            c.execute("BEGIN IMMEDIATE")
            latest = c.execute("SELECT epoch,position,total,completed FROM "
                               "checkpoint ORDER BY epoch DESC LIMIT 1").fetchone()
            e, pos, total, completed = latest
            if not completed or epoch <= e:
                raise ValueError("pending epoch or non-increasing epoch")
            if e and not c.execute("SELECT 1 FROM output WHERE epoch=?",(e,)).fetchone():
                raise ValueError("prior output not resolved")
            for offset, amount in records:
                if offset != pos or type(amount) is not int:
                    raise ValueError("non-contiguous position or invalid amount")
                pos += 1
                total += amount
            c.execute("INSERT INTO checkpoint VALUES (?,?,?,0)",(epoch,pos,total))

    def complete(self, epoch):
        with sqlite3.connect(self.path) as c:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT completed FROM checkpoint WHERE epoch=?", (epoch,)).fetchone()
            if row is None or epoch == 0:
                raise ValueError("unknown or initial epoch")
            c.execute("UPDATE checkpoint SET completed=1 WHERE epoch=?", (epoch,))

    def publish(self, epoch):
        with sqlite3.connect(self.path) as c:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT total,completed FROM checkpoint WHERE epoch=?", (epoch,)).fetchone()
            if row is None or not row[1] or epoch == 0:
                raise ValueError("no completed decision")
            c.execute("INSERT OR IGNORE INTO output VALUES (?,?)",(epoch,row[0]))

    def recover(self):
        with sqlite3.connect(self.path) as c:
            c.execute("BEGIN IMMEDIATE")
            c.execute("DELETE FROM checkpoint WHERE completed=0")
            c.execute("INSERT OR IGNORE INTO output SELECT epoch,total FROM "
                      "checkpoint WHERE completed=1 AND epoch>0")
        return self.state()


def demo():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td)/"epoch.db"
        s = EpochStore(p)
        s.prepare(1, [(0,20)])
        print("prepared only:", EpochStore(p).recover(), s.visible())
        s.prepare(1, [(0,20)])
        s.complete(1)
        print("decision durable, output pending:", s.state(), s.visible())
        print("recovery publishes:", EpochStore(p).recover(), s.visible())
        s.prepare(2, [(1,35)])
        s.complete(2)
        s.publish(2)
        print("published and recovered:", EpochStore(p).recover(), s.visible())


if __name__ == "__main__":
    demo()
