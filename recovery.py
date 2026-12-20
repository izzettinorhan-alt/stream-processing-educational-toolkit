"""Finite replay, verified snapshot file, and local SQLite commit lab."""
import hashlib
import json
import os
import sqlite3
import tempfile
from pathlib import Path
from checkpoint_lab import Snapshot, AlignedSum

def canonical(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode("utf-8")

def write_snapshot(path,snapshot,operator="district-sum",schema=1):
    path=Path(path)
    payload={"operator":operator,"schema":schema,"checkpoint":snapshot.checkpoint,
             "total":snapshot.total,"next_positions":dict(snapshot.next_positions)}
    envelope={"payload":payload,"sha256":hashlib.sha256(canonical(payload)).hexdigest()}
    temporary=None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as f:
            temporary=Path(f.name)
            f.write(canonical(envelope))
            f.flush()
            os.fsync(f.fileno())
        os.replace(temporary,path)
        temporary=None
        fd=os.open(path.parent,os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)

def read_snapshot(path,operator="district-sum",schema=1):
    envelope=json.loads(Path(path).read_bytes())
    payload=envelope["payload"]
    if hashlib.sha256(canonical(payload)).hexdigest()!=envelope["sha256"]:
        raise ValueError("snapshot digest mismatch")
    if payload["operator"]!=operator or payload["schema"]!=schema:
        raise ValueError("snapshot compatibility mismatch")
    positions=payload["next_positions"]
    checkpoint,total=payload["checkpoint"],payload["total"]
    if (not isinstance(positions,dict) or not positions or
        any(not isinstance(k,str) or not k or type(v) is not int or v<0
            for k,v in positions.items()) or
        type(checkpoint) is not int or checkpoint<=0 or type(total) is not int):
        raise ValueError("invalid snapshot payload")
    return Snapshot(checkpoint,total,tuple(sorted(positions.items())))

def replay_suffix(snapshot,logs):
    """Logs map channel to (base offset, contiguous list of integer values)."""
    positions=dict(snapshot.next_positions)
    if set(logs)!=set(positions):
        raise ValueError("channel set mismatch")
    for channel,position in positions.items():
        base,records=logs[channel]
        if type(base) is not int or base<0 or not base<=position<=base+len(records):
            raise ValueError("requested replay position unavailable")
    op=AlignedSum.restore(snapshot)
    for channel in sorted(logs):
        base,records=logs[channel]
        for offset in range(positions[channel],base+len(records)):
            op.record(channel,offset,records[offset-base])
    return op.total

class InjectedFailure(RuntimeError):
    pass

class TransactionalLedger:
    """SQLite local single-database transaction coupling offset and effect."""
    def __init__(self,path):
        self.path=str(path)
        con=sqlite3.connect(self.path)
        try:
            con.executescript("""
                CREATE TABLE IF NOT EXISTS progress(
                    stream TEXT PRIMARY KEY, next_offset INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS receipts(
                    stream TEXT NOT NULL, offset INTEGER NOT NULL,
                    effect_id TEXT NOT NULL, amount INTEGER NOT NULL,
                    PRIMARY KEY(stream,offset));
                CREATE TABLE IF NOT EXISTS effects(
                    effect_id TEXT PRIMARY KEY, amount INTEGER NOT NULL);
            """)
            con.commit()
        finally:
            con.close()

    def apply(self,stream,offset,effect_id,amount,fail=None):
        if not isinstance(stream,str) or not stream or not isinstance(effect_id,str) or not effect_id:
            raise ValueError("nonempty stream and effect identity required")
        if type(offset) is not int or offset<0 or type(amount) is not int:
            raise ValueError("nonnegative integer offset and integer amount required")
        if fail not in (None,"after_effect","after_commit"):
            raise ValueError("unknown failpoint")
        con=sqlite3.connect(self.path)
        try:
            con.execute("BEGIN IMMEDIATE")
            row=con.execute("SELECT next_offset FROM progress WHERE stream=?",(stream,)).fetchone()
            expected=row[0] if row else 0
            if offset<expected:
                previous=con.execute("SELECT effect_id,amount FROM receipts WHERE stream=? AND offset=?",
                                     (stream,offset)).fetchone()
                if previous!=(effect_id,amount):
                    raise ValueError("receipt conflict")
                con.commit()
                return "replayed"
            if offset!=expected:
                raise ValueError("offset gap")
            old=con.execute("SELECT amount FROM effects WHERE effect_id=?",(effect_id,)).fetchone()
            if old is not None and old[0]!=amount:
                raise ValueError("effect identity conflict")
            if old is None:
                con.execute("INSERT INTO effects VALUES (?,?)",(effect_id,amount))
            if fail=="after_effect":
                raise InjectedFailure("before commit")
            con.execute("INSERT INTO receipts VALUES (?,?,?,?)",(stream,offset,effect_id,amount))
            con.execute("INSERT INTO progress VALUES (?,?) ON CONFLICT(stream) DO UPDATE SET next_offset=excluded.next_offset",
                        (stream,offset+1))
            con.commit()
            if fail=="after_commit":
                raise InjectedFailure("after commit before acknowledgement")
            return "accepted" if old is None else "duplicate_effect"
        except BaseException:
            con.rollback()
            raise
        finally:
            con.close()

    def inspect(self,stream):
        con=sqlite3.connect(self.path)
        try:
            row=con.execute("SELECT next_offset FROM progress WHERE stream=?",(stream,)).fetchone()
            count,total=con.execute("SELECT COUNT(*),COALESCE(SUM(amount),0) FROM effects").fetchone()
            return row[0] if row else 0,count,total
        finally:
            con.close()

def demo():
    with tempfile.TemporaryDirectory() as td:
        snap=Snapshot(1,30,(("A",1),("B",1)))
        path=Path(td)/"snapshot.json"
        write_snapshot(path,snap)
        restored=read_snapshot(path)
        print("verified restart:",replay_suffix(restored,{"A":(0,[10,100]),"B":(0,[20,200])}))
        db=Path(td)/"ledger.db"
        ledger=TransactionalLedger(db)
        try:
            ledger.apply("A",0,"e0",10,fail="after_effect")
        except InjectedFailure:
            print("before commit failure:",TransactionalLedger(db).inspect("A"))
        print("retry:",ledger.apply("A",0,"e0",10))
        try:
            ledger.apply("A",1,"e1",20,fail="after_commit")
        except InjectedFailure:
            print("lost acknowledgement:",TransactionalLedger(db).inspect("A"))
        print("replay:",ledger.apply("A",1,"e1",20))
        print("final:",TransactionalLedger(db).inspect("A"))

if __name__=="__main__":
    demo()
