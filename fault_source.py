"""Abrupt-process SQLite fault experiment and finite sparse offset model."""
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from recovery import TransactionalLedger

def child_fault(path,phase):
    """Used only in isolated lab DB; a real SIGKILL without Python cleanup."""
    if phase not in ("before_commit","after_commit"):
        raise ValueError("unknown phase")
    con=sqlite3.connect(path)
    con.execute("BEGIN IMMEDIATE")
    con.execute("INSERT INTO effects VALUES (?,?)",("e0",10))
    con.execute("INSERT INTO receipts VALUES (?,?,?,?)",("A",0,"e0",10))
    con.execute("INSERT INTO progress VALUES (?,?)",("A",1))
    if phase=="after_commit":
        con.commit()
    os.kill(os.getpid(),signal.SIGKILL)

def run_crash_case(path,phase):
    if phase not in ("before_commit","after_commit"):
        raise ValueError("unknown phase")
    path=Path(path)
    if path.exists():
        raise ValueError("fresh isolated path required")
    ledger=TransactionalLedger(path)
    result=subprocess.run([sys.executable,str(Path(__file__).resolve()),"child",
                           str(path),phase],capture_output=True,text=True,timeout=10,
                           env={**os.environ,"PYTHONDONTWRITEBYTECODE":"1"})
    if result.returncode!=-signal.SIGKILL:
        raise RuntimeError(f"fault child did not receive SIGKILL: {result.returncode}")
    recovered=TransactionalLedger(path)
    before=recovered.inspect("A")
    status=recovered.apply("A",0,"e0",10)
    return result.returncode,before,status,recovered.inspect("A")

@dataclass(frozen=True)
class LogRecord:
    offset:int
    key:str
    amount:int
    kind:str="plain"

class SparseLog:
    """Finite, synthetic Kafka-inspired visibility; not broker implementation.
    start/end are positions; end and stable_end are exclusive.
    """
    def __init__(self,start,end,records):
        if type(start) is not int or type(end) is not int or not 0<=start<=end:
            raise ValueError("invalid range")
        self.start,self.end=start,end
        self.records=tuple(sorted(records,key=lambda r:r.offset))
        offsets=[r.offset for r in self.records]
        if len(set(offsets))!=len(offsets) or any(type(o) is not int or not start<=o<end for o in offsets):
            raise ValueError("invalid record positions")
        if any(r.kind not in ("plain","committed","aborted","open","control") for r in self.records):
            raise ValueError("invalid record class")
        self.stable_end=min((r.offset for r in self.records if r.kind=="open"),default=end)
    def poll(self,position,limit,isolation="committed"):
        if type(position) is not int or not self.start<=position<=self.end:
            raise ValueError("position outside retained range")
        if type(limit) is not int or limit<=0:
            raise ValueError("positive integer limit required")
        if isolation not in ("committed","uncommitted"):
            raise ValueError("invalid isolation")
        stop=self.stable_end if isolation=="committed" else self.end
        if position>=stop:
            return (),position
        visible={"plain","committed"} if isolation=="committed" else {"plain","committed","aborted","open"}
        batch=[]
        for record in self.records:
            if position<=record.offset<stop and record.kind in visible:
                batch.append(record)
                if len(batch)==limit:
                    return tuple(batch),record.offset+1
        return tuple(batch),stop

def demo():
    with tempfile.TemporaryDirectory() as td:
        for phase in ("before_commit","after_commit"):
            print(phase,run_crash_case(Path(td)/(phase+".db"),phase))
    log=SparseLog(3,13,[LogRecord(3,"north",10),
        LogRecord(5,"north",999,"aborted"),LogRecord(6,"north",0,"control"),
        LogRecord(7,"north",20,"committed"),LogRecord(9,"north",40,"open"),
        LogRecord(11,"north",50)])
    records,next_position=log.poll(3,10)
    print("committed offsets:",[r.offset for r in records],"next:",next_position)
    records,next_position=log.poll(3,10,"uncommitted")
    print("uncommitted offsets:",[r.offset for r in records],"next:",next_position)

if __name__=="__main__":
    if len(sys.argv)>1 and sys.argv[1]=="child":
        child_fault(sys.argv[2],sys.argv[3])
    else:
        demo()
