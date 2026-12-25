"""Local, single-writer checkpoint for committed immutable batch directories."""
from __future__ import annotations
import json
import os
from pathlib import Path
from datetime import date

def read_state(path: Path, cutoff: str) -> dict:
    date.fromisoformat(cutoff)
    if not path.exists():
        return {"version": 1, "cutoff": cutoff, "last_successful_order_date": None, "batches": []}
    state=json.loads(path.read_text(encoding="utf-8"))
    if state.get("version") != 1 or state.get("cutoff") != cutoff:
        raise ValueError("Checkpoint version or cutoff changed; use a new output root.")
    ids=[b["batch_id"] for b in state["batches"]]
    if ids not in ([], ["batch1"], ["batch1", "batch2"]):
        raise ValueError("Unexpected or duplicate committed batch IDs.")
    if any(b["rows"] <= 0 or not b["max_order_date"] for b in state["batches"]):
        raise ValueError("Invalid committed batch metadata.")
    dates=[date.fromisoformat(b["max_order_date"]) for b in state["batches"]]
    if dates != sorted(set(dates)) or (dates and dates[0] > date.fromisoformat(cutoff)):
        raise ValueError("Invalid batch watermark ordering.")
    if len(dates)==2 and dates[1] <= date.fromisoformat(cutoff):
        raise ValueError("Batch 2 watermark must exceed cutoff.")
    expected=dates[-1].isoformat() if dates else None
    if state.get("last_successful_order_date") != expected:
        raise ValueError("Checkpoint watermark does not match committed batches.")
    return state

def commit_state(path: Path, state: dict, batch_id: str, rows: int, max_date: str) -> dict:
    expected_id=("batch1","batch2")[len(state["batches"])] if len(state["batches"])<2 else None
    if batch_id != expected_id or rows <= 0: raise ValueError("Invalid batch commit.")
    day=date.fromisoformat(max_date)
    cutoff=date.fromisoformat(state["cutoff"])
    previous=state["last_successful_order_date"]
    if (previous and day<=date.fromisoformat(previous)) or (batch_id=="batch1" and day>cutoff) or (batch_id=="batch2" and day<=cutoff):
        raise ValueError("Invalid batch watermark.")
    next_state={**state,"last_successful_order_date":max_date,"batches":[*state["batches"],{"batch_id":batch_id,"rows":rows,"max_order_date":max_date}]}
    path.parent.mkdir(parents=True,exist_ok=True)
    temp=path.with_suffix(".tmp")
    with temp.open("w",encoding="utf-8") as stream:
        json.dump(next_state,stream,indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temp,path)
    return next_state
