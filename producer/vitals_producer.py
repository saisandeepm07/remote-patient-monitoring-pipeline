"""
vitals_producer.py  -  simulates home medical devices (smartwatch / heart monitor)

Each patient's device sends one vitals reading every second.
One patient (the first one, P00004) gets a heart-rate spike after 20 seconds to test alerts.

To test the pipeline, it sends some "messy" events on purpose, like real devices:
  ~2% missing patient_id          -> pipeline should REJECT
  ~2% impossible heart rate (-1)  -> pipeline should REJECT
  ~3% sent twice (same event_id)  -> pipeline should DE-DUPLICATE

Usage:
  python vitals_producer.py                                # small test: 5 patients, 30 s, prints every event (free)
  python vitals_producer.py --patients 2000 --seconds 600  # HUGE: 2,000 events/sec for 10 minutes (dry run)
  python vitals_producer.py --patients 2000 --seconds 600 --send   # send to Kinesis

Options:
  --patients N   number of monitored patients (= events per second). Default 5
  --seconds  N   how long to run. Default 30
  --send         send to Kinesis stream 'healthcare-vitals' (otherwise dry run)
"""
import json
import random
import sys
import time
import uuid
from datetime import datetime, timezone


def arg(name, default):
    return int(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


STREAM_NAME = "healthcare-vitals"
SEND = "--send" in sys.argv
N_PATIENTS = arg("--patients", 5)
SECONDS = arg("--seconds", 30)
VERBOSE = N_PATIENTS <= 10          # small runs print every event; big runs print a summary per second
SPIKE_PATIENT = "P00004"
WARDS = ["Post-op Cardiac", "Post-op Ortho", "Post-op General", "Heart Failure", "COPD"]

random.seed(42)
PATIENTS = [(f"P{i:05d}", random.choice(WARDS), random.randint(65, 95)) for i in range(1, N_PATIENTS + 1)]
random.seed()

kinesis = None
if SEND:
    import boto3
    kinesis = boto3.client("kinesis")


def make_reading(patient_id, ward, base_hr, second, now):
    heart_rate = base_hr + random.randint(-4, 4)
    if patient_id == SPIKE_PATIENT and second >= 20:        # emergency simulation
        heart_rate = random.randint(145, 165)
    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": "vitals",
        "patient_id": patient_id,
        "program": ward,
        "heart_rate": heart_rate,
        "spo2": random.randint(94, 99),
        "bp_systolic": random.randint(110, 135),
        "bp_diastolic": random.randint(70, 88),
        "event_time": now,
    }
    roll = random.random()
    if roll < 0.02:
        event["patient_id"] = None
        event["_problem"] = "missing_patient_id"
    elif roll < 0.04:
        event["heart_rate"] = -1
        event["_problem"] = "invalid_heart_rate"
    return event


def send(batch):
    """Kinesis accepts max 500 records per call, so send in chunks. Returns number accepted."""
    ok = 0
    for i in range(0, len(batch), 500):
        chunk = batch[i:i + 500]
        records = [{"Data": json.dumps({k: v for k, v in r.items() if k != "_problem"}).encode(),
                    "PartitionKey": r["patient_id"] or "unknown"} for r in chunk]
        for attempt in range(5):                              # retry throttled records
            resp = kinesis.put_records(StreamName=STREAM_NAME, Records=records)
            failed = [rec for rec, res in zip(records, resp["Records"]) if "ErrorCode" in res]
            ok += len(records) - len(failed)
            if not failed:
                break
            records = failed
            time.sleep(0.2 * (attempt + 1))
    return ok


print(f"Mode: {'SEND to Kinesis stream ' + STREAM_NAME if SEND else 'DRY RUN (nothing sent)'}")
print(f"{N_PATIENTS:,} patients x {SECONDS} seconds = ~{N_PATIENTS * SECONDS:,} readings "
      f"(~{N_PATIENTS:,} events/second)\n")

created = sent = high = 0
problems = {"missing_patient_id": 0, "invalid_heart_rate": 0, "duplicate": 0}
start = time.time()

for second in range(SECONDS):
    tick = time.time()
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    batch = [make_reading(pid, w, hr, second, now) for pid, w, hr in PATIENTS]
    batch += [dict(r, _problem="duplicate") for r in batch if random.random() < 0.03]
    random.shuffle(batch) if not VERBOSE else None

    if SEND:
        sent += send(batch)

    created += len(batch)
    sec_high = 0
    for r in batch:
        if r.get("_problem"):
            problems[r["_problem"]] += 1
        if r["heart_rate"] > 140:
            sec_high += 1
        if VERBOSE:
            flag = "  <-- HIGH!" if r["heart_rate"] > 140 else ""
            if r.get("_problem"):
                flag = f"  <-- BAD on purpose: {r['_problem']}"
            print(f'{r["event_time"]}  {str(r["patient_id"]):<6} {r["program"]:<16} '
                  f'HR={r["heart_rate"]:>3}  SpO2={r["spo2"]}%{flag}')
    high += sec_high
    if VERBOSE:
        print("-" * 75)
    else:
        rate = created / max(time.time() - start, 0.001)
        print(f"[{second + 1:>4}/{SECONDS}s] events so far: {created:>10,}  "
              f"rate: {rate:>7,.0f}/sec  high-HR this second: {sec_high}"
              + (f"  sent: {sent:,}" if SEND else ""))

    time.sleep(max(0, 1 - (time.time() - tick)))              # keep a steady 1 reading/sec/patient

elapsed = time.time() - start
print(f"\nDone in {elapsed:.0f}s. Events created: {created:,}"
      + (f", accepted by Kinesis: {sent:,}" if SEND else " (dry run, nothing sent)"))
print(f"Messy events on purpose: {problems}")
print(f"Expected after cleaning: {created - sum(problems.values()):,} good events")
