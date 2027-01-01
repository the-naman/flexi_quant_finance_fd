"""5.14: synthetic FQF payment events to Kafka (run by .github/workflows/stream.yml in GitHub Actions).
Writes as the Kafka user lh_producer (write-only on fqf_payment_events_*); connection from the GitHub secrets
KAFKA_BOOTSTRAP, KAFKA_CA_CERT, KAFKA_PRODUCER_PASSWORD. No personal data: loan_ref is synthetic, and customer_ref is
the pseudonym of a real FQF customer id of the same environment (33a, src/lh/payref.py): the customers the simulator
has sent up to yesterday (IST), rebuilt from the same deterministic world, so BHG can put the payments into the group
view. The real id never leaves this script.
Each run also plants the cases the pipeline must handle: a failure burst (velocity alert), duplicates, a 2-hours-late
event and one broken message. 30a: a scheduled or timed send plants the burst only in the IST hours of
config/stream.yml producer.burst_hours_ist (2 velocity alerts a day per env, not 8); a send by hand always plants it.
Prints counts only.  python -m stream.producer --env test [--events 300] [--dry-run] [--at 2026-11-18T02:34:00Z]"""

import argparse
import json
import os
import random
import sys
import uuid
from datetime import UTC, datetime, timedelta
import yaml

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))
from lh import payref  # noqa: E402 (standard library and yaml only)
from simulator.world import World  # noqa: E402 (deterministic world, standard library only)

p = argparse.ArgumentParser()
p.add_argument("--env", required=True, choices=["dev", "test", "prod"])
p.add_argument("--events", type=int)
p.add_argument("--dry-run", action="store_true")
p.add_argument("--scheduled", action="store_true")
p.add_argument("--at", help="pretend the send happens at this UTC time (tests and dry runs)")
a = p.parse_args()
with open("config/stream.yml") as f:
    scfg = yaml.safe_load(f)
if a.scheduled and not scfg["producer"]["live"].get(a.env):
    print(f"{a.env}: scheduled sends are off (config/stream.yml producer.live)")
    sys.exit(0)
n = a.events or scfg["producer"]["events"]
now = (datetime.fromisoformat(a.at.replace("Z", "+00:00")) if a.at else datetime.now(UTC)).replace(microsecond=0)
hour_ist = (now + timedelta(hours=5, minutes=30)).hour
plant = not a.scheduled or hour_ist in scfg["producer"].get("burst_hours_ist", range(24))
rnd = random.Random()


def real_customers(env, day):
    """Ids of the FQF customers the simulator has sent up to `day` and not deleted, in a fixed order."""
    last = {}
    for row in sorted(World(env, day).build().rows["customers"], key=lambda r: r["_emit"]):
        last[row["Id"]] = row  # the newest version of each id wins
    return sorted(i for i, row in last.items() if row.get("IsDeleted") != "true")


yesterday_ist = (now + timedelta(hours=5, minutes=30)).date() - timedelta(days=1)
rule = payref.rule()
refs = [payref.ref(cid, rule) for cid in real_customers(a.env, yesterday_ist)]
if not refs:
    sys.exit(f"{a.env}: no FQF customer up to {yesterday_ist} in the simulator world")
METHODS, REASONS = (
    ["upi", "card", "netbanking", "nach"],
    ["insufficient_funds", "bank_down", "limit_exceeded", "otp_failed"],
)


def event(cust=None, status=None, ts=None):
    status = status or ("failed" if rnd.random() < 0.08 else "success")
    return {
        "event_id": uuid.uuid4().hex,
        "event_ts": (ts or now - timedelta(seconds=rnd.randint(0, 600))).isoformat(),
        "customer_ref": cust or rnd.choice(refs),
        "loan_ref": f"SL{rnd.randint(1, 900):04d}",
        "amount_paise": rnd.randint(50, 500) * 1000,
        "status": status,
        "method": rnd.choice(METHODS),
        "reason": rnd.choice(REASONS) if status == "failed" else None,
    }


msgs = [event() for _ in range(n)]
if plant:
    burst = rnd.choice(refs)  # one customer fails 4 times in 40 seconds,
    start = now.replace(minute=now.minute - now.minute % 10, second=0)  # all inside the current 10-minute window
    msgs += [event(burst, "failed", start + timedelta(seconds=10 * k)) for k in range(4)]
msgs += [dict(m) for m in rnd.sample(msgs, 3)]  # the same event sent again (duplicates)
msgs.append(event(ts=now - timedelta(hours=2)))  # far too late: must be dropped
msgs.append("{broken message")  # not an event: stays in Bronze only
print(
    f"{a.env}: {len(msgs)} messages ({n} events, {4 if plant else 'no'} burst, 3 duplicates, 1 late, 1 broken)"
    f" for {len(refs)} real customers up to {yesterday_ist}"
)
if a.dry_run:
    print("(dry run: nothing sent)")
    sys.exit(0)

from confluent_kafka import Producer  # noqa: E402 (only needed when sending)

prod = Producer(
    {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "SCRAM-SHA-256",
        "sasl.username": scfg["producer_user"],
        "sasl.password": os.environ["KAFKA_PRODUCER_PASSWORD"],
        "ssl.ca.pem": os.environ["KAFKA_CA_CERT"],
        "acks": "all",
        "enable.idempotence": True,
    }
)
errors = []
topic = scfg["topic"].format(env=a.env)
for m in msgs:
    key = (m.get("customer_ref") if isinstance(m, dict) else "broken").encode()
    prod.produce(
        topic,
        key=key,
        value=(json.dumps(m) if isinstance(m, dict) else m).encode(),
        on_delivery=lambda err, _msg: err and errors.append(str(err)),
    )
    prod.poll(0)
left = prod.flush(30)
if errors or left:
    sys.exit(f"{len(errors)} messages failed, {left} not delivered: {errors[:1]}")
print(f"sent {len(msgs)} messages to {topic}")
