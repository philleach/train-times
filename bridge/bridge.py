"""
Darwin → MQTT bridge.

Consumes the Darwin JSON/AVRO Kafka topic, filters for WAT→FNH services,
maintains a live state of upcoming departures, and publishes to MQTT
whenever the state changes.

Two Darwin message types are used:
  schedule — identifies which rids call at WAT and FNH (with scheduled times)
  TS       — provides live timing updates for those rids
"""

import json
import logging
import os
import signal
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime

import paho.mqtt.client as mqtt
from confluent_kafka import Consumer, KafkaError, TopicPartition

import config
import ldbsv
from darwin import (
    _SF_KEYS,
    split_pport,
    FARNHAM,
    WATRLMN,
    extract_dest_eta,
    extract_formation,
    extract_origin_departure,
    extract_schedules,
    extract_ts_update,
    parse_kafka_value,
)

DEBUG_RAW = os.environ.get("DEBUG_RAW", "").lower() in ("1", "true")

# Formations stream for the whole network; cap the per-direction cache of
# not-yet-confirmed formations so memory can't grow unbounded over a long run.
_FORMATION_CACHE_MAX = 2000

logging.basicConfig(
    level=logging.DEBUG if DEBUG_RAW else logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

# Darwin times (std/etd/eta) are railway-local — Europe/London. Compute "now" in
# that zone too, regardless of the host's clock, or a UTC server would be an hour
# off during BST and keep departed services on screen long after they've left.
try:
    from zoneinfo import ZoneInfo
    _LONDON: "ZoneInfo | None" = ZoneInfo("Europe/London")
except Exception:  # zoneinfo/tzdata unavailable — fall back to host local time
    _LONDON = None


def _now_mins() -> int:
    if _LONDON is not None:
        t = datetime.now(_LONDON)
        return t.hour * 60 + t.minute
    t = time.localtime()
    return t[3] * 60 + t[4]


def _hhmm_to_mins(hhmm: str) -> int:
    try:
        return int(hhmm[:2]) * 60 + int(hhmm[3:5])
    except Exception:
        return 0


def _mins_since(hhmm: str, now: int) -> int:
    """Minutes elapsed since the time-of-day `hhmm`, relative to `now` (also a
    minute-of-day). Handles the midnight wrap: a 23:50 departure read just after
    00:00 is treated as ~minutes ago, not ~24h in the future."""
    delta = now - _hhmm_to_mins(hhmm)
    if delta < -720:  # std is "yesterday" across the midnight boundary
        delta += 1440
    return delta


class Direction:
    """A single travel direction (e.g. WAT→FNH) with its own state and topic."""

    def __init__(self, name: str, origin: str, dest: str, topic: str,
                 origin_crs: str, dest_crs: str):
        self.name = name          # human label, e.g. "WAT→FNH"
        self.origin = origin      # origin tiploc
        self.dest = dest          # destination tiploc
        self.topic = topic        # MQTT topic
        self.calling_topic = topic + "/calling"  # next train's calling points
        self.alerts_topic = topic + "/alerts"    # network disruption messages
        self.origin_crs = origin_crs  # CRS codes for LDBSV board lookups
        self.dest_crs = dest_crs
        self.known_rids: set[str] = set()    # rids confirmed for this direction
        self.pending: dict[str, dict] = {}   # origin departures awaiting dest confirmation
        self.state: dict[str, dict] = {}     # rid -> train dict
        # rid -> {length, first}. SF messages can arrive before we know the rid
        # (or its schedule), so we cache every formation and apply it when the
        # service is confirmed. Bounded by _FORMATION_CACHE_MAX (see _cache_formation).
        self.formation: dict[str, dict] = {}
        self.last_published: str = ""
        self.last_calling: str = ""
        self.last_alerts: str = ""

    def _prune(self):
        now = _now_mins()
        stale = [
            rid for rid, t in self.state.items()
            if t.get("std") and _mins_since(t["std"], now) > 2
        ]
        for rid in stale:
            del self.state[rid]
            self.known_rids.discard(rid)
            self.formation.pop(rid, None)
            log.debug("[%s] Pruned departed service %s", self.name, rid)
        for rid in [
            rid for rid, t in self.pending.items()
            if t.get("std") and _mins_since(t["std"], now) > 2
        ]:
            del self.pending[rid]

    def _upcoming(self) -> list:
        self._prune()
        return sorted(self.state.values(), key=lambda t: t.get("std", "99:99"))[:6]

    def _cache_formation(self, rid: str, fields: dict):
        """Remember a formation, evicting oldest entries to stay bounded.

        Re-inserting moves the rid to the freshest position; entries for
        services we're actively tracking are kept (their data also lives in
        self.state, so evicting them would be harmless, but skipping them
        keeps the cache useful)."""
        self.formation.pop(rid, None)
        self.formation[rid] = fields
        if len(self.formation) <= _FORMATION_CACHE_MAX:
            return
        for old in list(self.formation):
            if old in self.state:
                continue
            del self.formation[old]
            if len(self.formation) <= _FORMATION_CACHE_MAX:
                break

    def publish(self, mqtt_client: mqtt.Client):
        trains = self._upcoming()
        payload = json.dumps(trains)
        if payload == self.last_published:
            return
        mqtt_client.publish(self.topic, payload, retain=True)
        self.last_published = payload
        n_len = sum(1 for t in trains if t.get("length"))
        log.info("[%s] Published %d trains (%d with coach count)", self.name, len(trains), n_len)

    def handle_schedules(self, pport: dict, mqtt_client: mqtt.Client):
        now = _now_mins()
        for sched in extract_schedules(pport, self.origin, self.dest):
            rid = sched["rid"]
            if rid in self.known_rids:
                continue
            if _mins_since(sched["std"], now) > 2:
                continue  # already departed
            self.known_rids.add(rid)
            self.state[rid] = {
                "rid": rid,
                "std": sched["std"],
                "etd": "On time",
                "platform": None,
                "cancelled": False,
                "eta_dest": sched["pta_dest"],
                **self.formation.get(rid, {}),
            }
            log.info("[%s] %s dep %s arr %s", self.name, rid, sched["std"], sched["pta_dest"])
            self.publish(mqtt_client)

    def handle_ts(self, pport: dict, mqtt_client: mqtt.Client):
        now = _now_mins()

        # Update services we already know about
        update = extract_ts_update(pport, self.known_rids, self.origin, self.dest)
        if update:
            rid = update.pop("rid")
            if rid in self.state:
                prev = dict(self.state[rid])
                self.state[rid].update(update)
                if self.state[rid] != prev:
                    t = self.state[rid]
                    log.info(
                        "[%s] %s  dep %s (%s)  arr %s  plt %s%s",
                        self.name, rid, t["std"], t["etd"], t.get("eta_dest", "?"),
                        t.get("platform", "?"), "  CANC" if t["cancelled"] else "",
                    )
                    self.publish(mqtt_client)

        # Track origin departures for services we don't have a schedule for
        dep = extract_origin_departure(pport, self.origin)
        if dep:
            rid = dep["rid"]
            if rid not in self.known_rids and rid not in self.pending:
                if _mins_since(dep["std"], now) <= 2:
                    self.pending[rid] = dep
                    log.debug("[%s] Pending departure: %s dep %s", self.name, rid, dep["std"])

        # Confirm pending services when the destination appears
        eta = extract_dest_eta(pport, self.dest)
        if eta:
            rid = eta["rid"]
            if rid in self.pending:
                self.known_rids.add(rid)
                self.state[rid] = {**self.pending.pop(rid), "eta_dest": eta["eta_dest"], **self.formation.get(rid, {})}
                log.info("[%s] Confirmed via TS: %s dep %s arr %s", self.name, rid, self.state[rid]["std"], eta["eta_dest"])
                self.publish(mqtt_client)
            elif rid in self.state:
                prev = dict(self.state[rid])
                self.state[rid]["eta_dest"] = eta["eta_dest"]
                if self.state[rid] != prev:
                    self.publish(mqtt_client)

    def handle_formation(self, pport: dict, mqtt_client: mqtt.Client):
        fo = extract_formation(pport)
        if not fo:
            if DEBUG_RAW and any(k in pport.get("uR", {}) for k in _SF_KEYS):
                log.debug("[%s] SF message present but not parsed: %s",
                          self.name, json.dumps(pport.get("uR", {}))[:300])
            return
        rid = fo["rid"]
        fields = {"length": fo["length"], "first": fo["first"]}
        # Cache every formation — it may arrive before we know the rid; the
        # schedule/TS that confirms the service later picks it up from here.
        self._cache_formation(rid, fields)
        if rid in self.state and {k: self.state[rid].get(k) for k in fields} != fields:
            self.state[rid].update(fields)
            log.info("[%s] %s formation: %d cars%s", self.name, rid,
                     fo["length"], f" ({fo['first']} first)" if fo["first"] else "")
            self.publish(mqtt_client)
        elif DEBUG_RAW:
            where = ("in-state" if rid in self.state else
                     "known" if rid in self.known_rids else
                     "pending" if rid in self.pending else "untracked")
            log.debug("[%s] cached formation rid=%s (%s) %d cars",
                      self.name, rid, where, fo["length"])

    def _merge_ldbsv_trains(self, board: dict) -> bool:
        """Darwin-outage fallback: add/refresh services straight from the LDBSV
        board. New rids join known_rids, so if Darwin comes back its TS updates
        carry on from here. Returns True if state changed."""
        now = _now_mins()
        changed = False
        for t in ldbsv.trains_from_board(board, self.dest_crs):
            rid = t["rid"]
            if rid in self.state:
                cur = self.state[rid]
                live = {k: v for k, v in t.items() if k not in ("rid", "std")}
                if any(cur.get(k) != v for k, v in live.items()):
                    cur.update(live)
                    changed = True
                continue
            if _mins_since(t["std"], now) > 2:
                continue  # already departed
            self.known_rids.add(rid)
            self.pending.pop(rid, None)
            self.state[rid] = {**t, **self.formation.get(rid, {})}
            log.info("[%s] %s dep %s arr %s (from LDBSV)",
                     self.name, rid, t["std"], t["eta_dest"])
            changed = True
        return changed

    def enrich_from_ldbsv(self, mqtt_client: mqtt.Client, darwin_stale: bool = False):
        """From one LDBSV board fetch: (1) if Darwin has gone quiet, take the
        departures themselves from the board, (2) fill coach counts for tracked
        services Darwin hasn't given a formation, and (3) publish the next
        train's calling points. LDBSV confirms formation only near departure,
        so this is polled periodically. No-op without a key; never raises."""
        if not config.LDBSV_KEY:
            return
        board = ldbsv.board(self.origin_crs, self.dest_crs,
                            config.LDBSV_KEY, config.LDBSV_BASE_URL)
        if not board:
            return

        changed = self._merge_ldbsv_trains(board) if darwin_stale else False
        for rid, fo in ldbsv.formations_from_board(board).items():
            t = self.state.get(rid)
            if not t or t.get("length"):
                continue  # not tracked, or Darwin already supplied a length
            fields = {"length": fo["length"]}
            if fo.get("first"):  # board usually lacks per-coach class
                fields["first"] = fo["first"]
            t.update(fields)
            self._cache_formation(rid, {**self.formation.get(rid, {}), **fields})
            log.info("[%s] %s LDBSV formation: %d cars", self.name, rid, fo["length"])
            changed = True

        # Delay/cancel reasons: set for affected services, clear when recovered.
        reasons = ldbsv.reasons_from_board(board, _REASON_MAP)
        for rid in list(self.state):
            new = reasons.get(rid)
            if new != self.state[rid].get("reason"):
                if new:
                    self.state[rid]["reason"] = new
                else:
                    self.state[rid].pop("reason", None)
                changed = True

        if changed:
            self.publish(mqtt_client)

        self._publish_calling(board, mqtt_client)
        self._publish_alerts(board, mqtt_client)

    def _publish_alerts(self, board: dict, mqtt_client: mqtt.Client):
        """Publish network disruption messages (retained) for the banner."""
        msgs = ldbsv.nrcc_messages_from_board(board)
        payload = json.dumps(msgs)
        if payload == self.last_alerts:
            return
        mqtt_client.publish(self.alerts_topic, payload, retain=True)
        self.last_alerts = payload
        log.info("[%s] Published %d disruption message(s)", self.name, len(msgs))

    def _publish_calling(self, board: dict, mqtt_client: mqtt.Client):
        """Publish the next train's calling points (retained) for the B-button
        view. Deduped so unchanged times don't republish."""
        trains = self._upcoming()
        if not trains:
            return
        nxt = trains[0]
        stops = ldbsv.calling_for_rid(board, nxt["rid"], self.dest_crs)
        payload = json.dumps({"rid": nxt["rid"], "std": nxt.get("std"), "stops": stops})
        if payload == self.last_calling:
            return
        mqtt_client.publish(self.calling_topic, payload, retain=True)
        self.last_calling = payload
        log.info("[%s] Published calling points for %s (%d stops)",
                 self.name, nxt["rid"], len(stops))


_TFL_URL = "https://api.tfl.gov.uk/Line/waterloo-city/Status"
_HEARTBEAT_INTERVAL = 30   # publish a heartbeat this often so the Pico knows the feed is live
_WC_EVERY_N_TICKS = 2      # poll TfL once every N heartbeats (~60s)
_LDBSV_INTERVAL = 60       # how often to top up coach counts from LDBSV
_PRUNE_INTERVAL = 15       # how often to drop departed services from the board
# The full-network Push Port normally delivers many messages a minute. If none
# arrive for this long, treat Darwin as down: warn, and build departures from
# the LDBSV board instead (see Direction._merge_ldbsv_trains).
_DARWIN_STALE_SECS = int(os.getenv("DARWIN_STALE_SECS", "600"))
# On startup, rewind this many hours to rebuild state. Replaying the whole day of
# the full-network Push Port is far too slow and re-runs on every restart; a few
# hours is enough to repopulate the next departures (via schedules and the live-TS
# pending path). Override with REPLAY_HOURS if needed.
_REPLAY_HOURS = int(os.getenv("REPLAY_HOURS", "3"))
_REASON_MAP: dict = {}     # delay/cancel reason code -> text, loaded at startup


def _fetch_wc_status() -> tuple[str, str] | None:
    """Return (status, reason) for the Waterloo & City line, or None on failure."""
    try:
        req = urllib.request.Request(_TFL_URL, headers={"User-Agent": "train-times-bridge/1.0"})
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read())
        ls = data[0]["lineStatuses"][0]
        status = ls["statusSeverityDescription"]
        reason = ls.get("reason", "") or ""
        # TfL reasons are prefixed with the line name; strip it for brevity
        if reason.startswith("Waterloo & City Line: "):
            reason = reason[len("Waterloo & City Line: "):]
        return status, reason
    except Exception as e:
        log.warning("TfL W&C status fetch failed: %s", e)
        return None


def _publish_wc(mqtt_client: mqtt.Client, status: str, reason: str):
    payload = json.dumps({"status": status, "reason": reason})
    mqtt_client.publish(config.MQTT_WC_TOPIC, payload, retain=True)


def _background_poller(mqtt_client: mqtt.Client, stop: threading.Event):
    """Emit a periodic heartbeat (so the Pico can tell the feed is live) and
    poll the W&C line status on a slower cadence."""
    last_published = ""
    ticks = 0
    while not stop.wait(_HEARTBEAT_INTERVAL):
        mqtt_client.publish(config.MQTT_HEARTBEAT_TOPIC, b"1")
        ticks += 1
        if ticks % _WC_EVERY_N_TICKS != 0:
            continue
        result = _fetch_wc_status()
        if result is None:
            continue
        status, reason = result
        key = status + "|" + reason
        if key != last_published:
            _publish_wc(mqtt_client, status, reason)
            last_published = key
            log.info("W&C line status: %s%s", status, f" — {reason}" if reason else "")


def _make_consumer() -> Consumer:
    return Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": config.KAFKA_API_KEY,
        "sasl.password": config.KAFKA_API_SECRET,
        "group.id": config.KAFKA_GROUP_ID,
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    })


def _seek_back(consumer: Consumer, topic: str, hours: int):
    """Seek all partitions back `hours` hours so we rebuild recent state."""
    since_ms = int(time.time() * 1000) - hours * 3600 * 1000
    metadata = consumer.list_topics(topic, timeout=10)
    partitions = [
        TopicPartition(topic, p, since_ms)
        for p in metadata.topics[topic].partitions
    ]
    offsets = consumer.offsets_for_times(partitions, timeout=10)
    seeked = 0
    for tp in offsets:
        if tp.offset >= 0:
            consumer.seek(tp)
            seeked += 1
    log.info("Seeked back %dh across %d partition(s)", hours, seeked)


def _make_mqtt() -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    if config.MQTT_TLS:
        client.tls_set()
    client.username_pw_set(config.MQTT_USER, config.MQTT_PASSWORD)
    client.reconnect_delay_set(min_delay=5, max_delay=60)
    client.connect(config.MQTT_HOST, config.MQTT_PORT, keepalive=60)
    client.loop_start()
    return client


def _handle_term(signum, frame):
    # Turn SIGTERM (systemctl stop/restart) into a KeyboardInterrupt so run()'s
    # finally closes the consumer cleanly — otherwise it never leaves the Kafka
    # group, and the next start waits out a long rebalance.
    raise KeyboardInterrupt


def run():
    signal.signal(signal.SIGTERM, _handle_term)

    consumer = _make_consumer()
    consumer.subscribe([config.KAFKA_TOPIC])
    log.info("Subscribed to Kafka topic: %s", config.KAFKA_TOPIC)

    mqtt_client = _make_mqtt()
    log.info("Connected to MQTT at %s:%s", config.MQTT_HOST, config.MQTT_PORT)

    global _REASON_MAP
    if config.LDBSV_KEY:
        _REASON_MAP = ldbsv.fetch_reason_map(config.LDBSV_KEY, config.LDBSV_BASE_URL)
    if not _REASON_MAP:
        import reason_codes
        _REASON_MAP = reason_codes.REASON_MAP
        log.info("Using static reason map: %d codes", len(_REASON_MAP))

    directions = [
        Direction("WAT→FNH", WATRLMN, FARNHAM, config.MQTT_TOPIC, "WAT", "FNH"),
        Direction("FNH→WAT", FARNHAM, WATRLMN, config.MQTT_TOPIC_RETURN, "FNH", "WAT"),
    ]

    # Bring up W&C + the heartbeat poller before the Kafka wait, so the display
    # shows a live feed while the consumer is still being assigned / catching up.
    result = _fetch_wc_status()
    if result:
        status, reason = result
        _publish_wc(mqtt_client, status, reason)
        log.info("W&C line status (initial): %s%s", status, f" — {reason}" if reason else "")
    stop_event = threading.Event()
    poller_thread = threading.Thread(target=_background_poller, args=(mqtt_client, stop_event), daemon=True)
    poller_thread.start()

    last_ldbsv = 0.0
    last_prune = 0.0
    # Start the staleness clock at startup: a healthy feed delivers its replay
    # within seconds, so an empty topic trips the fallback after _DARWIN_STALE_SECS.
    last_darwin = time.monotonic()
    darwin_stale = False
    try:
        # Wait for partition assignment, then rewind a bounded window to rebuild state.
        t0 = time.monotonic()
        while not consumer.assignment():
            consumer.poll(timeout=1.0)
        log.info("Partition assignment took %.0fs", time.monotonic() - t0)
        _seek_back(consumer, config.KAFKA_TOPIC, _REPLAY_HOURS)
        log.info("Replaying last %dh to build schedule state...", _REPLAY_HOURS)

        while True:
            msg = consumer.poll(timeout=1.0)

            # Periodically top up coach counts from LDBSV for services Darwin
            # didn't give a formation. Done on this thread so all state stays
            # single-threaded; the HTTP call has a short timeout.
            now_t = time.monotonic()
            quiet = now_t - last_darwin
            if not darwin_stale and quiet >= _DARWIN_STALE_SECS:
                darwin_stale = True
                last_ldbsv = 0.0  # fill the board now rather than on the next tick
                log.warning("No Darwin messages for %.0fs — feed looks down; "
                            "building departures from LDBSV", quiet)

            if now_t - last_ldbsv >= _LDBSV_INTERVAL:
                last_ldbsv = now_t
                for direction in directions:
                    direction.enrich_from_ldbsv(mqtt_client, darwin_stale)

            # Drop departed services on a steady cadence. publish() prunes via
            # _upcoming() and dedups, so this is a no-op unless the board changed.
            # Without this, pruning only happens when a Kafka update or LDBSV poll
            # triggers a publish — so a departed train can hold a slot for minutes.
            if now_t - last_prune >= _PRUNE_INTERVAL:
                last_prune = now_t
                for direction in directions:
                    direction.publish(mqtt_client)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("Kafka error: %s", msg.error())
                continue

            last_darwin = now_t
            if darwin_stale:
                darwin_stale = False
                log.warning("Darwin feed is back — leaving LDBSV fallback")

            pport = parse_kafka_value(msg.value())
            if pport is None:
                continue

            if DEBUG_RAW:
                log.debug("RAW: %s", json.dumps(pport, indent=2))

            for part in split_pport(pport):
                for direction in directions:
                    direction.handle_schedules(part, mqtt_client)
                    direction.handle_ts(part, mqtt_client)
                    direction.handle_formation(part, mqtt_client)

    except KeyboardInterrupt:
        log.info("Shutting down")
    finally:
        stop_event.set()
        consumer.close()
        mqtt_client.loop_stop()


if __name__ == "__main__":
    run()
