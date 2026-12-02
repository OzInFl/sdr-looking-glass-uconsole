"""
TRBO Monitor - MOTOTRBO / DMR traffic monitor and usage logger for SDR Looking Glass.

Runs OP25 multi_rx with ONE wide, fixed-tuned RTL capture per "window" and a DMR decoder per
repeater frequency inside it, so every channel and both timeslots are watched at the same time
(no hopping, no missed calls). Works for:
  - conventional MOTOTRBO / DMR Tier II repeaters (each frequency = a repeater, 2 timeslots)
  - Capacity Max / DMR Tier III control channels: TV/PV/data grants from the CSBKs (one grant per
    PTT), plus the voice on any traffic channel that falls in a monitored window
  - Capacity Plus / Connect Plus traffic channels (voice identity comes from the embedded LC)

What gets logged (trbo.db next to this file, SQLite):
  calls      every transmission: channel, slot, talkgroup, radio, start/end, encrypted, emergency
  grants     Capacity Max / Tier III channel grants (PTT counts per talkgroup / radio)
  data_msgs  packet data: LRRP (GPS), ARS (radio registration), TMS (text messages), other IP
  positions  GPS fixes (LRRP and the in-band GPS LC)
  coverage   per channel per minute: seconds monitored, seconds the repeater was keyed, data seconds
Utilization is always airtime / seconds actually monitored, so a rotating single-RTL capture
still gives honest percentages.

Receive only. Nothing here transmits.
"""
import os, re, json, time, sqlite3, threading, collections, struct, datetime, subprocess, sys

HERE = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("TRBO_DB") or os.path.join(HERE, "trbo.db")
AUDIO_PORT0 = 9200                          # channel i streams decoded audio on ws://host:9200+i
HANG = 1.2                                  # s without voice on a slot = that transmission ended
KEYED_GAP = 1.0                             # s between frames still counted as "repeater keyed"
BURST = 0.06                                # one DMR burst (frame) = 60 ms of one slot
GRANT_DEDUPE = 3.0                          # Cap Max sends each grant twice; collapse repeats

H = {}                                      # hooks from app.py: publish, record_position, op25_start, op25_stop, dev, tmp
LOCK = threading.RLock()
DBL = threading.Lock()

# --------------------------------------------------------------------------------- database
SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS sites (id TEXT PRIMARY KEY, name TEXT, kind TEXT, cfg TEXT, created REAL);
CREATE TABLE IF NOT EXISTS calls (id INTEGER PRIMARY KEY, site TEXT, ch INTEGER, freq TEXT, slot INTEGER,
  start REAL, end REAL, dur REAL, tg INTEGER, src INTEGER, ctype TEXT, enc INTEGER, emerg INTEGER,
  algid TEXT, keyid TEXT, term INTEGER, frames INTEGER, how TEXT);
CREATE INDEX IF NOT EXISTS calls_start ON calls(site, start);
CREATE TABLE IF NOT EXISTS grants (id INTEGER PRIMARY KEY, site TEXT, ts REAL, op TEXT, tg INTEGER, src INTEGER,
  lpcn INTEGER, slot INTEGER, data INTEGER, emerg INTEGER, freq TEXT);
CREATE INDEX IF NOT EXISTS grants_ts ON grants(site, ts);
CREATE TABLE IF NOT EXISTS data_msgs (id INTEGER PRIMARY KEY, site TEXT, ts REAL, ch INTEGER, freq TEXT, slot INTEGER,
  src INTEGER, dst INTEGER, proto TEXT, summary TEXT, hex TEXT);
CREATE INDEX IF NOT EXISTS data_ts ON data_msgs(site, ts);
CREATE TABLE IF NOT EXISTS positions (id INTEGER PRIMARY KEY, site TEXT, ts REAL, rid INTEGER, lat REAL, lon REAL,
  alt REAL, speed REAL, heading REAL, how TEXT, freq TEXT);
CREATE INDEX IF NOT EXISTS pos_ts ON positions(site, ts);
CREATE TABLE IF NOT EXISTS coverage (site TEXT, freq TEXT, minute INTEGER, mon REAL, keyed REAL, data REAL,
  PRIMARY KEY (site, freq, minute));
CREATE TABLE IF NOT EXISTS labels (kind TEXT, id INTEGER, label TEXT, PRIMARY KEY (kind, id));
CREATE TABLE IF NOT EXISTS radios (rid INTEGER PRIMARY KEY, first REAL, last REAL, ota_alias TEXT);
CREATE TABLE IF NOT EXISTS lpcn (site TEXT, lpcn INTEGER, freq TEXT, how TEXT, PRIMARY KEY (site, lpcn));
"""
_db = None
def db():
    global _db
    if _db is None:
        _db = sqlite3.connect(DB_PATH, check_same_thread=False, timeout=15)
        _db.execute("PRAGMA journal_mode=WAL"); _db.execute("PRAGMA synchronous=NORMAL")
        _db.executescript(SCHEMA); _db.commit()
    return _db

def q(sql, args=(), one=False):
    with DBL:
        cur = db().execute(sql, args); rows = cur.fetchall()
    return (rows[0] if rows else None) if one else rows

def x(sql, args=()):
    with DBL:
        c = db(); c.execute(sql, args); c.commit()

def meta_get(k, d=None):
    r = q("SELECT v FROM meta WHERE k=?", (k,), one=True)
    try: return json.loads(r[0]) if r else d
    except Exception: return d

def meta_set(k, v): x("INSERT OR REPLACE INTO meta(k,v) VALUES(?,?)", (k, json.dumps(v)))

# --------------------------------------------------------------------------------- sites
# A site: {"id","name","kind": conventional|capmax|capplus, "rate", "gain", "dwell", "rtls": [serials],
#          "channels": [{"freq": "453.25000", "label", "cc", "mode": dmr|fm, "ts1": {"tg","label"}, "ts2": {...}, "lpcn"}]}
PRESETS = [
    {"id": "bso-detention", "name": "BSO Dept. of Detention (conventional DMR)", "kind": "conventional", "rate": 1200000,
     "notes": "RadioReference subcat 31016. Conventional MOTOTRBO repeaters; color code / TG / slot from RR. "
              "Both repeater groups fit 1.2 MS/s windows, which costs about a third less CPU than 1.92 MS/s (matters on a Pi 3).",
     "channels": [
        {"freq": "453.22500", "label": "Main Jail", "cc": 11, "ts1": {"tg": 109, "label": "Main Jail 1"}, "ts2": {"tg": 110, "label": "Main Jail 2"}},
        {"freq": "453.25000", "label": "North Broward Bureau", "cc": 15, "ts1": {"tg": 101, "label": "North Brwrd1"}, "ts2": {"tg": 102, "label": "North Brwrd2"}},
        {"freq": "453.32500", "label": "Courthouse", "cc": 6, "ts1": {"tg": 111, "label": "Courthouse"}},
        {"freq": "453.38750", "label": "Stockade", "cc": 7, "ts1": {"tg": 117, "label": "Stockade 1"}},
        {"freq": "453.43750", "label": "North Broward Maint", "cc": 14, "ts2": {"tg": 104, "label": "North Broward Maint"}},
        {"freq": "460.08750", "label": "Paul Rein DC (1/2)", "cc": 9, "ts1": {"tg": 113, "label": "Paul Rein 1"}, "ts2": {"tg": 114, "label": "Paul Rein 2"}},
        {"freq": "460.21250", "label": "Central Intake", "cc": 10, "ts1": {"tg": 111, "label": "CentralIntake1"}, "ts2": {"tg": 112, "label": "CentralIntake2"}},
        {"freq": "460.23750", "label": "Conte Facility", "cc": 13, "ts1": {"tg": 105, "label": "Conte 1"}},
        {"freq": "460.47500", "label": "Paul Rein DC (3/4)", "cc": 8, "ts1": {"tg": 115, "label": "Paul Rein 3"}, "ts2": {"tg": 116, "label": "Paul Rein 4"}},
     ]},
    {"id": "broward-capmax-s1", "name": "Broward County Capacity Max - Site 1 Fort Lauderdale (dev)", "kind": "capmax",
     "notes": "RadioReference sid 10234. Only the 460 MHz window: control channel 460.025 (alt 460.525) plus traffic 460.3375, "
              "so one RTL stays on the control channel all the time. Site 1 also has 453.3625, 453.800 and 470.1875.",
     "channels": [
        {"freq": "460.02500", "label": "Site 1 control", "cc": 1},
        {"freq": "460.33750", "label": "Site 1 traffic", "cc": 1},
        {"freq": "460.52500", "label": "Site 1 alt control", "cc": 1},
     ]},
]

def _norm_site(s):
    s = dict(s); s.setdefault("kind", "conventional"); s.setdefault("rate", 1920000); s.setdefault("gain", "LNA:40")
    s.setdefault("dwell", 300); s.setdefault("rtls", []); s.setdefault("notes", "")
    chans = []
    for c in s.get("channels") or []:
        try: f = float(c["freq"])
        except Exception: continue
        c = dict(c); c["freq"] = "%.5f" % f; c.setdefault("label", ""); c.setdefault("mode", "dmr")
        try: c["cc"] = int(c["cc"]) if c.get("cc") not in (None, "") else None
        except Exception: c["cc"] = None
        for k in ("ts1", "ts2"):
            t = c.get(k) or {}
            try: tg = int(t.get("tg")) if t.get("tg") not in (None, "") else None
            except Exception: tg = None
            c[k] = {"tg": tg, "label": str(t.get("label") or "")} if (tg or t.get("label")) else None
        chans.append(c)
    s["channels"] = sorted(chans, key=lambda c: float(c["freq"]))
    return s

def sites():
    out = {}
    for sid, name, kind, cfg, _ in q("SELECT id,name,kind,cfg,created FROM sites ORDER BY created"):
        try: out[sid] = _norm_site(dict(json.loads(cfg), id=sid, name=name, kind=kind))
        except Exception: pass
    return out

def save_site(s):
    s = _norm_site(s)
    sid = s.get("id") or re.sub(r"[^a-z0-9]+", "-", (s.get("name") or "site").lower()).strip("-") or "site"
    s["id"] = sid
    cfg = {k: v for k, v in s.items() if k not in ("id", "name", "kind")}
    old = q("SELECT created FROM sites WHERE id=?", (sid,), one=True)
    x("INSERT OR REPLACE INTO sites(id,name,kind,cfg,created) VALUES(?,?,?,?,?)",
      (sid, s.get("name") or sid, s["kind"], json.dumps(cfg), old[0] if old else time.time()))
    for c in s["channels"]:                           # slot labels double as talkgroup labels
        for k in ("ts1", "ts2"):
            t = c.get(k)
            if t and t.get("tg") and t.get("label") and not label("tg", t["tg"]): set_label("tg", t["tg"], t["label"])
    return s

def seed_presets():
    if meta_get("seeded"): return
    for p in PRESETS: save_site(p)
    # Broward Capacity Max talkgroups (RadioReference sid 10234) so the dev system reads in plain English
    for tg, lb in BROWARD_TGS: set_label("tg", tg, lb, keep=True)
    meta_set("seeded", True)

BROWARD_TGS = [(200004, "Animal Care"), (200005, "FLL Maintenance"), (200006, "FLL Security"), (200007, "FLL Ops Control"),
    (200008, "FLL CC"), (200011, "EM"), (200012, "Facilities Maint"), (200013, "Facilities Sec"), (200014, "Fleet Operations"),
    (200015, "EM Shelter"), (200016, "Highway-Bridge 1"), (200017, "Highway-Bridge 2"), (200018, "Fleet Services"),
    (200019, "Medical Examiner"), (200022, "Parks Region 1"), (200023, "Parks Region 2"), (200024, "Parks Region 3"),
    (200025, "Parks Region 4"), (200026, "Parks Region 5"), (200027, "Parks Maintenance"), (200028, "BCTED 1 Dispatch"),
    (200029, "BCTED 2"), (200030, "BCTED 3"), (200031, "WWS Ops 31"), (200032, "WWS Cust Service"), (200033, "WWS Console"),
    (200034, "WWS District 2"), (200035, "WWS Ops 35"), (200038, "WWS Ops 38"), (200103, "Landfill"), (200104, "WWS Engineering"),
    (200106, "BCT Mechanics"), (200100, "PE Security"), (200101, "PE Security 2"), (200102, "PE Security 3"),
    (200001, "Radio 1"), (200002, "Radio 2"), (200003, "Radio 3"), (200065, "Event 1"), (200066, "Event 2"),
    (201000, "BCPS T All Call"), (201001, "BCPS TCA Dispatch"), (201002, "BCPS TCA Mgmt"), (201003, "BCPS TCWA Dispatch"),
    (201004, "BCPS TCWA Mgmt"), (201005, "BCPS TNA Dispatch 1"), (201006, "BCPS TNA Mgmt"), (201009, "BCPS TNA Dispatch 2"),
    (201011, "BCPS TSA Dispatch"), (201012, "BCPS TSA Mgmt"), (201015, "BCPS Veh Maint"), (201018, "BCPS Safety/Security"),
    (300001, "Sunrise Water"), (300003, "Sunrise Gas"), (300006, "Sunrise Mini-Bus"), (300007, "Sunrise Leisure Svcs"),
    (300011, "Sunrise Public Works"), (300012, "Sunrise Utilities CS"), (300013, "Sunrise LS Event")] + \
    [(200067 + i, "12-JOP%d Patch" % (i + 1)) for i in range(16)] + [(200083, "14-CALL Patch")] + \
    [(200084 + i, "14-OPS%d Patch" % (i + 1)) for i in range(15)]

# --------------------------------------------------------------------------------- labels
_LBL = {}
def label(kind, i):
    if i is None: return ""
    k = (kind, int(i))
    if k not in _LBL:
        r = q("SELECT label FROM labels WHERE kind=? AND id=?", k, one=True); _LBL[k] = r[0] if r else ""
    return _LBL[k] or (H["rid_alias"](i) if kind == "rid" and H.get("rid_alias") else "") or \
                      (H["tg_tag"](i) if kind == "tg" and H.get("tg_tag") else "")

def set_label(kind, i, text, keep=False):
    i = int(i); text = (text or "").strip()
    if keep and q("SELECT 1 FROM labels WHERE kind=? AND id=?", (kind, i), one=True): return
    if text: x("INSERT OR REPLACE INTO labels(kind,id,label) VALUES(?,?,?)", (kind, i, text))
    else: x("DELETE FROM labels WHERE kind=? AND id=?", (kind, i))
    _LBL.pop((kind, i), None)

# --------------------------------------------------------------------------------- capture plan
def plan(site, n_devices=1):
    """Group the site's frequencies into RTL capture windows. Each window = (center_hz, rate, [freq strings])."""
    rate = int(site.get("rate") or 1920000)
    half = rate / 2 * 0.85 / 1e6                       # MHz usable either side of center (RTL roll-off)
    dc = 0.035                                         # keep channels this far from the RTL DC spike
    fs = sorted({c["freq"] for c in site["channels"] if c.get("mode", "dmr") == "dmr"}, key=float)
    groups, cur = [], []
    for f in fs:
        if cur and float(f) - float(cur[0]) > 2 * half - 0.02: groups.append(cur); cur = []
        cur.append(f)
    if cur: groups.append(cur)
    wins = []
    for g in groups:
        lo, hi = float(g[0]), float(g[-1])
        if hi - lo + dc + 0.0125 <= half:              # fits on one side: centre just above -> no channel near DC
            center = hi + dc + 0.00625
            if center - lo > half: center = lo - dc - 0.00625
        else:
            center = (lo + hi) / 2
            for _ in range(40):                        # nudge off any channel sitting on the DC spike
                if all(abs(float(f) - center) >= dc for f in g): break
                center += 0.0125
        wins.append({"center": round(center, 5), "rate": rate, "freqs": g,
                     "span": round(hi - lo, 4), "ok": all(abs(float(f) - center) <= half for f in g)})
    return wins

# --------------------------------------------------------------------------------- run state
RUN = {"site": None, "on": False, "wins": [], "assign": [], "rot": 0, "rot_at": 0, "started": 0,
       "devices": [], "leases": [], "err": None, "chmap": [], "lines": 0}
SLOTS = {}          # (ch, slot) -> live slot state
CHS = {}            # ch idx -> {"freq", "last_sync", "sync_n", "keyed_from", ...}
RECENT = collections.deque(maxlen=200)       # finished calls (live list)
GRANTS_R = collections.deque(maxlen=150)
DATA_R = collections.deque(maxlen=200)
UNK = collections.Counter()
COUNTS = collections.Counter()
PENDING_GRANTS = collections.deque(maxlen=60)   # for LPCN -> frequency learning
_GSEEN = {}
_COV = collections.defaultdict(lambda: [0.0, 0.0, 0.0])   # (freq, minute) -> [mon, keyed, data] not yet flushed
_PDP = {}            # (ch, slot) -> last PDP header
_TA = {}             # (ch, slot) -> talker alias assembly

def active():
    return bool(meta_get("active_site")) and bool(meta_get("enabled", False))

def _boot_id():
    try: return open("/proc/sys/kernel/random/boot_id").read().strip()
    except Exception: return ""

def boot_check():
    """At service start. Monitoring carries on through a service restart, but after a REBOOT the radio goes back
    to P25 unless the site is set to keep monitoring ("resume_on_boot": a field unit that only does TRBO)."""
    boot, last = _boot_id(), meta_get("boot_id")
    p25 = H.get("p25_configured", lambda: True)()      # nothing to go back to (a TRBO-only Pi): keep monitoring
    if active() and last and boot and last != boot and not meta_get("resume_on_boot", False) and p25:
        meta_set("enabled", False); RUN["err"] = None
        print("TRBO Monitor: rebooted, so the radio is back on P25 (Setup: 'Keep monitoring after a reboot' to change)", flush=True)
    meta_set("boot_id", boot)

def active_site():
    sid = meta_get("active_site")
    return sites().get(sid) if sid else None

def _devices():
    """RTL serials we may use: the Looking Glass dongle (SDR_ARGS) first, then the site's extra RTLs."""
    dev = H["dev"]
    try: dongle_sync()                  # a swapped dongle gets its own correction, not the last one's
    except Exception as e: RUN["err"] = "dongle check: %s" % e
    devs = [{"args": dev["args"], "ppm": float(dev.get("ppm", 0.0)), "lease": None}]
    site = active_site() or {}
    extra = [s for s in site.get("rtls") or [] if s and "rtl=%s" % s != dev["args"]]
    if extra:
        try:
            sys.path.insert(0, "/opt/clockwork-orange/lib"); import co_radio
            for sn in extra:
                ls, why = co_radio.lease("TRBO Monitor", allow_borrow=False, prefer=sn)
                if ls and ls.serial == sn:
                    known = meta_get("dongle_ppm") or {}
                    devs.append({"args": "rtl=%s" % sn, "ppm": float(known.get(dongle_id(sn) or "", 0.0)), "lease": ls})
                elif ls: ls.release()
        except Exception as e:
            RUN["err"] = "extra RTL: %s" % e
    return devs

def release_devices():
    for d in RUN.get("devices") or []:
        if d.get("lease"):
            try: d["lease"].release()
            except Exception: pass
    RUN["devices"] = []

def build_cfg():
    """OP25 multi_rx config for the active site's current window(s). Returns the file path."""
    site = active_site()
    if not site: raise RuntimeError("no TRBO site selected")
    release_devices()
    wins = plan(site); devs = _devices(); RUN["devices"] = devs
    nd = max(1, len(devs)); ng = len(wins)
    if ng == 0: raise RuntimeError("site has no DMR frequencies")
    if ng <= nd: assign = list(range(ng))
    else: assign = [(RUN["rot"] + i) % ng for i in range(nd)]
    devices, chans, chmap, chhz = [], [], [], []
    for di, wi in enumerate(assign):
        w = wins[wi]; d = devs[di]
        whole, rest = split_ppm(d["ppm"])    # driver: whole ppm; the remainder moves each channel's tuning
        devices.append({"args": d["args"], "gains": op25_gains(site.get("gain")), "name": "sdr%d" % di,
                        "frequency": int(round(w["center"] * 1e6)), "offset": 0, "ppm": whole,
                        "rate": int(w["rate"]), "usable_bw_pct": 0.85, "tunable": False})
        for f in w["freqs"]:
            i = len(chans)
            chans.append({"name": "trbo-%s" % f, "device": "sdr%d" % di, "demod_type": "fsk4",
                          "destination": "ws://0.0.0.0:%d" % (AUDIO_PORT0 + i), "excess_bw": 0.2,
                          "filter_type": "rrc", "if_rate": 24000, "plot": "", "symbol_rate": 4800,
                          "frequency": int(round(float(f) * 1e6 * (1 - rest * 1e-6))), "enable_analog": "off",
                          "blacklist": "", "whitelist": "", "crypt_keys": ""})
            chmap.append(f)
            chhz.append(chans[-1]["frequency"])
    with LOCK:
        RUN.update(site=site["id"], wins=wins, assign=assign, chmap=chmap, chhz=chhz, started=time.time(), err=None)
        if not RUN["rot_at"]: RUN["rot_at"] = time.time()
        SLOTS.clear(); CHS.clear(); _PDP.clear(); _TA.clear()
        for i, f in enumerate(chmap): CHS[i] = {"freq": f, "last": 0, "frames": 0, "keyed_from": None, "last_key": 0, "cc_seen": collections.Counter(),
                                         "gly": collections.deque(maxlen=4000), "lvl": collections.deque(maxlen=900), "ferr": None}
    path = os.path.join(H["tmp"], "op25_trbo.json")
    SLOTPICK.clear(); _write_masks({}, force=True)
    with open(path, "w") as fh:
        json.dump({"channels": chans, "devices": devices,
                   "trunking": {"module": "tk_lgslot.py", "chans": [{"slot_file": slot_file()}]},
                   # http terminal only for signal levels (polled by level_loop), on loopback
                   "terminal": {"module": "terminal.py", "terminal_type": "http:127.0.0.1:%d" % TERM_PORT,
                                "curses_plot_interval": 0.1, "http_plot_interval": 1.0,
                                "http_plot_directory": "../www/images", "tuning_step_large": 1200,
                                "tuning_step_small": 100, "default_channel": chans[0]["name"]}}, fh, indent=1)
    return path

# ---- audio slot priority: OP25 gives one mono audio stream per repeater, so when both timeslots are
# busy only one may play. tk_lgslot.py (inside OP25) applies the masks written here.
SLOTPICK = {}          # ch -> 1|2 while both slots of that repeater are busy
_MASKS = [None]
def slot_file(): return os.path.join(H.get("tmp") or "/tmp", "trbo_slots.json")

def _write_masks(masks, force=False):
    if not force and masks == _MASKS[0]: return
    _MASKS[0] = dict(masks)
    tmp = slot_file() + ".tmp"
    try:
        with open(tmp, "w") as f: json.dump({"masks": masks}, f)
        os.replace(tmp, slot_file())
    except Exception as e:
        RUN["err"] = "slot file: %s" % e

def pick_slots():
    """Both slots busy: play the one carrying a selected talkgroup (speaker in 'only selected' mode),
    otherwise keep whichever call started first until it ends."""
    masks = {}
    with LOCK:
        sel = set(SPK["tgs"]) if SPK.get("on") and SPK.get("mode") == "selected" else set()
        for ch in list(CHS):
            act = []
            for sl in (0, 1):
                st = SLOTS.get((ch, sl)); call = st and st["call"]
                if call: act.append((sl + 1, _ident(call)[1], call["start"]))
            pick = None
            if len(act) == 2:
                cur = SLOTPICK.get(ch)
                hits = [a for a in act if a[1] in sel]
                if hits: pick = cur if cur in [h[0] for h in hits] else min(hits, key=lambda a: a[2])[0]
                elif cur in (1, 2): pick = cur
                else: pick = min(act, key=lambda a: a[2])[0]
            if pick:
                SLOTPICK[ch] = pick; masks[str(ch)] = pick
            else:
                SLOTPICK.pop(ch, None)
    _write_masks(masks)

def rtl_present():
    try:
        out = subprocess.run(["lsusb"], capture_output=True, text=True, timeout=5).stdout
        return "0bda:2838" in out or "0bda:2832" in out
    except Exception:
        return True

def ensure_rtl():
    """The AIO RTL sometimes drops off USB when one decoder hands it to another. Power-cycle its rail."""
    if rtl_present(): return True
    try:
        subprocess.run(["co-rail", "sdr", "off"], timeout=15); time.sleep(3)
        subprocess.run(["co-rail", "sdr", "on"], timeout=15); time.sleep(6)
    except Exception: pass
    COUNTS["rtl_recover"] += 1
    return rtl_present()

# --------------------------------------------------------------------------------- parsing
TSRE = re.compile(r"^(\d\d)/(\d\d)/(\d\d) (\d\d):(\d\d):(\d\d)\.(\d+) \[(\d+)\] (.*)")
SLOTRE = re.compile(r"^Slot\((\d)\), CC\(([0-9a-f]+)\),? ?(.*)")
LCRE = re.compile(r"(VOICE|TERM|EMB) LC PF\(\d\), FLCO\(([0-9a-f]+)\), FID\(([0-9a-f]+)\), SVCOPT\(([0-9A-Fa-f]+)\), DSTADDR\(([0-9a-f]+)\), SRCADDR\(([0-9a-f]+)\)(?:, rs_errs=(-?\d+))?")
FULLLC = re.compile(r"^FULL LC: ((?:[0-9a-f]{2} ){11}[0-9a-f]{2}), rs_errs=(-?\d+)")
EMBRAW = re.compile(r"^EMB LC: ((?:[0-9a-f]{2} ){8}[0-9a-f]{2})")
PIRE = re.compile(r"PI HEADER: ALGID\(([0-9a-f]+)\), KEYID\(([0-9a-f]+)\)")
CSBKRE = re.compile(r"CSBK LB\(\d\), PF\(\d\), CSBKO\(([0-9a-f]+)\), FID\(([0-9a-f]+)\), DATA\(([0-9a-f]+)\)")
PDPH = re.compile(r"PDP HDR1 GF\(\d\), DPF\(([0-9a-f])\), SAP\(([0-9a-f])\), POC\(([0-9a-f])\), BF\(([0-9a-f]+)\), DEST\((\d+)\), SOURCE\((\d+)\)")
PDPD = re.compile(r"PDP RATE (\S+) DATA DEST\((\d+)\), SOURCE\((\d+)\) : ([0-9a-f ]+)")
VOICE_FLCO = {0x00: "group", 0x03: "private", 0x10: "group"}      # 0x10/FID 0x10 = Motorola (Cap Max) group voice

def _ts(m):
    mo, d, y, hh, mi, ss, frac = (int(v) for v in m.groups()[:7])
    return datetime.datetime(2000 + y, mo, d, hh, mi, ss).timestamp() + float("0." + m.group(7))

def feed(line):
    m = TSRE.match(line)
    if not m:
        return
    t = _ts(m); ch = int(m.group(8)); rest = m.group(9)
    with LOCK:
        RUN["lines"] += 1; RUN["last_line"] = time.time()
        c = CHS.get(ch)
        if c is None: return
        sm = SLOTRE.match(rest)
        if sm:
            slot = int(sm.group(1)); cc = int(sm.group(2), 16); body = sm.group(3)
            _keyed(ch, c, t); c["cc_seen"][cc] += 1
            gm = GLYRE.search(body)                 # bit errors fixed in the burst's slot type: link quality
            if gm and "gly" in c: c["gly"].append((t, int(gm.group(1))))
            _slot_line(ch, slot, cc, body, t)
            return
        fm = FULLLC.match(rest)
        if fm: _full_lc(ch, fm, t); return
        em = EMBRAW.match(rest)
        if em: _emb_raw(ch, em, t); return
        if rest.startswith("SLCO="): _keyed(ch, c, t)

ERRORS = collections.deque(maxlen=20)
def note_error(e, line=""):
    """A line we could not handle: count it, keep the last few for Data & control, never stop reading."""
    COUNTS["parse_errors"] += 1
    ERRORS.appendleft({"t": time.time(), "err": "%s: %s" % (type(e).__name__, e), "line": (line or "")[:160]})

def _keyed(ch, c, t):
    c["frames"] += 1
    if c["last_key"] and t - c["last_key"] <= KEYED_GAP:
        _cov(c["freq"], t, keyed=t - c["last_key"])
    c["last_key"] = t; c["last"] = t

def _cov(freq, t, mon=0.0, keyed=0.0, data=0.0):
    a = _COV[(freq, int(t // 60))]; a[0] += mon; a[1] += keyed; a[2] += data

def _slot(ch, slot):
    k = (ch, slot)
    if k not in SLOTS: SLOTS[k] = {"call": None, "last_voice": 0, "last_seen": 0, "idle": 0}
    return SLOTS[k]

def _slot_line(ch, slot, cc, body, t):
    s = _slot(ch, slot); s["last_seen"] = t
    if body.endswith("VOICE") and ("BS VOICE" in body or "MS VOICE" in body or body == "VOICE"):
        _voice_tick(ch, slot, cc, t)
        return
    lm = LCRE.search(body)
    if lm:
        flco = int(lm.group(2), 16); fid = int(lm.group(3), 16); svc = int(lm.group(4), 16)
        dst = int(lm.group(5), 16); src = int(lm.group(6), 16); rs = int(lm.group(7) or 0)
        if flco in VOICE_FLCO and (fid in (0, 0x10)) and dst and rs >= 0:
            call = _voice_tick(ch, slot, cc, t)
            call["ids"][(VOICE_FLCO[flco], dst, src)] += 3 if lm.group(1) != "EMB" else 2
            if svc & 0x40: call["enc"] = True
            if svc & 0x80: call["emerg"] = True
            if lm.group(1) == "TERM": _end_call(ch, slot, t, term=True)
        else:
            UNK["LC flco %02x fid %02x" % (flco, fid)] += 1
        return
    pm = PIRE.search(body)
    if pm:
        call = _voice_tick(ch, slot, cc, t)
        call["enc"] = True; call["algid"] = pm.group(1); call["keyid"] = pm.group(2)
        return
    if body.startswith("IDLE"):
        s["idle"] = t; return
    if body.startswith(("PI(", "EMB ", "Data Type")):
        return
    cm = CSBKRE.search(body)
    if cm:
        _csbk(ch, slot, int(cm.group(1), 16), int(cm.group(2), 16), int(cm.group(3), 16), t); return
    hm = PDPH.search(body)
    if hm:
        _PDP[(ch, slot)] = {"dpf": int(hm.group(1), 16), "sap": int(hm.group(2), 16), "bf": int(hm.group(4), 16),
                            "dst": int(hm.group(5)), "src": int(hm.group(6)), "t": t}
        _cov(CHS[ch]["freq"], t, data=BURST)
        if int(hm.group(4), 16) == 0:                  # header only: confirmed-data response / ack
            COUNTS["data_ack"] += 1
        return
    dm = PDPD.search(body)
    if dm:
        try: payload = bytes.fromhex(dm.group(4).replace(" ", ""))
        except Exception: payload = b""
        hdr = _PDP.get((ch, slot)) or {}
        _cov(CHS[ch]["freq"], t, data=BURST * max(1, hdr.get("bf", 1)))
        _data(ch, slot, int(dm.group(3)), int(dm.group(2)), hdr.get("sap"), payload, t)
        return
    if body.startswith("Data Type"):
        return
    UNK[body.split("(")[0][:30]] += 1

def _voice_tick(ch, slot, cc, t):
    s = _slot(ch, slot); call = s["call"]
    if call and t - call["last"] > HANG:
        _end_call(ch, slot, call["last"], term=False); call = None
    if call is None:
        call = {"ch": ch, "freq": CHS[ch]["freq"], "slot": slot + 1, "cc": cc, "start": t, "last": t, "frames": 0,
                "ids": collections.Counter(), "enc": False, "emerg": False, "algid": None, "keyid": None}
        s["call"] = call; COUNTS["calls_started"] += 1
        _learn_lpcn(call)
    call["last"] = t; call["frames"] += 1; s["last_voice"] = t
    return call

def _ident(call):
    if not call["ids"]: return None, None, None
    (ctype, dst, src), _ = call["ids"].most_common(1)[0]
    return ctype, dst, src

def _end_call(ch, slot, t_end, term=False):
    s = _slot(ch, slot); call = s["call"]
    if not call: return
    s["call"] = None
    dur = max(BURST, (t_end - call["start"]) + BURST)
    ctype, tg, src = _ident(call)
    if tg is None and dur < 0.5: COUNTS["noise_dropped"] += 1; return
    rec = {"site": RUN["site"], "ch": ch, "freq": call["freq"], "slot": call["slot"], "start": call["start"],
           "end": call["start"] + dur, "dur": round(dur, 2), "tg": tg, "src": src, "ctype": ctype or "unknown",
           "enc": int(call["enc"]), "emerg": int(call["emerg"]), "algid": call["algid"], "keyid": call["keyid"],
           "term": int(term), "frames": call["frames"], "how": "voice"}
    try:
        x("INSERT INTO calls(site,ch,freq,slot,start,end,dur,tg,src,ctype,enc,emerg,algid,keyid,term,frames,how) "
          "VALUES(:site,:ch,:freq,:slot,:start,:end,:dur,:tg,:src,:ctype,:enc,:emerg,:algid,:keyid,:term,:frames,:how)", rec)
        if src: x("INSERT INTO radios(rid,first,last) VALUES(?,?,?) ON CONFLICT(rid) DO UPDATE SET last=excluded.last", (src, rec["start"], rec["end"]))
    except Exception as e:
        RUN["err"] = "db: %s" % e
    rec.update(tglabel=label("tg", tg), srclabel=label("rid", src))
    RECENT.appendleft(rec); COUNTS["calls"] += 1
    if H.get("publish"): H["publish"]({"kind": "TRBO_CALL", **{k: rec[k] for k in ("freq", "slot", "tg", "src", "dur", "enc", "emerg")}})

def _learn_lpcn(call):
    """A Cap Max grant for LPCN n / slot s followed within 2 s by voice on a monitored frequency, same slot = LPCN n is that frequency."""
    for g in list(PENDING_GRANTS):
        if 0 <= call["start"] - g["ts"] <= 2.0 and g["slot"] == call["slot"]:
            known = q("SELECT freq FROM lpcn WHERE site=? AND lpcn=?", (RUN["site"], g["lpcn"]), one=True)
            if not known:
                x("INSERT OR REPLACE INTO lpcn(site,lpcn,freq,how) VALUES(?,?,?,?)", (RUN["site"], g["lpcn"], call["freq"], "learned"))
                COUNTS["lpcn_learned"] += 1
            PENDING_GRANTS.remove(g); break

GRANT_OPS = {0x30: "private voice", 0x31: "group voice", 0x32: "broadcast voice", 0x33: "private data",
             0x34: "group data", 0x35: "private voice (duplex)", 0x36: "private data (duplex)", 0x37: "private data (multi)",
             0x38: "group data (multi)"}
CSBK_NAMES = {0x19: "C_ALOHA (site parameters)", 0x1c: "C_AHOY (radio poll / auth)", 0x1f: "C_RAND (random access)",
              0x20: "C_ACKD (ack to radio)", 0x21: "C_ACKU", 0x28: "C_BCAST (announcement)", 0x2e: "P_CLEAR", 0x2f: "P_PROTECT",
              0x39: "C_MOVE"}

def _csbk(ch, slot, op, fid, data, t):
    COUNTS["csbk"] += 1
    name = CSBK_NAMES.get(op) if fid == 0 else None
    COUNTS["csbk %s%02x%s" % ("" if fid == 0 else "moto ", op, (" " + name) if name else "")] += 1
    if fid == 0 and op in GRANT_OPS:
        lpcn = (data >> 52) & 0xFFF; ts = ((data >> 51) & 1) + 1; emerg = (data >> 49) & 1
        tgt = (data >> 24) & 0xFFFFFF; src = data & 0xFFFFFF
        key = (op, tgt, src, lpcn, ts)
        if t - _GSEEN.get(key, 0) < GRANT_DEDUPE: _GSEEN[key] = t; return
        _GSEEN[key] = t
        if len(_GSEEN) > 500:
            for k in [k for k, v in _GSEEN.items() if t - v > 30]: _GSEEN.pop(k, None)
        isdata = op in (0x33, 0x34, 0x36, 0x37, 0x38)
        fr = q("SELECT freq FROM lpcn WHERE site=? AND lpcn=?", (RUN["site"], lpcn), one=True)
        g = {"ts": t, "op": GRANT_OPS[op], "tg": tgt, "src": src, "lpcn": lpcn, "slot": ts, "data": int(isdata),
             "emerg": emerg, "freq": fr[0] if fr else None}
        try:
            x("INSERT INTO grants(site,ts,op,tg,src,lpcn,slot,data,emerg,freq) VALUES(?,?,?,?,?,?,?,?,?,?)",
              (RUN["site"], t, g["op"], tgt, src, lpcn, ts, int(isdata), emerg, g["freq"]))
            if src: x("INSERT INTO radios(rid,first,last) VALUES(?,?,?) ON CONFLICT(rid) DO UPDATE SET last=excluded.last", (src, t, t))
        except Exception as e:
            RUN["err"] = "db: %s" % e
        g.update(tglabel=label("tg", tgt) if op in (0x31, 0x32, 0x34, 0x38) else label("rid", tgt), srclabel=label("rid", src))
        GRANTS_R.appendleft(g); COUNTS["grants_data" if isdata else "grants_voice"] += 1
        if not isdata: PENDING_GRANTS.append(g)
    elif fid == 0 and op in (0x1c, 0x20):
        tgt = (data >> 24) & 0xFFFFFF; src = data & 0xFFFFFF
        for r in (tgt, src):
            if 0 < r < 0xFFFC00:
                try: x("INSERT INTO radios(rid,first,last) VALUES(?,?,?) ON CONFLICT(rid) DO UPDATE SET last=excluded.last", (r, t, t))
                except Exception: pass

# ---- packet data (LRRP / ARS / TMS)
def _data(ch, slot, src, dst, sap, p, t):
    COUNTS["data"] += 1
    proto, summary, pos = "raw", "%d bytes" % len(p), None
    if len(p) >= 28 and p[0] >> 4 == 4 and p[9] == 17:
        ihl = (p[0] & 15) * 4
        sport, dport = struct.unpack(">HH", p[ihl:ihl + 4]); body = p[ihl + 8:]
        sip, dip = ".".join(str(b) for b in p[12:16]), ".".join(str(b) for b in p[16:20])
        port = dport if dport in (4001, 4005, 4007, 4008, 4009, 4012, 5016) else sport
        if port == 4001:
            proto = "lrrp"; summary, pos = lrrp(body)
        elif port == 4005:
            proto = "ars"; summary = ars(body)
        elif port == 4007:
            proto = "tms"; summary = tms(body)
        else:
            proto = "udp:%d" % port; summary = "%s:%d > %s:%d, %d bytes" % (sip, sport, dip, dport, len(body))
        # MOTOTRBO radio IPs carry the radio ID in the low 3 bytes (12.x.y.z radios, 13.x.y.z servers)
        if not src: src = int.from_bytes(p[13:16], "big")
    elif sap is not None and sap != 4:
        proto = "sap%d" % sap
    rec = {"ts": t, "ch": ch, "freq": CHS[ch]["freq"], "slot": slot + 1, "src": src, "dst": dst, "proto": proto,
           "summary": summary, "hex": p[:96].hex()}
    try:
        x("INSERT INTO data_msgs(site,ts,ch,freq,slot,src,dst,proto,summary,hex) VALUES(?,?,?,?,?,?,?,?,?,?)",
          (RUN["site"], t, ch, rec["freq"], rec["slot"], src, dst, proto, summary, rec["hex"]))
    except Exception as e:
        RUN["err"] = "db: %s" % e
    rec.update(srclabel=label("rid", src), dstlabel=label("rid", dst))
    DATA_R.appendleft(rec); COUNTS["data_" + proto.split(":")[0]] += 1
    if pos:
        rid = src if src and src < 0xFFFC00 else dst
        _position(rid, pos, t, "lrrp", rec["freq"])

def _position(rid, pos, t, how, freq):
    try:
        x("INSERT INTO positions(site,ts,rid,lat,lon,alt,speed,heading,how,freq) VALUES(?,?,?,?,?,?,?,?,?,?)",
          (RUN["site"], t, rid, pos["lat"], pos["lon"], pos.get("alt"), pos.get("speed"), pos.get("heading"), how, freq))
    except Exception as e:
        RUN["err"] = "db: %s" % e
    COUNTS["positions"] += 1
    if H.get("record_position"):
        try: H["record_position"](rid, pos["lat"], pos["lon"], alias=label("rid", rid), heading=pos.get("heading"),
                                  speed=pos.get("speed"), src="trbo-" + how, ts=time.strftime("%H:%M:%S", time.localtime(t)))
        except Exception: pass

LRRP_TYPES = {0x04: "immediate location request", 0x05: "immediate location request", 0x06: "immediate location response",
              0x07: "immediate location response", 0x09: "triggered location start request",
              0x0a: "triggered location start response", 0x0b: "triggered location start response",
              0x0d: "triggered location data", 0x0f: "triggered location stop request",
              0x10: "triggered location stop response", 0x11: "triggered location stop response",
              0x14: "protocol request", 0x15: "protocol response"}
LRRP_RESULT = {0x00: "OK", 0x10: "reporting will stop", 0x11: "time expired", 0x14: "no fix (GPS not locked)", 0x15: "no fix",
               0x0e: "too many requests", 0x0f: "duplicate request", 0x12: "QoS not met", 0x13: "location unavailable"}

def _i32(b): return struct.unpack(">i", b)[0]

def lrrp(b):
    """Motorola LRRP: [type][len] then tokens. Positions are lat int32 * 90/2^31, lon int32 * 180/2^31."""
    if len(b) < 2: return "LRRP (empty)", None
    typ = b[0]; out = [LRRP_TYPES.get(typ, "type 0x%02x" % typ)]; pos = None
    i = 2; end = min(len(b), 2 + b[1])
    while i < end:
        tk = b[i]; i += 1
        try:
            if tk in (0x22, 0x24):                     # request id: length-prefixed
                n = b[i]; i += 1 + n
            elif tk == 0x34:                           # timestamp: 5 bytes
                v = int.from_bytes(b[i:i + 5], "big"); i += 5
                yr, mo, dy, hh, mi, ss = v >> 26, (v >> 22) & 15, (v >> 17) & 31, (v >> 12) & 31, (v >> 6) & 63, v & 63
                note = ""
                try:                                   # old GPS chips roll the week counter: 1024 weeks (19.6 y) back
                    fx = datetime.datetime(yr, mo, dy, hh, mi, ss)
                    while (datetime.datetime.utcnow() - fx).days > 7000: fx += datetime.timedelta(weeks=1024); note = " (radio GPS week rollover, corrected)"
                    yr, mo, dy, hh, mi, ss = fx.year, fx.month, fx.day, fx.hour, fx.minute, fx.second
                except ValueError: pass
                out.append("fix %04d-%02d-%02d %02d:%02d:%02dZ%s" % (yr, mo, dy, hh, mi, ss, note))
            elif tk in (0x37, 0x38):
                n = 1 if tk == 0x37 else 2; rc = int.from_bytes(b[i:i + n], "big"); i += n
                out.append("result: " + LRRP_RESULT.get(rc, "0x%02x" % rc))
            elif tk in (0x51, 0x54, 0x55, 0x66, 0x69):
                lat = _i32(b[i:i + 4]) * 90.0 / 2 ** 31; lon = _i32(b[i + 4:i + 8]) * 180.0 / 2 ** 31; i += 8
                if tk == 0x51: i += 2                  # + radius
                elif tk == 0x54: i += 5                # + radius + altitude
                elif tk == 0x55: i += 2
                elif tk == 0x69: i += 3                # + altitude
                if -90 <= lat <= 90 and -180 <= lon <= 180 and (lat or lon):
                    pos = {"lat": round(lat, 6), "lon": round(lon, 6)}
                    out.append("%.5f, %.5f" % (lat, lon))
            elif tk == 0x56:                           # heading, 2-degree units
                h = b[i] * 2; i += 1
                if pos: pos["heading"] = h
                out.append("heading %d°" % h)
            elif tk == 0x6c:                           # horizontal speed (ufloat: int.frac, km/h)
                n = 1
                while i + n < end and b[i + n - 1] & 0x80: n += 1
                v = 0
                for k in range(n): v = (v << 7) | (b[i + k] & 0x7f)
                i += n
                if i < end: frac = b[i]; i += 1
                else: frac = 0
                spd = v + frac / 128.0
                if pos: pos["speed"] = round(spd, 1)
                out.append("%.0f km/h" % spd)
            else:
                break                                  # unknown token: stop rather than mis-parse
        except IndexError:
            break
    return "LRRP " + "; ".join(out), pos

def ars(b):
    """ARS (automatic registration service): radio power-on registration / deregistration / query."""
    if len(b) < 3: return "ARS"
    hdr = b[2]; ptype = hdr & 0x0F
    kind = {0x0: "device registration (radio on)", 0x1: "device deregistration (radio off)", 0x4: "query", 0xF: "registration ack",
            0x5: "user registration", 0x6: "user deregistration", 0x7: "user registration ack"}.get(ptype, "type %d" % ptype)
    ident = ""
    i = 3
    while i < len(b) and b[i - 1] & 0x80 and i < 6: i += 1          # skip header extension bytes
    for j in range(i, len(b) - 1):
        n = b[j]
        if 1 <= n <= 24 and j + 1 + n <= len(b):
            s = b[j + 1:j + 1 + n]
            if all(32 <= c < 127 for c in s): ident = s.decode(); break
    return "ARS " + kind + (" id '%s'" % ident if ident else "")

def tms(b):
    """TMS text message. The text is UTF-16LE after a short header; pull the longest printable run."""
    best = ""
    for start in range(0, min(len(b), 40)):
        try: s = b[start:len(b) - ((len(b) - start) % 2)].decode("utf-16-le", "ignore")
        except Exception: continue
        run = re.findall(r"[ -~ -ɏ]{3,}", s)
        if run:
            r = max(run, key=len)
            if len(r) > len(best): best = r
    if best: return "TMS text: \"%s\"" % best.strip()
    return "TMS (%d bytes%s)" % (len(b), ", ack" if len(b) <= 6 else "")

# ---- raw LC bytes (FULL LC = header/terminator LC; EMB LC = embedded LC from the voice superframe)
def _full_lc(ch, m, t):
    by = bytes.fromhex(m.group(1).replace(" ", ""))
    _lc_bytes(ch, by[:9], t, int(m.group(2)))

def _emb_raw(ch, m, t):
    _lc_bytes(ch, bytes.fromhex(m.group(1).replace(" ", "")), t, 0, emb=True)

def _cur_call(ch):
    best = None
    for (c, sl), s in SLOTS.items():
        if c == ch and s["call"] and (best is None or s["call"]["last"] > best["last"]): best = s["call"]
    return best

def _lc_bytes(ch, by, t, rs, emb=False):
    flco = by[0] & 0x3F; fid = by[1]
    call = _cur_call(ch)
    if flco in VOICE_FLCO and fid in (0, 0x10) and not emb:
        # Cap Max masks the LC checksum (RAS), so OP25 reports rs_errs=-1 and skips its own VOICE LC line.
        # The bytes are still right: count them, but below the checked EMB/VOICE LC lines.
        dst = int.from_bytes(by[3:6], "big"); src = int.from_bytes(by[6:9], "big")
        if call and dst: call["ids"][(VOICE_FLCO[flco], dst, src)] += 1 if rs < 0 else 3
        return
    if flco == 0x04 or flco in (0x05, 0x06, 0x07):                    # talker alias header / blocks
        if not call: return
        ta = _TA.setdefault(ch, {})
        ta[flco] = by[2:9]
        if 0x04 in ta: _talker_alias(ch, ta, call)
        return
    if flco == 0x08 and call:                                         # in-band GPS (ETSI GPS info LC)
        v = int.from_bytes(by[2:9], "big")
        lon = v >> 24 & 0x1FFFFFF; lat = v & 0xFFFFFF
        if lon & 0x1000000: lon -= 1 << 25
        if lat & 0x800000: lat -= 1 << 24
        la, lo = lat * 180.0 / 2 ** 24, lon * 360.0 / 2 ** 25
        _, _, src = _ident(call)
        if src and (la or lo) and -90 <= la <= 90:
            _position(src, {"lat": round(la, 6), "lon": round(lo, 6)}, t, "gps-lc", CHS[ch]["freq"])

def _talker_alias(ch, ta, call):
    h = ta[0x04]; fmt = h[0] >> 6; n = (h[0] >> 1) & 0x1F
    bits = format(h[0] & 1, "01b") + "".join(format(b, "08b") for b in h[1:])
    for k in (0x05, 0x06, 0x07):
        if k in ta: bits += "".join(format(b, "08b") for b in ta[k])
    try:
        if fmt == 0:
            chars = [chr(int(bits[i:i + 7], 2)) for i in range(0, len(bits) - 6, 7)]
        else:
            bits = bits[1:]
            raw = bytes(int(bits[i:i + 8], 2) for i in range(0, len(bits) - 7, 8))
            chars = list(raw.decode("utf-16-be" if fmt == 3 else ("utf-8" if fmt == 2 else "latin-1"), "ignore"))
        text = "".join(chars)[:n].strip("\x00 ").strip()
    except Exception:
        return
    _, _, src = _ident(call)
    if src and text and len(text) >= min(n, 2) and all(c.isprintable() for c in text):
        cur = q("SELECT ota_alias FROM radios WHERE rid=?", (src,), one=True)
        if not cur or cur[0] != text:
            x("INSERT INTO radios(rid,first,last,ota_alias) VALUES(?,?,?,?) ON CONFLICT(rid) DO UPDATE SET ota_alias=excluded.ota_alias",
              (src, time.time(), time.time(), text))
            COUNTS["talker_alias"] += 1
            if not label("rid", src): set_label("rid", src, text)

# --------------------------------------------------------------------------------- housekeeping thread
def tick():
    """Every 2 s: close calls whose voice stopped, account monitored seconds, flush coverage, rotate windows."""
    last = time.time()
    while True:
        time.sleep(2)
        now = time.time(); dt_ = now - last; last = now
        try:
            with LOCK:
                running = RUN["on"] and H["op25_running"]()
                if running:
                    for (ch, sl), s in list(SLOTS.items()):
                        if s["call"] and now - s["call"]["last"] > HANG + 0.5:
                            _end_call(ch, sl, s["call"]["last"], term=False)
                    if now - RUN["started"] > 8:          # OP25 takes a few seconds to come up
                        for c in CHS.values(): _cov(c["freq"], now, mon=dt_)
                rows = [(RUN["site"], f, mi, a[0], a[1], a[2]) for (f, mi), a in _COV.items()]
                _COV.clear()
            if rows and RUN["site"]:
                with DBL:
                    c = db()
                    c.executemany("INSERT INTO coverage(site,freq,minute,mon,keyed,data) VALUES(?,?,?,?,?,?) "
                                  "ON CONFLICT(site,freq,minute) DO UPDATE SET mon=mon+excluded.mon, keyed=keyed+excluded.keyed, data=data+excluded.data", rows)
                    c.commit()
            if CAL.get("state") == "replug" and not RUN.get("calibrating"):
                replug_check()                    # guided serial fix: waiting for the user to replug the dongle
            if RUN.get("calibrating"):
                pass                              # the calibration has the dongle; it restarts the decoder itself
            elif CAL.get("auto_at") and now >= CAL["auto_at"] and running and not CAL["running"]:
                CAL["auto_at"] = 0                # a new, uncalibrated dongle has run 2 minutes: calibrate it
                CAL.update(state="running", running=True, msg="starting")
                threading.Thread(target=calibrate, kwargs={"auto": True}, daemon=True).start()
            elif RUN["on"] and active() and now - RUN["started"] > 60 and now - max(RUN.get("last_line") or 0, RUN["started"]) > 45:
                COUNTS["stall_restarts"] += 1
                ERRORS.appendleft({"t": now, "err": "no decoder output for 45 s: restarted OP25", "line": ""})
                RUN["started"] = now
                threading.Thread(target=H["op25_start"], daemon=True).start()
            elif (active() and not RUN["on"] and "RTL-SDR not found" in (RUN.get("err") or "")
                  and now - RUN.get("hotplug_at", 0) >= 10):
                RUN["hotplug_at"] = now           # dongle missing at start: begin as soon as it is plugged in
                if rtl_present():
                    COUNTS["rtl_hotplug"] += 1
                    threading.Thread(target=H["op25_start"], daemon=True).start()
            elif running and len(RUN["wins"]) > len(RUN["assign"]):
                site = active_site() or {}
                if now - RUN["rot_at"] >= float(site.get("dwell") or 300):
                    RUN["rot"] = (RUN["rot"] + len(RUN["assign"])) % len(RUN["wins"]); RUN["rot_at"] = now
                    threading.Thread(target=H["op25_start"], daemon=True).start()
        except Exception as e:
            RUN["err"] = "tick: %s" % e

# --------------------------------------------------------------------------------- frequency + gain calibration
# Old RTL dongles (no TCXO) are tens of ppm off and drift a few ppm as they warm up; a DMR receiver more than
# ~500 Hz off loses most bursts. Calibrate = pause the decoder, capture raw IQ next to a carrier that is always on
# (a Capacity Max / P25 control channel, else NOAA weather radio), find where the dongle sees it, then step the
# gain on that carrier and keep the setting with the best signal-to-noise. Captures are tuned 200 kHz away from
# the carrier so the RTL's DC spike can't be mistaken for it. The correction is kept to 0.1 ppm: the RTL driver
# only takes whole ppm, build_cfg() puts the remainder into each channel's tuning.
CAL = {"state": "idle", "msg": "", "results": [], "gains": [], "ppm": None, "gain": None, "t": 0, "running": False}
NOAA = [162.400, 162.425, 162.450, 162.475, 162.500, 162.525, 162.550]
CAL_OFF = 200e3
CAL_RATE = 1024000
GAINS = [28.0, 33.8, 37.2, 40.2, 42.1, 44.5, 48.0]      # R820T steps worth trying (below 28 is too deaf)

def cal_refs(extra=None):
    """Reference carriers to try, best first (MHz)."""
    out = []
    def add(f, why, own=False):
        try: f = round(float(f), 5)
        except (TypeError, ValueError): return
        if 25 < f < 1750 and all(abs(f - r["f"]) > 0.001 for r in out): out.append({"f": f, "why": why, "site": own})
    if extra: add(extra, "entered")
    site = active_site() or {}
    chans = site.get("channels") or []
    # Capacity Max moves its control channel between the primary and the alternate: try both, the one that
    # is carrying it right now measures steady and strong
    for c in chans:
        if re.search(r"control", c.get("label") or "", re.I) and not re.search(r"alt", c.get("label") or "", re.I):
            add(c["freq"], "%s control channel" % (site.get("name") or "site").split(" - ")[0], True)
    for c in chans:
        if re.search(r"control", c.get("label") or "", re.I): add(c["freq"], "alternate control channel", True)
    try:
        for f in H.get("p25_ccs", lambda: [])(): add(f, "P25 control channel")
    except Exception:
        pass
    for f in NOAA: add(f, "NOAA weather radio")
    return out

def op25_gains(g):
    """multi_rx does int(gain): 'LNA:33.8' would crash it. Whole dB; the tuner snaps to its nearest step."""
    out = []
    for part in str(g or "LNA:40").split(","):
        name, _, v = part.partition(":")
        try: out.append("%s:%d" % (name.strip() or "LNA", int(round(float(v)))))
        except ValueError: out.append(part.strip())
    return ",".join(out) or "LNA:40"

def _gain_of(site):
    m = re.search(r"([\d.]+)", str((site or {}).get("gain") or ""))
    return float(m.group(1)) if m else 40.0

def _capture(args, fc, gain, secs):
    """Raw IQ from the dongle with no correction applied -> (psd, freqs, clipped fraction)."""
    import numpy as np
    path = os.path.join(H.get("tmp") or "/tmp", "cal_iq.bin")
    dev = _rtl_index(args)
    try:
        r = subprocess.run(["rtl_sdr", "-d", dev, "-f", str(int(fc)), "-s", str(CAL_RATE), "-g", "%g" % gain,
                            "-n", str(int(CAL_RATE * secs)), path], capture_output=True, text=True, timeout=25)
        raw = np.fromfile(path, dtype=np.uint8) if os.path.exists(path) else np.zeros(0, np.uint8)
    finally:
        try: os.remove(path)
        except Exception: pass
    if raw.size < CAL_RATE * secs:
        raise RuntimeError("capture failed: %s" % (((r.stderr or "").strip().splitlines() or ["no samples"])[-1]))
    clip = float(np.mean((raw == 0) | (raw == 255)))
    raw = raw.astype(np.float32) - 127.5
    iq = (raw[0::2] + 1j * raw[1::2])[CAL_RATE // 4:]              # skip the tuner settling
    n = 1 << 15; segs = len(iq) // n; win = np.hanning(n); psd = np.zeros(n)
    for k in range(segs):
        psd += np.abs(np.fft.fftshift(np.fft.fft(iq[k * n:(k + 1) * n] * win))) ** 2
    return psd, np.fft.fftshift(np.fft.fftfreq(n, 1.0 / CAL_RATE)) + fc, clip

def _rtl_index(args):
    """rtl_sdr -d wants an index; a serial like 00000001 would be read as index 1 (whatever dongle that is),
    so look the serial up in librtlsdr the way OP25/gr-osmosdr does."""
    sn = _arg_serial(args)
    if not sn:
        m = re.search(r"rtl=(\d+)", args or ""); return m.group(1) if m else "0"
    try:
        import ctypes
        i = ctypes.CDLL("librtlsdr.so.0").rtlsdr_get_index_by_serial(sn.encode())
        if i >= 0: return str(i)
    except Exception:
        pass
    raise RuntimeError("RTL-SDR with serial %s not found" % sn)

def _carrier(psd, freqs, fc, ft, center_ppm, span_ppm):
    """Strongest ~10 kHz wide signal within span_ppm of where a dongle off by center_ppm shows ft
    (with no correction it appears at ft*(1-ppm)). -> {ppm, snr} or {err}"""
    import numpy as np
    exp, span = ft * (1 - center_ppm * 1e-6), span_ppm * 1e-6 * ft
    sel = (freqs > exp - span) & (freqs < exp + span)
    if sel.sum() < 10: return {"err": "search window outside the capture"}
    p, fr = psd[sel], freqs[sel]
    k = max(1, int(10e3 / (freqs[1] - freqs[0])))
    peak = fr[int(np.argmax(np.convolve(p, np.ones(k), "same")))]
    far = (np.abs(freqs - peak) > 30e3) & (np.abs(freqs - fc) > 5e3) & (np.abs(freqs - fc) < CAL_RATE * 0.4)
    noise = float(np.median(psd[far])) if far.any() else float(np.median(psd))
    near = (freqs > peak - 7e3) & (freqs < peak + 7e3)
    pw = np.clip(psd[near] - noise, 0, None)
    if pw.sum() <= 0: return {"err": "no carrier"}
    centroid = float((pw * freqs[near]).sum() / pw.sum())
    snr = 10 * np.log10(float(psd[(freqs > peak - 5e3) & (freqs < peak + 5e3)].mean()) / max(noise, 1e-9))
    return {"ppm": round(-(centroid - ft) / ft * 1e6, 2), "snr": round(snr, 1)}

def _measure(args, f_mhz, prior_ppm, gain=40.0, secs=3):
    """One capture: {f, ppm, snr, clip} or {f, err}. ppm = the dongle's absolute error (captured with -p 0)."""
    ft = f_mhz * 1e6; fc = ft - CAL_OFF
    try:
        psd, freqs, clip = _capture(args, fc, gain, secs)
    except Exception as e:
        return {"f": f_mhz, "err": str(e)}
    # first near the current correction (can't be fooled by a neighbour); if nothing is there the dongle may
    # be a different one (TCXO ~0, old ones up to ~100): search wide around 0
    r = _carrier(psd, freqs, fc, ft, prior_ppm, 25) if prior_ppm else {"snr": -99}
    if r.get("snr", -99) < 10:
        w = _carrier(psd, freqs, fc, ft, 0.0, 120)
        if w.get("snr", -99) > r.get("snr", -99): r = w
    r.update(f=f_mhz, clip=round(clip * 100, 2), gain=gain)
    return r

# ------------------------------------------------------------------ which dongle is plugged in
# Two dongles can share a serial (most ship as 00000001), so a correction is stored per maker + model + serial.
TCXO_RE = re.compile(r"smart|tcxo|blog|v3|v4|xtr", re.I)

def _arg_serial(args):
    """rtl=<serial> -> serial; rtl=0 / rtl=1 (a device index) -> None."""
    m = re.search(r"rtl=(\S+)", args or "")
    return m.group(1) if m and not (m.group(1).isdigit() and len(m.group(1)) < 3) else None

def all_dongles():
    """[(id 'Maker Model SN serial', serial)] for every RTL on USB, from sysfs (works while they are open)."""
    out = []
    base = "/sys/bus/usb/devices"
    for d in sorted(os.listdir(base)) if os.path.isdir(base) else []:
        p = os.path.join(base, d)
        try:
            if open(os.path.join(p, "idVendor")).read().strip() != "0bda": continue
            if open(os.path.join(p, "idProduct")).read().strip() not in ("2838", "2832"): continue
        except Exception:
            continue
        rd = lambda f: (open(os.path.join(p, f)).read().strip() if os.path.exists(os.path.join(p, f)) else "")
        mk, pr, sn = rd("manufacturer"), rd("product"), rd("serial")
        out.append((" ".join(x for x in (mk, pr, "SN " + sn if sn else "") if x) or "RTL-SDR", sn))
    return out

def dongle_id(serial=None):
    """Id of the RTL with that serial, or of the one in use (SDR_ARGS serial; with rtl=<index>, the first)."""
    ds = all_dongles()
    if serial: return next((i for i, s in ds if s == serial), None)
    want = _arg_serial(H["dev"].get("args"))
    if want: return next((i for i, s in ds if s == want), None) or (ds[0][0] if ds else None)
    # rtl=<index>: librtlsdr's device order isn't sysfs order, so ask it which dongle that index is
    m = re.search(r"rtl=(\d+)", H["dev"].get("args") or "rtl=0")
    try:
        import ctypes
        lib = ctypes.CDLL("librtlsdr.so.0"); a, b, c = (ctypes.create_string_buffer(256) for _ in range(3))
        if lib.rtlsdr_get_device_usb_strings(int(m.group(1)) if m else 0, a, b, c) == 0:
            mk, pr, sn = (x.value.decode(errors="replace") for x in (a, b, c))
            return " ".join(x for x in (mk, pr, "SN " + sn if sn else "") if x) or "RTL-SDR"
    except Exception:
        pass
    return ds[0][0] if ds else None

def dongle_sync():
    """Use the stored correction for the dongle that is plugged in. A dongle never seen before starts at 0
    (the old one's correction would put it tens of kHz off) and, unless it is a TCXO model, is calibrated
    automatically once it has run a couple of minutes."""
    did = dongle_id()
    if not did: return None
    known = meta_get("dongle_ppm") or {}
    last = meta_get("dongle_last")
    dev = H["dev"]
    if did in known:
        dev["ppm"] = float(known[did])
    elif not last:                     # first dongle ever seen here: it is the one SDR_PPM was set for
        known[did] = float(dev.get("ppm") or 0.0); meta_set("dongle_ppm", known)
    else:
        dev["ppm"] = 0.0
        known[did] = 0.0; meta_set("dongle_ppm", known)
        if not TCXO_RE.search(did): CAL["auto_at"] = time.time() + 120
        ERRORS.appendleft({"t": time.time(), "err": "new SDR %s: frequency correction reset to 0%s" % (
            did, "" if TCXO_RE.search(did) else ", calibrating automatically in 2 minutes"), "line": ""})
    if did != last: meta_set("dongle_last", did)
    return did

def split_ppm(ppm):
    """The driver takes whole ppm; the rest goes into the channel tuning. -> (whole, remainder)"""
    w = int(round(float(ppm or 0.0)))
    return w, float(ppm or 0.0) - w

def _save_ppm(ppm, ref):
    dev = H["dev"]
    dev["ppm"] = float(ppm)
    saved = False
    try:          # the service's start-up setting, so P25 and the next start use it too (needs sudo -n; best effort)
        path = "/etc/default/sdr-looking-glass"
        txt = open(path).read() if os.path.exists(path) else ""
        line = "SDR_PPM=%g" % ppm
        txt = re.sub(r"(?m)^SDR_PPM=.*$", line, txt) if re.search(r"(?m)^SDR_PPM=", txt) else txt + ("" if txt.endswith("\n") or not txt else "\n") + line + "\n"
        saved = subprocess.run(["sudo", "-n", "tee", path], input=txt, capture_output=True, text=True, timeout=10).returncode == 0
    except Exception:
        pass
    did = dongle_id()
    if did:
        known = meta_get("dongle_ppm") or {}; known[did] = float(ppm); meta_set("dongle_ppm", known)
    meta_set("ppm_cal", {"args": dev["args"], "dongle": did, "ppm": ppm, "t": time.time(), "ref": ref, "in_env": saved})

def calibrate(extra=None, auto=False):
    dev = H["dev"]; prior = float(dev.get("ppm") or 0.0)
    site = active_site()
    g0 = _gain_of(site)
    CAL.update(state="running", msg="pausing the decoder", results=[], gains=[], ppm=None, gain=None,
               t=time.time(), running=True, prior=prior, auto=auto)
    RUN["calibrating"] = True
    good = []
    try:
        H["op25_stop"](); RUN["on"] = False
        time.sleep(1.5)
        if not rtl_present():
            CAL.update(state="error", msg="no RTL-SDR plugged in"); return
        main_sn = _arg_serial(dev["args"])
        if any(s == main_sn or not main_sn for s, _ in dupes()):
            CAL.update(state="error", msg="two SDRs report the same serial number, so the station can't tell which one "
                       "it is measuring. Use 'Give it its own serial' above first.")
            return
        # 1. find a steady reference and the dongle's error, at the site's current gain
        for ref in cal_refs(extra)[:8]:
            CAL["msg"] = "finding a reference: %.4f MHz (%s)" % (ref["f"], ref["why"])
            r = _measure(dev["args"], ref["f"], prior, g0)
            r["why"] = ref["why"]; r["site"] = ref.get("site")
            if "ppm" in r and r["snr"] >= 10: good.append(r)
            elif "ppm" in r: r["weak"] = True
            CAL["results"].append(r)
            if any(g["snr"] >= 18 for g in good) or (len(good) >= 2 and
                                                    max(g["ppm"] for g in good) - min(g["ppm"] for g in good) <= 2):
                break
            if good and len(CAL["results"]) - CAL["results"].index(good[-1]) > 2:
                break                             # one usable reading and nothing better nearby: keep it short
        if not good:
            CAL.update(state="error", msg="no reference signal strong enough (antenna connected? try entering a "
                       "frequency that is always on the air)")
            return
        # the gain is judged on a carrier in the site's own band (the site's control channel best): a strong P25
        # control channel 400 MHz away says little about overload or noise on 453/460 MHz
        own = [g for g in good if g.get("site")]
        sf = [float(c["freq"]) for c in ((site or {}).get("channels") or [])]
        near = [g for g in good if sf and min(abs(g["f"] - f) for f in sf) <= 30]
        ref = max(own or near or good, key=lambda g: g["snr"])
        judge_gain = bool(own or near)
        est = ref["ppm"]
        # 2. gain: step through the tuner's gains on that carrier, then re-check the best two (a control channel
        #    that hops to its alternate mid-sweep would otherwise look like a bad gain)
        snr = {}; clips = {}; ppms = [g["ppm"] for g in good]
        def at(g):
            CAL["msg"] = "gain %g dB on %.4f MHz" % (g, ref["f"])
            m = _measure(dev["args"], ref["f"], est, g, secs=2)
            if "ppm" in m:
                snr[g] = max(snr.get(g, -99), m["snr"]); clips[g] = max(clips.get(g, 0), m["clip"])
                if m["snr"] >= 10 and m["clip"] < 0.5: ppms.append(m["ppm"])
            CAL["gains"] = [{"gain": k, "snr": snr[k], "clip": clips[k]} for k in sorted(snr)]
        if judge_gain:
            for g in GAINS: at(g)
            for g in sorted(snr, key=lambda k: -snr[k])[:2]: at(g)
        ok = {g: s for g, s in snr.items() if clips.get(g, 0) < 0.5} or snr
        gain = None
        if ok:
            top = max(ok.values())
            gain = min(g for g, s in ok.items() if s >= top - 0.5)   # best signal; the lower gain on a near-tie
        # 3. the correction: median of every clean reading, to 0.1 ppm
        ppms.sort(); ppm = round(ppms[len(ppms) // 2], 1)
        _save_ppm(ppm, ref["f"])
        if gain is not None and site and abs(gain - g0) > 0.05:
            site = dict(site); site["gain"] = "LNA:%d" % int(round(gain)); save_site(site)
        # 4. the site's other dongles: frequency only, on the same reference at the same gain
        known = meta_get("dongle_ppm") or {}; others = []
        main_id = dongle_id(); ds = all_dongles(); sers = [s for _, s in ds]
        for did, sn in ds:                        # every other dongle plugged in, used by this site or not
            if did == main_id: continue
            if sers.count(sn) > 1:
                others.append("%s: shares serial %s with another SDR, see the SDR panel" % (did, sn)); continue
            CAL["msg"] = "second SDR: %s" % did
            rs = [_measure("rtl=%s" % sn, ref["f"], float(known.get(did, 0.0)), gain if gain is not None else g0)
                  for _ in range(2)]
            for r in rs: r["why"] = did; CAL["results"].append(r)
            ok2 = sorted(r["ppm"] for r in rs if "ppm" in r and r["snr"] >= 10)
            if ok2:
                p2 = round(ok2[len(ok2) // 2], 1); known[did] = p2; meta_set("dongle_ppm", known)
                others.append("%s %+.1f ppm" % (did, p2))
            else:
                others.append("%s: no usable signal" % did)
        g_txt = ("gain %g dB (was %g)" % (gain, g0)) if gain is not None else \
                "gain left at %g dB (no steady signal in this site's band to judge it by)" % g0
        CAL.update(state="done", ppm=ppm, gain=gain,
                   msg="%scorrection %+.1f ppm (was %+.1f), %s; reference %.4f MHz %.0f dB above noise%s"
                   % ("automatic: " if auto else "", ppm, CAL["prior"], g_txt, ref["f"],
                      snr.get(gain, ref["snr"]) if gain is not None else ref["snr"],
                      "; second SDR " + "; ".join(others) if others else ""))
        COUNTS["calibrations"] += 1
    except Exception as e:
        CAL.update(state="error", msg="calibration failed: %s" % e)
    finally:
        CAL["running"] = False; CAL["t"] = time.time()
        RUN["calibrating"] = False; RUN["started"] = time.time()
        threading.Thread(target=H["op25_start"], daemon=True).start()

def sdr_alert(site):
    """Short text for Touch View when the dongles need the user (None when all is well)."""
    try:
        if CAL.get("state") == "replug" and CAL.get("replug"): return "unplug and replug the %s" % CAL["replug"]["name"]
        if dupes(): return "two SDRs share a serial: More → Setup"
        present = {s for _, s in all_dongles()}
        if any(s not in present for s in (site or {}).get("rtls") or []): return "second SDR missing: check the hub"
    except Exception:
        pass
    return None

def dupes():
    """[(serial, [ids])] for serials more than one plugged-in dongle reports (most ship as 00000001)."""
    ds = all_dongles(); out = []
    for s in sorted({s for _, s in ds}):
        ids = [i for i, x in ds if x == s]
        if len(ids) > 1: out.append((s, ids))
    return out

def _fix_target():
    """Which dongle of a shared-serial pair gets a new serial: not the main one (keeps its correction and the
    SDR_ARGS pin); between identical twins either."""
    d = dupes()
    if not d: return None, None
    s, ids = d[0]; main = dongle_id()
    return next((i for i in ids if i != main), ids[-1]), s

def serial_fix():
    """Step 1 of the guided fix: write a new serial into one dongle's EEPROM. It only shows after a replug
    (step 2, the user); tick() notices it and runs a calibration (step 3)."""
    import ctypes
    target, old = _fix_target()
    if not target: raise ValueError("no two SDRs share a serial number")
    used = {s for _, s in all_dongles()} | {k.rsplit("SN ", 1)[-1] for k in (meta_get("dongle_ppm") or {})}
    n = 2
    while "%08d" % n in used: n += 1
    new = "%08d" % n
    mk_pr = target.rsplit(" SN ", 1)[0]
    RUN["calibrating"] = True
    try:
        H["op25_stop"](); RUN["on"] = False; time.sleep(1.5)
        lib = ctypes.CDLL("librtlsdr.so.0"); idx = None
        for i in range(lib.rtlsdr_get_device_count()):
            m, p, s = (ctypes.create_string_buffer(256) for _ in range(3))
            if lib.rtlsdr_get_device_usb_strings(i, m, p, s) != 0: continue
            name = " ".join(x for x in (m.value.decode(errors="replace"), p.value.decode(errors="replace")) if x)
            if s.value.decode(errors="replace") == old and name == mk_pr: idx = i
        if idx is None: raise RuntimeError("could not find %s" % target)
        r = subprocess.run(["rtl_eeprom", "-d", str(idx), "-s", new], input="y\n", capture_output=True, text=True, timeout=30)
        if "successfully written" not in (r.stdout + r.stderr):
            raise RuntimeError("the dongle refused the new serial: %s" % ((r.stderr or r.stdout).strip().splitlines() or ["?"])[-1])
        known = meta_get("dongle_ppm") or {}
        if target in known: known["%s SN %s" % (mk_pr, new)] = known[target]; meta_set("dongle_ppm", known)
        CAL.update(state="replug", running=False, results=[], gains=[],
                   replug={"name": mk_pr, "old": old, "new": new, "t": time.time()},
                   msg="Unplug the %s and plug it back in." % mk_pr)
        return CAL["replug"]
    finally:
        RUN["calibrating"] = False; RUN["started"] = time.time()
        threading.Thread(target=H["op25_start"], daemon=True).start()

def replug_check():
    """From tick(): the dongle came back with its new serial -> use it on the active site, then calibrate all."""
    rp = CAL.get("replug") or {}
    if CAL.get("state") != "replug" or not rp: return
    if not any(s == rp["new"] for _, s in all_dongles()): return
    site = active_site()
    if site and rp["new"] != _arg_serial(H["dev"].get("args")) and rp["new"] not in (site.get("rtls") or []):
        site = dict(site); site["rtls"] = list(site.get("rtls") or []) + [rp["new"]]; save_site(site)
    CAL["replug"] = None
    CAL.update(state="running", running=True, msg="the %s is back as serial %s: calibrating" % (rp["name"], rp["new"]))
    threading.Thread(target=calibrate, daemon=True).start()

def cal_status():
    d = {k: CAL.get(k) for k in ("state", "msg", "results", "gains", "ppm", "gain", "t", "running")}
    d["current"] = float(H["dev"].get("ppm") or 0.0)
    d["site_gain"] = _gain_of(active_site())
    d["last"] = meta_get("ppm_cal")
    d["refs"] = cal_refs()[:4]
    try:
        d["dongle"] = dongle_id()
        known = meta_get("dongle_ppm") or {}
        d["dongles"] = [{"id": i, "serial": s, "main": i == d["dongle"], "ppm": known.get(i),
                         "in_site": s in ((active_site() or {}).get("rtls") or [])} for i, s in all_dongles()]
        d["dupes"] = [{"serial": s, "ids": ids} for s, ids in dupes()]
        t, _ = _fix_target(); d["fix_target"] = t.rsplit(" SN ", 1)[0] if t else None
        present = {s for _, s in all_dongles()}
        d["missing"] = [s for s in ((active_site() or {}).get("rtls") or []) if s not in present]
        d["replug"] = CAL.get("replug") if CAL.get("state") == "replug" else None
    except Exception:
        d["dongle"] = None; d["dongles"] = []; d["dupes"] = []; d["missing"] = []
    return d

# --------------------------------------------------------------------------------- signal strength
# OP25's demodulator has a channel power probe (the lg-rssi patch: get_level_db, dBFS of the channel-filtered
# IF). multi_rx reports it per decoder through its http terminal; tk_lgslot lists the decoders for it.
TERM_PORT = 8085
GLYRE = re.compile(r"gly_errs=(\d+)")

def _term(cmds, timeout=1.0):
    import urllib.request
    req = urllib.request.Request("http://127.0.0.1:%d/" % TERM_PORT, data=json.dumps(cmds).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode() or "[]")

def level_loop():
    while True:
        time.sleep(1.0)
        if not RUN["on"] or RUN.get("calibrating") or time.time() - RUN["started"] < 6: continue
        try:
            resp = _term([{"command": "update", "arg1": 0, "arg2": 0}])
        except Exception:
            continue
        cu = next((m for m in resp if isinstance(m, dict) and m.get("json_type") == "channel_update"), None)
        if not cu: continue
        now = time.time()
        with LOCK:
            hz = RUN.get("chhz") or []
            for k in cu.get("channels") or []:
                c = cu.get(str(k)) or {}
                try: f = float(c.get("freq") or 0)
                except (TypeError, ValueError): continue
                idx = min(range(len(hz)), key=lambda i: abs(hz[i] - f)) if hz else None
                if idx is None or abs(hz[idx] - f) > 3000 or idx not in CHS: continue
                st = CHS[idx]
                lv = c.get("level")
                if lv is not None:
                    st["lvl"].append((now, float(lv), now - st["last_key"] < 1.5))
                if c.get("error") is not None: st["ferr"] = c.get("error")

def signal(st, now):
    """Per channel: level now (dBFS), how far above the idle floor it is when keyed, and burst quality."""
    out = {}
    lv = [x for x in st.get("lvl") or () if now - x[0] < 600]
    if lv:
        out["level"] = round(lv[-1][1], 1)
        keyed = sorted(v for t, v, k in lv if k and now - t < 120)
        idle = sorted(v for t, v, k in lv if not k)
        if keyed: out["keyed_level"] = round(keyed[len(keyed) // 2], 1)
        if keyed and len(idle) >= 5:
            out["over_noise"] = round(keyed[len(keyed) // 2] - idle[len(idle) // 5], 1)
    g = [e for t, e in st.get("gly") or () if now - t < 60]
    if len(g) >= 20:
        out["bursts"] = len(g)
        out["clean"] = round(100.0 * sum(1 for e in g if e == 0) / len(g))
        out["ber"] = round(100.0 * sum(g) / (20.0 * len(g)), 1)     # slot type is a 20-bit Golay word
        out["grade"] = "strong" if out["clean"] >= 85 else "good" if out["clean"] >= 70 else "fair" if out["clean"] >= 50 else "weak"
    g10 = [e for t, e in st.get("gly") or () if now - t < 10]     # fast version for aiming an antenna
    if len(g10) >= 8:
        out["clean10"] = round(100.0 * sum(1 for e in g10 if e == 0) / len(g10))
        out["bursts10"] = len(g10)
    if st.get("ferr") is not None: out["freq_err"] = st["ferr"]
    return out

_TODAY = {"t": 0, "key": None, "v": None}

def today_totals(site_id, now):
    """Calls / airtime / GPS fixes since midnight for the header and Touch View, refreshed every second:
    finished calls from the database (cached 2 s) plus the calls on the air right now."""
    mid = time.mktime(datetime.date.today().timetuple())
    if _TODAY["key"] != (site_id, mid) or now - _TODAY["t"] > 2:
        r = q("SELECT COUNT(*), COALESCE(SUM(dur),0) FROM calls WHERE site=? AND start>=?", (site_id, mid), one=True)
        p = q("SELECT COUNT(*) FROM positions WHERE site=? AND ts>=?", (site_id, mid), one=True)
        _TODAY.update(t=now, key=(site_id, mid), v=(r[0] or 0, float(r[1] or 0), p[0] or 0))
    n, air, pos = _TODAY["v"]
    on = [s["call"] for s in SLOTS.values() if s.get("call")]
    return {"calls": n + len(on), "air": round(air + sum(max(0.0, now - c["start"]) for c in on), 1),
            "positions": pos, "on_air": len(on)}

STAT_TABLES = ("calls", "grants", "data_msgs", "positions", "coverage")

def clear_stats(site_id=None):
    """Delete logged traffic (calls, grants, data, GPS fixes, monitored time) for one site, or all when None.
    Kept: sites, radio / talkgroup names, aliases, learned logical channels, calibration."""
    n = 0
    with DBL:
        c = db()
        for t in STAT_TABLES:
            cur = c.execute("DELETE FROM %s WHERE site=?" % t, (site_id,)) if site_id else c.execute("DELETE FROM %s" % t)
            n += max(cur.rowcount, 0)
        c.commit()
    if not site_id or site_id == RUN.get("site"):
        with LOCK:
            RECENT.clear(); GRANTS_R.clear(); DATA_R.clear(); _COV.clear(); COUNTS.clear(); UNK.clear(); ERRORS.clear()
    return n

# --------------------------------------------------------------------------------- live snapshot
def live():
    with LOCK:
        site = active_site()
        now = time.time()
        chans = []
        idx = {f: i for i, f in enumerate(RUN["chmap"])}
        for c in (site or {}).get("channels", []):
            f = c["freq"]; i = idx.get(f); st = CHS.get(i) if i is not None else None
            slots = []
            for sl in (1, 2):
                s = SLOTS.get((i, sl - 1)) if i is not None else None
                call = s["call"] if s else None
                cfg = c.get("ts%d" % sl) or {}
                d = {"slot": sl, "cfg_tg": cfg.get("tg"), "cfg_label": cfg.get("label") or label("tg", cfg.get("tg"))}
                if call:
                    ctype, tg, src = _ident(call)
                    d.update(active=True, tg=tg, src=src, ctype=ctype, tglabel=label("tg", tg), srclabel=label("rid", src),
                             secs=round(now - call["start"], 1), enc=call["enc"], emerg=call["emerg"], algid=call["algid"])
                elif s and now - s.get("idle", 0) < 3:
                    d.update(hang=True)
                slots.append(d)
            chans.append({"freq": f, "label": c.get("label"), "cc": c.get("cc"), "mode": c.get("mode", "dmr"),
                          "monitored": st is not None, "audio_port": (AUDIO_PORT0 + i) if i is not None else None,
                          "keyed": bool(st and now - st["last_key"] < 1.5),
                          "last": st["last"] if st else None,
                          "cc_seen": (st["cc_seen"].most_common(1)[0][0] if st and st["cc_seen"] else None),
                          "signal": signal(st, now) if st else {},
                          "slots": slots})
        wins = RUN["wins"]
        return {"enabled": active(), "running": RUN["on"] and H["op25_running"](), "site": site, "err": RUN["err"],
                "calibrating": bool(RUN.get("calibrating")), "ppm": float(H["dev"].get("ppm") or 0.0),
                "today": today_totals((site or {}).get("id") or "", now) if site else None,
                "sdr_alert": sdr_alert(site),
                "windows": [dict(w, monitored=(i in RUN["assign"])) for i, w in enumerate(wins)],
                "rotating": len(wins) > len(RUN["assign"]) if wins else False,
                "next_rotate": (RUN["rot_at"] + float((site or {}).get("dwell") or 300) - now) if len(wins) > len(RUN["assign"]) else None,
                "devices": [d["args"] for d in RUN["devices"]], "channels": chans,
                "recent": list(RECENT)[:60], "grants": list(GRANTS_R)[:60], "data": list(DATA_R)[:60],
                "counts": dict(COUNTS), "unhandled": dict(UNK.most_common(12)), "lines": RUN["lines"], "speaker": speaker_status(), "errors": list(ERRORS)[:10],
                "lpcn": [{"lpcn": r[0], "freq": r[1], "how": r[2]} for r in q("SELECT lpcn,freq,how FROM lpcn WHERE site=? ORDER BY lpcn", (RUN["site"] or "",))]}

# --------------------------------------------------------------------------------- statistics
def erlang_b(a, n):
    b = 1.0
    for k in range(1, n + 1): b = a * b / (k + a * b)
    return b

def channels_for(a, gos=0.01):
    n = 0
    while erlang_b(a, n) > gos and n < 200: n += 1
    return n

def stats(site_id, t0, t1):
    """Everything the Traffic tab shows, for calls in [t0, t1)."""
    site = sites().get(site_id) or {"channels": []}
    calls = q("SELECT freq,slot,start,end,dur,tg,src,enc,emerg,ctype FROM calls WHERE site=? AND start>=? AND start<? ORDER BY start",
              (site_id, t0, t1))
    cov = q("SELECT freq,minute,mon,keyed,data FROM coverage WHERE site=? AND minute>=? AND minute<?", (site_id, int(t0 // 60), int(t1 // 60) + 1))
    grants = q("SELECT ts,op,tg,src,data FROM grants WHERE site=? AND ts>=? AND ts<?", (site_id, t0, t1))
    hour_len = 3600
    # coverage per channel and per hour (seconds monitored)
    mon_ch = collections.Counter(); keyed_ch = collections.Counter(); data_ch = collections.Counter()
    mon_hour = collections.defaultdict(collections.Counter)            # hour -> freq -> secs
    for f, mi, mon, keyed, dsec in cov:
        mon_ch[f] += mon; keyed_ch[f] += keyed; data_ch[f] += dsec
        mon_hour[int(mi * 60 // hour_len)][f] += mon
    # airtime
    air_cs = collections.Counter(); n_cs = collections.Counter()
    air_hour = collections.Counter(); n_hour = collections.Counter()
    air_hour_cs = collections.defaultdict(collections.Counter)
    tg_air = collections.Counter(); tg_n = collections.Counter(); tg_rad = collections.defaultdict(set)
    tg_hour = collections.defaultdict(collections.Counter); tg_enc = collections.Counter(); tg_em = collections.Counter()
    tg_freq = collections.defaultdict(collections.Counter)
    r_air = collections.Counter(); r_n = collections.Counter(); r_tgs = collections.defaultdict(set); r_last = {}
    for f, sl, st, en, du, tg, src, enc, em, ct in calls:
        h = int(st // hour_len); key = "%s/%d" % (f, sl)
        air_cs[key] += du; n_cs[key] += 1; air_hour[h] += du; n_hour[h] += 1; air_hour_cs[h][key] += du
        tk = tg if tg is not None else -1
        tg_air[tk] += du; tg_n[tk] += 1; tg_hour[tk][h] += du; tg_freq[tk][key] += 1
        if src: tg_rad[tk].add(src)
        if enc: tg_enc[tk] += 1
        if em: tg_em[tk] += 1
        if src:
            r_air[src] += du; r_n[src] += 1; r_last[src] = st
            if tg is not None: r_tgs[src].add(tg)
    # Cap Max: PTT counts from grants (covers traffic channels we are not listening to)
    g_tg = collections.Counter(); g_src = collections.Counter(); g_data = 0; g_hour = collections.Counter()
    for ts, op, tg, src, isdata in grants:
        if isdata: g_data += 1; continue
        g_tg[tg] += 1; g_hour[int(ts // hour_len)] += 1
        if src: g_src[src] += 1
    # average PTT length measured on the traffic channels we do hear -> estimate airtime for granted PTTs
    voice_durs = [c[4] for c in calls if c[5] is not None]
    avg_ptt = (sum(voice_durs) / len(voice_durs)) if voice_durs else None

    def cover_frac(h):
        m = mon_hour.get(h)
        if not m: return 0.0
        fs = [c["freq"] for c in site["channels"] if c.get("mode", "dmr") == "dmr"] or list(m)
        return min(1.0, sum(m.get(f, 0) for f in fs) / (len(fs) * hour_len))

    hours = sorted(set(list(air_hour) + list(mon_hour) + list(g_hour)))
    series = []
    for h in hours:
        cf = cover_frac(h)
        erl = (air_hour[h] / hour_len / cf) if cf > 0.02 else None
        series.append({"t": h * hour_len, "air": round(air_hour[h], 1), "calls": n_hour[h], "cover": round(cf, 3),
                       "erl": round(erl, 3) if erl is not None else None, "grants": g_hour.get(h, 0)})
    # heatmap: day-of-week x hour-of-day average erlangs (coverage-corrected)
    hm = collections.defaultdict(list)
    for s in series:
        if s["erl"] is None: continue
        lt = time.localtime(s["t"]); hm[(lt.tm_wday, lt.tm_hour)].append(s["erl"])
    heat = [{"dow": d, "hour": hr, "erl": round(sum(v) / len(v), 3), "n": len(v)} for (d, hr), v in hm.items()]
    busiest = max((s for s in series if s["erl"] is not None), key=lambda s: s["erl"], default=None)
    # channels / slots
    chrows = []
    for c in site["channels"]:
        f = c["freq"]
        for sl in (1, 2):
            key = "%s/%d" % (f, sl); mon = mon_ch.get(f, 0)
            peak = 0.0; peak_t = None
            for h, d in air_hour_cs.items():
                m = mon_hour.get(h, {}).get(f, 0)
                if m > 300 and d.get(key, 0) / m > peak: peak, peak_t = d.get(key, 0) / m, h * hour_len
            cfg = c.get("ts%d" % sl) or {}
            chrows.append({"freq": f, "slot": sl, "label": c.get("label"), "slot_label": cfg.get("label") or label("tg", cfg.get("tg")),
                           "calls": n_cs.get(key, 0), "air": round(air_cs.get(key, 0), 1), "mon": round(mon, 0),
                           "util": round(air_cs.get(key, 0) / mon, 4) if mon > 60 else None,
                           "keyed": round(keyed_ch.get(f, 0) / mon, 4) if mon > 60 else None,
                           "data_secs": round(data_ch.get(f, 0), 1), "peak_util": round(peak, 4), "peak_t": peak_t})
    # talkgroups
    tgrows = []
    for tg in set(tg_n) | set(g_tg):
        bh = 0.0; bh_t = None
        for h, secs in tg_hour[tg].items():
            cf = cover_frac(h)
            if cf > 0.02 and secs / hour_len / cf > bh: bh, bh_t = secs / hour_len / cf, h * hour_len
        tgrows.append({"tg": None if tg == -1 else tg, "label": label("tg", tg) if tg != -1 else "(unidentified)",
                       "calls": tg_n.get(tg, 0), "air": round(tg_air.get(tg, 0), 1),
                       "avg": round(tg_air[tg] / tg_n[tg], 1) if tg_n.get(tg) else None,
                       "radios": len(tg_rad.get(tg, ())), "enc": tg_enc.get(tg, 0), "emerg": tg_em.get(tg, 0),
                       "ptts": g_tg.get(tg, 0), "busy_erl": round(bh, 4), "busy_t": bh_t,
                       "where": [k for k, _ in tg_freq[tg].most_common(3)],
                       "hours": {str(h): round(v, 1) for h, v in tg_hour[tg].items()}})
    tgrows.sort(key=lambda r: (-(r["air"] or 0), -(r["ptts"] or 0)))
    radrows = []
    names = {r[0]: r[1] for r in q("SELECT rid, ota_alias FROM radios WHERE ota_alias IS NOT NULL")}
    lastpos = {r[0]: (r[1], r[2], r[3]) for r in q("SELECT rid, lat, lon, MAX(ts) FROM positions WHERE site=? GROUP BY rid", (site_id,))}
    for rid in set(r_n) | set(g_src):
        radrows.append({"rid": rid, "label": label("rid", rid), "ota": names.get(rid), "calls": r_n.get(rid, 0),
                        "ptts": g_src.get(rid, 0), "air": round(r_air.get(rid, 0), 1), "tgs": sorted(r_tgs.get(rid, ()))[:8],
                        "last": r_last.get(rid), "pos": lastpos.get(rid)})
    radrows.sort(key=lambda r: (-r["air"], -r["ptts"]))
    # concurrency (how many transmissions at once, across the site)
    evs = sorted([(c[2], 1) for c in calls] + [(c[3], -1) for c in calls])
    cur = mx = 0; at = collections.Counter(); prev = None
    for t, d in evs:
        if prev is not None and cur > 0: at[cur] += t - prev
        cur += d; mx = max(mx, cur); prev = t
    mon_total = sum(mon_ch.values())
    total_air = sum(c[4] for c in calls)
    dcounts = {r[0]: r[1] for r in q("SELECT proto, COUNT(*) FROM data_msgs WHERE site=? AND ts>=? AND ts<? GROUP BY proto", (site_id, t0, t1))}
    npos = q("SELECT COUNT(*) FROM positions WHERE site=? AND ts>=? AND ts<?", (site_id, t0, t1), one=True)[0]
    return {"site": site_id, "from": t0, "to": t1,
            "totals": {"calls": len(calls), "air": round(total_air, 1), "radios": len(set(c[6] for c in calls if c[6]) | set(g_src)),
                       "tgs": len(set(c[5] for c in calls if c[5] is not None) | set(g_tg)),
                       "enc": sum(1 for c in calls if c[7]), "emerg": sum(1 for c in calls if c[8]),
                       "ptts": sum(g_tg.values()), "data_grants": g_data, "data": sum(dcounts.values()), "data_by": dcounts,
                       "positions": npos, "monitored_h": round(mon_total / 3600.0, 2),
                       "avg_ptt": round(avg_ptt, 2) if avg_ptt else None,
                       "site_util": round(total_air / (mon_total * 2), 4) if mon_total > 60 else None,
                       "busiest": busiest, "max_concurrent": mx,
                       "busy_hour_paths_1pct": channels_for(busiest["erl"], 0.01) if busiest else None},
            "series": series, "heat": heat, "channels": chrows, "tgs": tgrows[:200], "radios": radrows[:500],
            "concurrency": {str(k): round(v, 1) for k, v in sorted(at.items())}}

# --------------------------------------------------------------------------------- import helper
_TONE = re.compile(r"\bCC\s*\d|\bTG\s*\d|\b(DPL|PL|CSQ|NAC|RAN)\b|^\d+(\.\d)?\s*(PL|DPL)$", re.I)
_LIC = re.compile(r"[A-Z]{1,4}\d{3,4}|RM|BM|M|FB\d?|MO|FX|BMO", re.I)
_MODES = ("DMR", "FMN", "FM", "NFM", "P25", "NXDN", "TRBO", "AM")

def parse_rr(text):
    """RadioReference frequency rows (copied from the page, tab- or space-separated) -> channels.
    Columns: Frequency, License, Type, Tone ('CC 15 / TG 101 / SL 1' or '114 DPL'), Alpha Tag, Description, Mode, Tag.
    Rows with the same frequency merge into one repeater with both slots filled."""
    out = {}
    for ln in text.splitlines():
        if not re.search(r"\d{3}\.\d{2,5}", ln): continue
        cols = ln.split("\t") if "\t" in ln else re.split(r"\s{2,}|\s*\|\s*", ln.strip())
        cols = [c.strip() for c in cols if c.strip()]
        fi = next((i for i, c in enumerate(cols) if re.fullmatch(r"\d{3}\.\d{2,5}", c)), None)
        if fi is None: continue
        f = "%.5f" % float(cols[fi]); rest = cols[fi + 1:]
        ti = next((i for i, c in enumerate(rest) if _TONE.search(c)), None)
        tone = rest[ti] if ti is not None else ""
        after = rest[ti + 1:] if ti is not None else [c for c in rest if not _LIC.fullmatch(c)]
        mode = next((c.upper() for c in after if c.upper() in _MODES), "")
        words = [c for c in after if c.upper() not in _MODES]
        alpha = words[0] if words else ""
        desc = words[1] if len(words) > 1 else ""
        cc = re.search(r"CC\s*(\d+)", tone, re.I); tg = re.search(r"TG\s*(\d+)", tone, re.I); sl = re.search(r"SL\s*(\d)", tone, re.I)
        is_dmr = bool(cc or tg) or mode in ("DMR", "TRBO")
        c = out.get(f)
        if c is None:
            c = out[f] = {"freq": f, "label": "", "cc": None, "mode": "dmr" if is_dmr else "fm", "desc": desc, "_fm": not is_dmr}
        elif is_dmr:
            c["mode"] = "dmr"                         # a frequency shared by analog + DMR is still a DMR repeater
        if cc: c["cc"] = int(cc.group(1))
        if tg: c["ts%s" % (sl.group(1) if sl else "1")] = {"tg": int(tg.group(1)), "label": alpha}
        if not c["label"] or (is_dmr and c.get("_fm")):
            base = re.sub(r"\s*\(?\s*-?\s*\d\s*\)?$", "", desc or alpha).strip()
            c["label"] = base or alpha; c["_fm"] = not is_dmr
    res = []
    for c in sorted(out.values(), key=lambda c: float(c["freq"])):
        c.pop("_fm", None); res.append(c)
    return res

# --------------------------------------------------------------------------------- uConsole speaker
# OP25 streams each repeater's decoded voice (8 kHz, 16-bit mono) on ws://127.0.0.1:9200+i. Here the
# service itself listens to those, decides per repeater whether to play (on/off, all talkgroups or only
# the selected ones, per-repeater mute) using the talkgroup the decoder just read, mixes, and plays it
# on the uConsole's speaker with aplay (PipeWire). Settings live in the database, so any browser
# (the uConsole window or a PC) controls the same speaker.
import socket, base64, queue
LISTENERS = set()              # browsers playing the same mix ("Play in this browser"): one queue each
def _want(): return bool(SPK["on"] or LISTENERS)
SPK_DEFAULT = {"on": False, "mode": "all", "tgs": [], "muted": [], "gain": 2.0}
SPK = dict(SPK_DEFAULT)
SPK_STATE = {"playing": {}, "err": None, "proc": None, "last_audio": 0.0}
_AQ = {}                       # ch -> {"buf": bytearray, "since": first held sample time}
_AQL = threading.Lock()
_LAST_TG = {}                  # ch -> (tg, t) of the most recent call on that repeater (audio tail after the call ends)
CHUNK = 320                    # 20 ms at 8 kHz, 16-bit
PREBUF = 2400                  # 150 ms queued before a repeater starts playing (OP25 delivers in bursts)
HOLD = 1.0                     # s to hold audio while the talkgroup is still unknown

def speaker_load():
    SPK.update(SPK_DEFAULT); SPK.update(meta_get("speaker", {}) or {})

def speaker_set(d):
    for k in ("on", "mode", "tgs", "muted", "gain"):
        if k in d: SPK[k] = d[k]
    SPK["tgs"] = sorted({int(t) for t in SPK.get("tgs") or [] if str(t).strip().lstrip("-").isdigit()})
    SPK["muted"] = sorted({"%.5f" % float(f) for f in SPK.get("muted") or []})
    SPK["mode"] = "selected" if SPK.get("mode") == "selected" else "all"
    try: SPK["gain"] = max(0.25, min(8.0, float(SPK.get("gain") or 1)))
    except Exception: SPK["gain"] = 2.0
    SPK["on"] = bool(SPK.get("on"))
    meta_set("speaker", {k: SPK[k] for k in SPK_DEFAULT})
    return dict(SPK)

def _ws_open(port):
    s = socket.create_connection(("127.0.0.1", port), timeout=3)
    key = base64.b64encode(os.urandom(16)).decode()
    s.sendall(("GET / HTTP/1.1\r\nHost: 127.0.0.1:%d\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
               "Sec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n" % (port, key)).encode())
    hdr = b""
    while b"\r\n\r\n" not in hdr:
        c = s.recv(1024)
        if not c: raise ConnectionError("closed during handshake")
        hdr += c
    if b" 101 " not in hdr.split(b"\r\n", 1)[0]: raise ConnectionError("no websocket upgrade")
    return s, bytearray(hdr.split(b"\r\n\r\n", 1)[1])

def _ws_send(s, op, payload=b""):
    m = os.urandom(4); n = len(payload)
    s.sendall(bytes([0x80 | op, 0x80 | n]) + m + bytes(b ^ m[i % 4] for i, b in enumerate(payload)))

def _ws_reader(ch, port):
    """Feed one repeater's audio into its queue until the speaker is turned off or the port goes away."""
    while _want() and RUN["on"] and RUN["chmap"] and ch < len(RUN["chmap"]):
        try:
            s, buf = _ws_open(port); s.settimeout(2.0)
            while _want() and RUN["on"]:
                while len(buf) < 2:
                    try: c = s.recv(65536)
                    except socket.timeout: c = None
                    if c == b"": raise ConnectionError("closed")
                    if c: buf += c
                    elif not (_want() and RUN["on"]): raise ConnectionError("stopping")
                op = buf[0] & 15; n = buf[1] & 127; hl = 2
                if n == 126: hl = 4
                elif n == 127: hl = 10
                while len(buf) < hl:
                    c = s.recv(65536)
                    if not c: raise ConnectionError("closed")
                    buf += c
                if n == 126: n = int.from_bytes(buf[2:4], "big")
                elif n == 127: n = int.from_bytes(buf[2:10], "big")
                while len(buf) < hl + n:
                    c = s.recv(65536)
                    if not c: raise ConnectionError("closed")
                    buf += c
                payload = bytes(buf[hl:hl + n]); del buf[:hl + n]
                if op == 2:                                   # binary = PCM
                    with _AQL:
                        q_ = _AQ.setdefault(ch, {"buf": bytearray(), "since": None, "t": 0, "primed": False})
                        if q_["since"] is None: q_["since"] = time.time()
                        q_["buf"] += payload; q_["t"] = time.time()
                        if len(q_["buf"]) > 16000 * 3: del q_["buf"][:len(q_["buf"]) - 16000 * 3]   # never more than 3 s behind
                elif op == 9: _ws_send(s, 10, payload)        # ping -> pong
                elif op == 8: break
            try: s.close()
            except Exception: pass
        except Exception:
            pass
        time.sleep(2)

def _gate(ch, now):
    """'play', 'drop' or 'hold' for this repeater's queued audio right now."""
    f = CHS.get(ch, {}).get("freq")
    if f in SPK["muted"]: return "drop", None
    tgs = []
    with LOCK:
        pk = SLOTPICK.get(ch)
        for sl in ((pk - 1,) if pk else (0, 1)):
            s = SLOTS.get((ch, sl)); call = s and s["call"]
            if call:
                _, tg, _ = _ident(call)
                tgs.append(tg)
                if tg is not None: _LAST_TG[ch] = (tg, now)
    if not tgs and ch in _LAST_TG and now - _LAST_TG[ch][1] < 3: tgs = [_LAST_TG[ch][0]]
    known = [t for t in tgs if t is not None]
    if SPK["mode"] == "all": return "play", (known[0] if known else None)
    sel = set(SPK["tgs"])
    hit = [t for t in known if t in sel]
    if hit: return "play", hit[0]
    if known and len(known) == len(tgs): return "drop", known[0]
    return "hold", None

def _aplay():
    p = SPK_STATE.get("proc")
    if p and p.poll() is None: return p
    env = dict(os.environ); env.setdefault("XDG_RUNTIME_DIR", "/run/user/%d" % os.getuid())
    # Through PipeWire (shares the speaker with the desktop); plain ALSA aplay only if PipeWire isn't there,
    # since aplay opens the hardware directly and blocks every other app while it plays.
    p = None
    try:
        p = subprocess.Popen(["pw-cat", "--playback", "--raw", "--format", "s16", "--rate", "8000", "--channels", "1",
                              "--latency", "100ms", "-"], stdin=subprocess.PIPE, stderr=subprocess.DEVNULL, env=env)
        time.sleep(0.15)
        if p.poll() is not None: p = None
    except Exception:
        p = None
    if p is None:
        p = subprocess.Popen(["aplay", "-q", "-t", "raw", "-f", "S16_LE", "-r", "8000", "-c", "1", "--buffer-time=200000"],
                             stdin=subprocess.PIPE, stderr=subprocess.DEVNULL, env=env)
    SPK_STATE["proc"] = p; SPK_STATE["err"] = None
    return p

def _aplay_close():
    p = SPK_STATE.get("proc"); SPK_STATE["proc"] = None
    if p:
        try: p.stdin.close(); p.wait(timeout=2)
        except Exception:
            try: p.kill()
            except Exception: pass

def speaker_loop():
    """Mixer: every 20 ms take one chunk from each repeater allowed to play, mix, write to aplay
    (its blocking write keeps real time). Readers start/stop with the speaker and with TRBO."""
    import numpy as np
    readers = {}; last_pick = 0; clock = 0.0
    while True:
        try:
            if RUN["on"] and time.time() - last_pick > 0.1:
                pick_slots(); last_pick = time.time()
            if not SPK["on"] and SPK_STATE.get("proc"): _aplay_close()
            if not (_want() and RUN["on"] and H["op25_running"]()):
                _aplay_close(); SPK_STATE["playing"] = {}
                with _AQL: _AQ.clear()
                readers = {k: t for k, t in readers.items() if t.is_alive()}
                time.sleep(0.1); continue
            for i, f in enumerate(RUN["chmap"]):             # one reader per monitored repeater
                key = (i, f, RUN["started"])
                if key not in readers or not readers[key].is_alive():
                    readers[key] = threading.Thread(target=_ws_reader, args=(i, AUDIO_PORT0 + i), daemon=True)
                    readers[key].start()
            now = time.time(); mix = None; playing = {}
            with _AQL: chans = [c for c, q_ in _AQ.items() if q_["buf"]]
            for ch in chans:
                g, tg = _gate(ch, now)
                with _AQL:
                    q_ = _AQ.get(ch)
                    if not q_ or not q_["buf"]: continue
                    if g == "drop" or (g == "hold" and q_["since"] and now - q_["since"] > HOLD and SPK["mode"] == "selected"):
                        q_["buf"].clear(); q_["since"] = None; continue
                    if g == "hold": continue
                    stale = now - q_["t"] > 0.12                  # no more audio coming: play out the tail
                    if not q_["primed"]:
                        if len(q_["buf"]) < PREBUF and not stale: continue
                        q_["primed"] = True
                    if len(q_["buf"]) < CHUNK and not stale: continue
                    part = bytes(q_["buf"][:CHUNK]); del q_["buf"][:CHUNK]
                    if not q_["buf"]: q_["since"] = None; q_["primed"] = False
                part += b"\0" * (CHUNK - len(part))
                a = np.frombuffer(part, dtype="<i2").astype(np.int32)
                mix = a if mix is None else mix + a
                playing[CHS.get(ch, {}).get("freq")] = tg
            if mix is None:
                SPK_STATE["playing"] = {}
                if SPK_STATE.get("proc") and now - SPK_STATE["last_audio"] > 3: _aplay_close()   # release the speaker when quiet
                time.sleep(0.02); continue
            SPK_STATE["playing"] = playing; SPK_STATE["last_audio"] = now
            out = np.clip(mix * float(SPK["gain"]), -32768, 32767).astype("<i2").tobytes()
            for lq in list(LISTENERS):
                try: lq.put_nowait(out)
                except queue.Full: pass
            if SPK["on"]:
                p = _aplay()                                   # its blocking write keeps real time
                try: p.stdin.write(out); p.stdin.flush()
                except Exception as e:
                    SPK_STATE["err"] = "speaker: %s (is the audio output available?)" % e; _aplay_close(); time.sleep(1)
            else:                                              # browsers only: keep real time ourselves
                clock = max(clock + 0.02, time.time() - 0.1)
                time.sleep(max(0.0, clock - time.time()))
        except Exception as e:
            SPK_STATE["err"] = "speaker: %s" % e; time.sleep(1)

def speaker_status():
    p = SPK_STATE.get("proc")
    return dict(SPK, playing=[{"freq": f, "tg": t, "tglabel": label("tg", t)} for f, t in SPK_STATE["playing"].items()],
                open=bool(p and p.poll() is None), err=SPK_STATE["err"], listeners=len(LISTENERS))

# --------------------------------------------------------------------------------- web API
def _range(a):
    now = time.time()
    try: t1 = float(a.get("to") or now)
    except Exception: t1 = now
    try: t0 = float(a.get("from") or (t1 - 86400))
    except Exception: t0 = t1 - 86400
    return t0, t1

def _csv(rows, head):
    import io, csv
    b = io.StringIO(); w = csv.writer(b); w.writerow(head); w.writerows(rows); return b.getvalue()

def _iso(t): return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t)) if t else ""

def register(app, hooks):
    """Wire TRBO Monitor into the Looking Glass Flask app. hooks: publish, record_position, op25_start,
    op25_stop, op25_running, dev, tmp, rid_alias, tg_tag."""
    from flask import request, jsonify, send_from_directory, Response
    H.update(hooks)
    db(); seed_presets(); speaker_load(); boot_check(); dongle_sync()
    threading.Thread(target=tick, daemon=True).start()
    threading.Thread(target=speaker_loop, daemon=True).start()
    threading.Thread(target=level_loop, daemon=True).start()

    def restart():
        threading.Thread(target=H["op25_start"], daemon=True).start()

    @app.route("/trbo")
    def trbo_page():
        r = send_from_directory(HERE, "trbo.html"); r.headers["Cache-Control"] = "no-store"; return r

    @app.route("/api/trbo/owner")
    def trbo_owner():
        """For the P25 pages: is TRBO Monitor using the radio right now?"""
        s = active_site() if active() else None
        return jsonify({"active": bool(s), "site": (s or {}).get("name"), "resume_on_boot": bool(meta_get("resume_on_boot", False))})

    @app.route("/api/trbo/live")
    def trbo_live(): return jsonify(live())

    @app.route("/api/trbo/sdr", methods=["POST"])
    def trbo_sdr():
        """Set by hand: {ppm} = this dongle's correction, {gain} = the active site's RTL gain (dB). Restarts
        the decoder."""
        if CAL["running"]: return jsonify(dict(cal_status(), ok=False, err="calibration running"))
        d = request.get_json(silent=True) or {}
        try:
            if d.get("ppm") not in (None, ""):
                p = float(d["ppm"])
                if not -200 <= p <= 200: raise ValueError("correction must be between -200 and +200 ppm")
                _save_ppm(round(p, 1), "manual")
            if d.get("gain") not in (None, ""):
                g = float(d["gain"])
                if not 0 <= g <= 50: raise ValueError("gain must be 0 to 50 dB")
                site = active_site()
                if site:
                    site = dict(site); site["gain"] = "LNA:%d" % int(round(g)); save_site(site)
        except (TypeError, ValueError) as e:
            return jsonify(dict(cal_status(), ok=False, err=str(e)))
        if active(): restart()
        return jsonify(dict(cal_status(), ok=True))

    @app.route("/api/trbo/sdr_serial", methods=["POST"])
    def trbo_sdr_serial():
        """Guided fix for two dongles sharing a serial: writes a new one, then waits for the replug."""
        if CAL["running"]: return jsonify(dict(cal_status(), ok=False, err="calibration running"))
        try: serial_fix()
        except Exception as e: return jsonify(dict(cal_status(), ok=False, err=str(e)))
        return jsonify(dict(cal_status(), ok=True))

    @app.route("/api/trbo/clear", methods=["POST"])
    def trbo_clear():
        """{site: id} clears that site's logged traffic; {all: true} every site's."""
        d = request.get_json(silent=True) or {}
        if d.get("all"): return jsonify({"ok": True, "deleted": clear_stats(None)})
        if not d.get("site"): return jsonify({"ok": False, "err": "no site given"}), 400
        return jsonify({"ok": True, "deleted": clear_stats(d["site"])})

    @app.route("/api/trbo/calibrate", methods=["GET", "POST"])
    def trbo_calibrate():
        """GET: status, current correction and the reference signals it would use. POST {freq?}: start (~20 s,
        the decoder pauses meanwhile)."""
        if request.method == "POST":
            if CAL["running"]: return jsonify(dict(cal_status(), ok=False, err="already calibrating"))
            d = request.get_json(silent=True) or {}
            CAL.update(state="running", running=True, msg="starting", results=[])
            threading.Thread(target=calibrate, args=(d.get("freq") or None,), daemon=True).start()
        return jsonify(dict(cal_status(), ok=True))

    @app.route("/api/trbo/sites", methods=["GET", "POST"])
    def trbo_sites():
        if request.method == "POST":
            s = save_site(request.get_json(force=True) or {})
            if meta_get("active_site") == s["id"] and active(): restart()
            return jsonify({"ok": True, "site": s})
        ss = sites()
        return jsonify({"sites": list(ss.values()), "active": meta_get("active_site"), "enabled": active(),
                        "resume_on_boot": bool(meta_get("resume_on_boot", False)),
                        "plans": {k: plan(v) for k, v in ss.items()}})

    @app.route("/api/trbo/sites/delete", methods=["POST"])
    def trbo_site_del():
        sid = (request.get_json(force=True) or {}).get("id")
        x("DELETE FROM sites WHERE id=?", (sid,))
        if meta_get("active_site") == sid:
            meta_set("active_site", None); meta_set("enabled", False); restart()
        return jsonify({"ok": True})

    @app.route("/api/trbo/activate", methods=["POST"])
    def trbo_activate():
        d = request.get_json(force=True) or {}
        if d.get("site"): meta_set("active_site", d["site"])
        if "resume_on_boot" in d: meta_set("resume_on_boot", bool(d["resume_on_boot"]))
        if "enabled" not in d and "resume_on_boot" in d: return jsonify({"ok": True, "enabled": active()})
        meta_set("enabled", bool(d.get("enabled", True)))
        RUN["rot"] = 0; RUN["rot_at"] = 0
        restart()
        return jsonify({"ok": True, "enabled": active()})

    @app.route("/api/trbo/speaker", methods=["GET", "POST"])
    def trbo_speaker():
        if request.method == "POST": speaker_set(request.get_json(force=True) or {})
        return jsonify(speaker_status())

    @app.route("/api/trbo/audio.pcm")
    def trbo_audio():
        """'Play in this browser': the same filtered mix the uConsole speaker plays, as raw 8 kHz
        16-bit mono PCM over a long HTTP response. A 20 ms block of silence every 5 s while quiet
        lets us notice a browser that went away."""
        lq = queue.Queue(maxsize=250); LISTENERS.add(lq)
        def gen():
            try:
                while True:
                    try: yield lq.get(timeout=5)
                    except queue.Empty: yield b"\0" * CHUNK
            finally:
                LISTENERS.discard(lq)
        return Response(gen(), mimetype="application/octet-stream",
                        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})

    @app.route("/api/trbo/plan", methods=["POST"])
    def trbo_plan(): return jsonify({"windows": plan(_norm_site(request.get_json(force=True) or {}))})

    @app.route("/api/trbo/import_rr", methods=["POST"])
    def trbo_import(): return jsonify({"channels": parse_rr((request.get_json(force=True) or {}).get("text", ""))})

    @app.route("/api/trbo/label", methods=["POST"])
    def trbo_label():
        d = request.get_json(force=True) or {}
        set_label(d.get("kind", "tg"), d["id"], d.get("label", "")); return jsonify({"ok": True})

    @app.route("/api/trbo/lpcn", methods=["POST"])
    def trbo_lpcn():
        d = request.get_json(force=True) or {}; sid = d.get("site") or meta_get("active_site")
        if d.get("freq"):
            x("INSERT OR REPLACE INTO lpcn(site,lpcn,freq,how) VALUES(?,?,?,?)", (sid, int(d["lpcn"]), "%.5f" % float(d["freq"]), "manual"))
        else:
            x("DELETE FROM lpcn WHERE site=? AND lpcn=?", (sid, int(d["lpcn"])))
        return jsonify({"ok": True})

    @app.route("/api/trbo/stats")
    def trbo_stats():
        t0, t1 = _range(request.args)
        return jsonify(stats(request.args.get("site") or meta_get("active_site") or "", t0, t1))

    @app.route("/api/trbo/calls")
    def trbo_calls():
        t0, t1 = _range(request.args); a = request.args; sid = a.get("site") or meta_get("active_site")
        sql = "SELECT start,dur,freq,slot,tg,src,ctype,enc,emerg,algid,term FROM calls WHERE site=? AND start>=? AND start<?"
        args = [sid, t0, t1]
        if a.get("tg"): sql += " AND tg=?"; args.append(int(a["tg"]))
        if a.get("rid"): sql += " AND src=?"; args.append(int(a["rid"]))
        if a.get("freq"): sql += " AND freq=?"; args.append(a["freq"])
        sql += " ORDER BY start DESC LIMIT ?"; args.append(min(5000, int(a.get("limit") or 500)))
        rows = [{"start": r[0], "dur": r[1], "freq": r[2], "slot": r[3], "tg": r[4], "src": r[5], "ctype": r[6], "enc": r[7],
                 "emerg": r[8], "algid": r[9], "term": r[10], "tglabel": label("tg", r[4]), "srclabel": label("rid", r[5])}
                for r in q(sql, args)]
        return jsonify({"calls": rows})

    @app.route("/api/trbo/data")
    def trbo_data():
        t0, t1 = _range(request.args); a = request.args; sid = a.get("site") or meta_get("active_site")
        sql = "SELECT ts,freq,slot,src,dst,proto,summary,hex FROM data_msgs WHERE site=? AND ts>=? AND ts<?"
        args = [sid, t0, t1]
        if a.get("proto"): sql += " AND proto LIKE ?"; args.append(a["proto"] + "%")
        sql += " ORDER BY ts DESC LIMIT ?"; args.append(min(5000, int(a.get("limit") or 500)))
        rows = [{"ts": r[0], "freq": r[1], "slot": r[2], "src": r[3], "dst": r[4], "proto": r[5], "summary": r[6], "hex": r[7],
                 "srclabel": label("rid", r[3]), "dstlabel": label("rid", r[4])} for r in q(sql, args)]
        g = q("SELECT ts,op,tg,src,lpcn,slot,freq FROM grants WHERE site=? AND ts>=? AND ts<? ORDER BY ts DESC LIMIT 300", (sid, t0, t1))
        grants = [{"ts": r[0], "op": r[1], "tg": r[2], "src": r[3], "lpcn": r[4], "slot": r[5], "freq": r[6],
                   "tglabel": label("tg", r[2]), "srclabel": label("rid", r[3])} for r in g]
        return jsonify({"data": rows, "grants": grants})

    @app.route("/api/trbo/positions")
    def trbo_positions():
        t0, t1 = _range(request.args); sid = request.args.get("site") or meta_get("active_site")
        rows = q("SELECT ts,rid,lat,lon,speed,heading,how FROM positions WHERE site=? AND ts>=? AND ts<? ORDER BY ts", (sid, t0, t1))
        trails = collections.defaultdict(list); lastrow = {}
        for r in rows:
            trails[r[1]].append([r[2], r[3], r[0]]); lastrow[r[1]] = r
        last = [{"rid": rid, "label": label("rid", rid), "lat": r[2], "lon": r[3], "ts": r[0], "speed": r[4], "heading": r[5],
                 "how": r[6], "n": len(trails[rid])} for rid, r in lastrow.items()]
        return jsonify({"positions": last, "trails": {str(k): v[-200:] for k, v in trails.items()}})

    @app.route("/api/trbo/radios")
    def trbo_radios():
        rows = q("SELECT rid, first, last, ota_alias FROM radios ORDER BY last DESC LIMIT 2000")
        return jsonify({"radios": [{"rid": r[0], "first": r[1], "last": r[2], "ota": r[3], "label": label("rid", r[0])} for r in rows]})

    @app.route("/api/trbo/rtls")
    def trbo_rtls():
        used = [d["args"] for d in RUN["devices"]]
        try:
            sys.path.insert(0, "/opt/clockwork-orange/lib"); import co_radio
            return jsonify({"rtls": co_radio.status(), "used": used, "main": _arg_serial(H["dev"].get("args"))})
        except Exception as e:
            return jsonify({"rtls": [], "used": used, "err": str(e)})

    @app.route("/api/trbo/export/<what>.csv")
    def trbo_export(what):
        t0, t1 = _range(request.args); sid = request.args.get("site") or meta_get("active_site")
        if what == "calls":
            rows = [(_iso(r[0]), r[1], r[2], r[3], r[4], label("tg", r[4]), r[5], label("rid", r[5]), r[6], r[7], r[8], r[9])
                    for r in q("SELECT start,dur,freq,slot,tg,src,ctype,enc,emerg,algid FROM calls "
                               "WHERE site=? AND start>=? AND start<? ORDER BY start", (sid, t0, t1))]
            body = _csv(rows, ["start", "seconds", "freq_mhz", "slot", "talkgroup", "tg_label", "radio", "radio_label",
                               "type", "encrypted", "emergency", "algid"])
        elif what == "talkgroups":
            st = stats(sid, t0, t1)
            body = _csv([(r["tg"], r["label"], r["calls"], r["ptts"], r["air"], r["avg"], r["radios"], r["busy_erl"],
                          _iso(r["busy_t"]), r["enc"], r["emerg"]) for r in st["tgs"]],
                        ["talkgroup", "label", "calls", "cc_grants", "airtime_s", "avg_call_s", "radios",
                         "busy_hour_erlangs", "busy_hour", "encrypted_calls", "emergencies"])
        elif what == "channels":
            st = stats(sid, t0, t1)
            body = _csv([(r["freq"], r["slot"], r["label"], r["slot_label"], r["calls"], r["air"], r["mon"], r["util"],
                          r["peak_util"], _iso(r["peak_t"]), r["keyed"], r["data_secs"]) for r in st["channels"]],
                        ["freq_mhz", "slot", "channel", "slot_label", "calls", "airtime_s", "monitored_s", "utilization",
                         "peak_hour_util", "peak_hour", "repeater_keyed", "data_s"])
        elif what == "hourly":
            st = stats(sid, t0, t1)
            body = _csv([(_iso(r["t"]), r["calls"], r["air"], r["erl"], r["cover"], r["grants"]) for r in st["series"]],
                        ["hour", "calls", "airtime_s", "erlangs", "coverage", "cc_grants"])
        elif what == "positions":
            body = _csv([(_iso(r[0]), r[1], label("rid", r[1]), r[2], r[3], r[4], r[5], r[6])
                         for r in q("SELECT ts,rid,lat,lon,speed,heading,how FROM positions "
                                    "WHERE site=? AND ts>=? AND ts<? ORDER BY ts", (sid, t0, t1))],
                        ["time", "radio", "radio_label", "lat", "lon", "speed_kmh", "heading", "source"])
        elif what == "data":
            body = _csv([(_iso(r[0]), r[1], r[2], r[3], r[4], r[5], r[6])
                         for r in q("SELECT ts,freq,slot,src,dst,proto,summary FROM data_msgs "
                                    "WHERE site=? AND ts>=? AND ts<? ORDER BY ts", (sid, t0, t1))],
                        ["time", "freq_mhz", "slot", "source", "destination", "protocol", "summary"])
        else:
            return jsonify({"err": "unknown export"}), 404
        fn = "trbo-%s-%s-%s.csv" % (sid, what, time.strftime("%Y%m%d", time.localtime(t1)))
        return Response(body, mimetype="text/csv", headers={"Content-Disposition": "attachment; filename=%s" % fn})
