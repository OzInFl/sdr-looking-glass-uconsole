#!/usr/bin/env python3
"""
cclog.py - persistent control-channel log + watch periods for SDR Looking Glass (P25).

Everything the live views show is held in memory and dies with a reboot or a flat battery.
This module keeps the pertinent part on disk (cclog.db, SQLite/WAL next to app.py):

  runs     one row per OP25 start (system, CC list, CC-only mode, clock state)
  events   control-channel events: grants, affiliations, registrations (+ failures), de-regs,
           denies / queued, emergencies, status / messages, remote commands, data grants,
           encryption, plus station markers (START, SITE change, CCLOST, SYNCLOST, ADJ site).
           Every row carries the site + control channel it was heard on, and GPS when known.
           Watched radios (and rare events) also keep the raw OP25 line.
  quality  watched radios only: uplink signal quality the site reports (RF / BER, Phase 2)
           and the voice error rate as this receiver decoded the radio's calls.
  periods  watch periods (start / end / radio IDs). They live in the database, so a period
           survives a reboot or power loss and its report can be built at any time.

Writes go through a queue and are committed every couple of seconds by one thread, so the
OP25 parser never waits on the SD card and a power cut loses at most ~2 s.
"""
import os, json, time, sqlite3, threading, queue, collections, socket, csv, html, io

DB_PATH = None
CTX = {}                       # hooks from app.py: rid_alias, tg_tag, here, report_dir, watch (set)
Q = queue.Queue(maxsize=20000)
ST = {"run": None, "run_start": None, "site_key": None, "dedup": {}, "marks": {}, "dropped": 0,
      "written": 0, "err": None, "period": None, "clock": {}, "settings": None}
LOCKW = threading.Lock()
PEND = [0]                     # rows queued but not yet committed
PEND_LOCK = threading.Lock()
_LOCAL = threading.local()

KINDS = ("GRANT", "AFFIL", "REG", "DEREG", "REGFAIL", "DENY", "QUEUED", "XFN", "ALERT", "EMERG",
         "STATUS", "DATA", "CRYPT")
RARE = {"REGFAIL", "DENY", "QUEUED", "XFN", "ALERT", "EMERG", "STATUS", "DATA", "CRYPT"}
MARKS = ("START", "SITE", "CCLOST", "SYNCLOST", "ADJ", "NOTE", "CLOCK")
DEFAULTS = {"on": True, "scope": "all", "keep_days": 30}
EV_COLS = ("t", "run", "kind", "rid", "src", "tg", "freq", "emerg", "enc", "granted", "kind2", "reason",
           "wacn", "sysid", "rfss", "site", "nac", "cc", "watched", "lat", "lon", "raw")
Q_COLS = ("t", "run", "rid", "kind", "rf", "ber", "verr", "tg", "freq", "rfss", "site")


# ----------------------------------------------------------------- database
def _conn():
    c = getattr(_LOCAL, "c", None)
    if c is None:
        c = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None, check_same_thread=False)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA journal_mode=WAL"); c.execute("PRAGMA synchronous=NORMAL"); c.execute("PRAGMA busy_timeout=30000")
        _LOCAL.c = c
    return c

def init(path, ctx):
    global DB_PATH
    DB_PATH = path; CTX.update(ctx)
    try: _init()
    except Exception:
        DB_PATH = None; _LOCAL.c = None       # on() is False from now on: logging off, app keeps running
        raise

def _init():
    c = _conn()
    c.executescript("""
      CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
      CREATE TABLE IF NOT EXISTS runs (id INTEGER PRIMARY KEY, start REAL, end REAL, sid TEXT, name TEXT,
          wacn TEXT, sysid TEXT, ccs TEXT, cc_only INTEGER, wideband INTEGER, ntp INTEGER, rtc INTEGER,
          gps_off REAL, last REAL);
      CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, t REAL, run INTEGER, kind TEXT, rid INTEGER,
          src INTEGER, tg INTEGER, freq TEXT, emerg INTEGER, enc INTEGER, granted INTEGER, kind2 TEXT, reason TEXT,
          wacn TEXT, sysid TEXT, rfss INTEGER, site INTEGER, nac TEXT, cc TEXT, watched INTEGER,
          lat REAL, lon REAL, raw TEXT);
      CREATE INDEX IF NOT EXISTS ev_t ON events(t);
      CREATE INDEX IF NOT EXISTS ev_run ON events(run);
      CREATE INDEX IF NOT EXISTS ev_rid ON events(rid, t);
      CREATE INDEX IF NOT EXISTS ev_src ON events(src, t);
      CREATE TABLE IF NOT EXISTS quality (id INTEGER PRIMARY KEY, t REAL, run INTEGER, rid INTEGER, kind TEXT,
          rf INTEGER, ber INTEGER, verr REAL, tg INTEGER, freq TEXT, rfss INTEGER, site INTEGER);
      CREATE INDEX IF NOT EXISTS q_rid ON quality(rid, t);
      CREATE TABLE IF NOT EXISTS periods (id INTEGER PRIMARY KEY, start REAL, end REAL, rids TEXT, label TEXT,
          report TEXT);
    """)
    try: c.execute("ALTER TABLE runs ADD COLUMN clk TEXT")     # clock source at run start (GPS / network / none)
    except Exception: pass
    # a run that was never closed (power cut / crash) ends at its last write
    c.execute("UPDATE runs SET end = COALESCE(last, start) WHERE end IS NULL")
    p = c.execute("SELECT * FROM periods WHERE end IS NULL ORDER BY id DESC LIMIT 1").fetchone()
    ST["period"] = dict(p) if p else None
    settings()
    prune()
    threading.Thread(target=_writer, daemon=True, name="cclog-writer").start()

def _meta(k, default=None):
    r = _conn().execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
    try: return json.loads(r[0]) if r else default
    except Exception: return default

def _set_meta(k, v):
    _conn().execute("INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, json.dumps(v)))

def settings(upd=None):
    s = dict(DEFAULTS); s.update(_meta("settings", {}) or {})
    if upd:
        if "on" in upd: s["on"] = bool(upd["on"])
        if upd.get("scope") in ("all", "watched"): s["scope"] = upd["scope"]
        if str(upd.get("keep_days", "")).isdigit(): s["keep_days"] = max(1, min(365, int(upd["keep_days"])))
        _set_meta("settings", s)
    ST["settings"] = s
    return s

def prune():
    days = (ST["settings"] or DEFAULTS)["keep_days"]; cut = time.time() - days * 86400
    c = _conn()
    with LOCKW:
        c.execute("DELETE FROM events WHERE t < ?", (cut,)); c.execute("DELETE FROM quality WHERE t < ?", (cut,))
        c.execute("DELETE FROM runs WHERE end IS NOT NULL AND end < ?", (cut,))
    _set_meta("pruned", time.time())


# ----------------------------------------------------------------- writer
def _writer():
    last_prune = time.time(); last_clock = 0
    while True:
        rows = []
        try:
            rows.append(Q.get(timeout=2.0))
            t0 = time.time()
            while len(rows) < 2000 and time.time() - t0 < 1.5:
                try: rows.append(Q.get(timeout=0.3))
                except queue.Empty: break
        except queue.Empty:
            pass
        if rows:
            try:
                c = _conn()
                with LOCKW:
                    c.execute("BEGIN")
                    for kind, v in rows:
                        if kind == "ev":
                            c.execute("INSERT INTO events(%s) VALUES(%s)" % (",".join(EV_COLS), ",".join("?" * len(EV_COLS))), v)
                        elif kind == "q":
                            c.execute("INSERT INTO quality(%s) VALUES(%s)" % (",".join(Q_COLS), ",".join("?" * len(Q_COLS))), v)
                        elif kind == "sql":
                            c.execute(*v)
                    if ST["run"]: c.execute("UPDATE runs SET last=? WHERE id=?", (time.time(), ST["run"]))
                    c.execute("COMMIT")
                ST["written"] += len(rows); ST["err"] = None
            except Exception as e:
                ST["err"] = "%s: %s" % (type(e).__name__, e)
                try: _conn().execute("ROLLBACK")
                except Exception: pass
            finally:
                with PEND_LOCK: PEND[0] -= len(rows)
        now = time.time()
        try: _step_check()
        except Exception: pass
        if now - last_clock > 600 and ST["run"]:
            last_clock = now
            try:
                off = gps_offset()
                ST["clock"]["gps_off"] = off; ST["clock"]["checked"] = now
                if off is not None: _put("sql", ("UPDATE runs SET gps_off=? WHERE id=?", (off, ST["run"])))
            except Exception: pass
        if now - last_prune > 6 * 3600:
            last_prune = now
            try: prune()
            except Exception: pass

def _put(kind, v):
    try:
        with PEND_LOCK: PEND[0] += 1
        Q.put_nowait((kind, v))
    except queue.Full:
        with PEND_LOCK: PEND[0] -= 1
        ST["dropped"] += 1


# ----------------------------------------------------------------- clock
def _sh(cmd):
    import subprocess
    try: return subprocess.run(cmd, capture_output=True, text=True, timeout=3).stdout.strip()
    except Exception: return ""

def gps_offset(timeout=2.0):
    """GPS time minus local clock (s), or None without a GPS time fix."""
    import datetime
    try:
        with socket.create_connection(("127.0.0.1", 2947), timeout=1.0) as s:
            s.sendall(b'?WATCH={"enable":true,"json":true}\n'); s.settimeout(timeout); buf = b""; t0 = time.time()
            while time.time() - t0 < timeout:
                try: chunk = s.recv(4096)
                except socket.timeout: break
                if not chunk: break
                buf += chunk; *lines, buf = buf.split(b"\n")
                for ln in lines:
                    try: m = json.loads(ln)
                    except Exception: continue
                    if m.get("class") == "TPV" and m.get("time") and (m.get("mode") or 0) >= 2:
                        gt = datetime.datetime.fromisoformat(m["time"].replace("Z", "+00:00")).timestamp()
                        return round(gt - time.time(), 1)
    except Exception:
        pass
    return None

def clock_src():
    """What is setting the clock right now: 'GPS', 'network', or None (not synchronised). chrony if present."""
    t = _sh(["chronyc", "-c", "-n", "tracking"]).split(",")
    if len(t) >= 14:
        if "not synchron" in t[13].lower() or t[2] == "0": return None
        return "GPS" if t[1] in ("GPS", "PPS") else "network"
    ntp = _sh(["timedatectl", "show", "-p", "NTPSynchronized", "--value"])
    return "network" if ntp == "yes" else None

def clock_state():
    ntp = {"yes": True, "no": False}.get(_sh(["timedatectl", "show", "-p", "NTPSynchronized", "--value"]))
    src = clock_src()
    return {"ntp": True if src else ntp, "src": src, "rtc": os.path.exists("/dev/rtc0")}

def _step_check():
    """Notice the wall clock jumping (chrony stepping it to GPS / network time) and log it, with how far it moved:
    every time logged before the jump was off by that much. Wall minus monotonic only changes when the clock is set."""
    d = time.time() - time.monotonic(); prev = ST.get("wall_mono")
    ST["wall_mono"] = d
    if prev is None or abs(d - prev) < 2: return
    jump = d - prev; src = clock_src(); ST["clock"].update(src=src, ntp=bool(src) or ST["clock"].get("ntp"), jump=jump, jumped=time.time())
    if ST["run"]:
        _put("sql", ("UPDATE runs SET clk=?, ntp=? WHERE id=?", (src, 1 if src else 0, ST["run"])))
    mark("CLOCK", None, kind2="clock corrected by %s%s" % (_dur(jump), " (%s time)" % src if src else ""),
         reason="times logged before this are %s %s" % (_dur(abs(jump))[1:], "early" if jump > 0 else "late"))

def _dur(s):
    a = abs(s); sg = "-" if s < 0 else "+"
    if a < 120: return "%s%.0f s" % (sg, a)
    if a < 7200: return "%s%.0f min" % (sg, a / 60)
    if a < 172800: return "%s%.1f h" % (sg, a / 3600)
    return "%s%.1f days" % (sg, a / 86400)


# ----------------------------------------------------------------- hooks called by app.py
def on():
    s = ST["settings"] or DEFAULTS
    return bool(s["on"]) and DB_PATH is not None

def start_run(sid, rec, cc_only, wideband):
    """New OP25 start. Closes the previous run, opens a new one (synchronously: we need its id)."""
    end_run()
    if not on(): return
    ck = clock_state(); ST["clock"].update(ck)
    now = time.time()
    with LOCKW:
        cur = _conn().execute("INSERT INTO runs(start,sid,name,wacn,sysid,ccs,cc_only,wideband,ntp,rtc,last,clk) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                              (now, sid, rec.get("name"), rec.get("wacn"), rec.get("sysid"),
                               json.dumps(list(rec.get("control_channels") or [])), int(bool(cc_only)), int(bool(wideband)),
                               None if ck["ntp"] is None else int(ck["ntp"]), int(ck["rtc"]), now, ck["src"]))
    ST.update(run=cur.lastrowid, run_start=now, site_key=None, dedup={}, marks={})
    mark("START", None, kind2="monitoring %s" % (rec.get("name") or sid),
         reason=("CC-only" if cc_only else "following voice (CC traffic is missed while a call is followed)") if not wideband else "wideband")

def end_run():
    if ST["run"]:
        _put("sql", ("UPDATE runs SET end=? WHERE id=? AND end IS NULL", (time.time(), ST["run"])))
    ST["run"] = None

def _here():
    try: return CTX["here"]()
    except Exception: return (None, None)

def _row(kind, sysd, watched=False, raw=None, **f):
    lat, lon = _here()
    return (time.time(), ST["run"], kind, f.get("rid"), f.get("src"), f.get("tg"), f.get("freq"),
            _b(f.get("emerg")), _b(f.get("enc")), _b(f.get("granted")), f.get("kind2"), f.get("reason"),
            sysd.get("wacn"), sysd.get("sysid"), sysd.get("rfss"), sysd.get("site"), sysd.get("nac"), sysd.get("cc"),
            1 if watched else 0, lat, lon, (raw or "")[:300] or None)

def _b(v): return None if v is None else (1 if v else 0)

def _int(v):
    try: return int(v) if v not in (None, "", 0) else None
    except Exception: return None

def event(ev, sysd, raw_line=None):
    """Every published Activity event lands here (caller holds app.LOCK: keep it cheap)."""
    if not on() or not ST["run"] or ev.get("kind") not in KINDS: return
    watched = bool(ev.get("watch"))
    if (ST["settings"] or DEFAULTS)["scope"] == "watched" and not watched: return
    k = ev["kind"]; rid = _int(ev.get("rid")); src = _int(ev.get("src")); tg = ev.get("tg")
    # the CC repeats every message several times; grant *updates* (no radio) repeat for the whole call
    key = (k, rid, src, tg, ev.get("freq"), ev.get("granted"), ev.get("kind2"), ev.get("reason"))
    win = 30.0 if (k == "GRANT" and not rid) else 3.0
    now = time.time(); d = ST["dedup"]
    if now - d.get(key, 0) < win: return
    d[key] = now
    if len(d) > 5000:
        for kk in [kk for kk, tt in d.items() if now - tt > 60]: d.pop(kk, None)
    raw = raw_line.strip() if raw_line and (watched or k in RARE) else None
    _put("ev", _row(k, sysd, watched, raw, rid=rid, src=src, tg=tg, freq=ev.get("freq"),
                    emerg=ev.get("emergency"), enc=ev.get("encrypted"), granted=ev.get("granted"),
                    kind2=ev.get("kind2") or ev.get("dtype") or ev.get("algid"), reason=ev.get("reason") or ev.get("keyid")))

def mark(kind, sysd, rate=0, **f):
    """Station / site markers. rate = min seconds between two of the same kind."""
    if not on() or not ST["run"]: return
    now = time.time(); mk = (kind, f.get("kind2"))
    if rate and now - ST["marks"].get(mk, 0) < rate: return
    ST["marks"][mk] = now
    _put("ev", _row(kind, sysd or {}, False, f.pop("raw", None), **f))

def site_check(sysd):
    """Log a SITE row whenever the CC we decode changes RFSS / site / frequency."""
    if not on() or not ST["run"] or sysd.get("site") is None: return
    key = (sysd.get("rfss"), sysd.get("site"), sysd.get("cc"))
    if key == ST["site_key"]: return
    first = ST["site_key"] is None; ST["site_key"] = key
    mark("SITE", sysd, kind2=("locked on" if first else "moved to") + " RFSS %s site %s" % (sysd.get("rfss"), sysd.get("site")),
         freq=sysd.get("cc"))

def quality(rid, sysd, kind, rf=None, ber=None, verr=None, tg=None, freq=None):
    if not on() or not ST["run"]: return
    _put("q", (time.time(), ST["run"], int(rid), kind, rf, ber, verr, tg, freq, sysd.get("rfss"), sysd.get("site")))


# ----------------------------------------------------------------- watch periods
def period_open():
    return ST["period"]

def watch_start(rids, label=""):
    if ST["period"]: return ST["period"]
    now = time.time()
    with LOCKW:
        cur = _conn().execute("INSERT INTO periods(start,rids,label) VALUES(?,?,?)", (now, json.dumps(sorted(set(map(str, rids)))), label or ""))
    ST["period"] = {"id": cur.lastrowid, "start": now, "end": None, "rids": json.dumps(sorted(set(map(str, rids)))), "label": label or ""}
    return ST["period"]

def watch_rids(rids):
    """The watch list changed: an open period keeps every radio that was on watch during it."""
    p = ST["period"]
    if not p: return
    allr = sorted(set(json.loads(p["rids"] or "[]")) | set(map(str, rids)), key=lambda x: int(x) if x.isdigit() else 0)
    p["rids"] = json.dumps(allr)
    with LOCKW: _conn().execute("UPDATE periods SET rids=? WHERE id=?", (p["rids"], p["id"]))

def watch_stop():
    p = ST["period"]
    if not p: return None
    flush()
    with LOCKW: _conn().execute("UPDATE periods SET end=? WHERE id=?", (time.time(), p["id"]))
    ST["period"] = None
    return p["id"]

def flush(wait=4.0):
    """Wait until everything queued so far is committed (the writer holds a batch for up to ~2 s)."""
    t0 = time.time()
    while PEND[0] > 0 and time.time() - t0 < wait: time.sleep(0.05)


# ----------------------------------------------------------------- status
def status():
    if DB_PATH is None:
        return {"disabled": True, "settings": dict(DEFAULTS, on=False), "runs": [], "periods": [], "period": None, "clock": {}}
    c = _conn(); now = time.time()
    if now - ST["clock"].get("src_t", 0) > 30:
        try: ST["clock"].update(clock_state(), src_t=now)
        except Exception: pass
    day0 = time.mktime(time.localtime()[:3] + (0, 0, 0, 0, 0, -1))
    today = c.execute("SELECT COUNT(*) FROM events WHERE t >= ?", (day0,)).fetchone()[0]
    total = c.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    try: mb = round(sum(os.path.getsize(DB_PATH + s) for s in ("", "-wal") if os.path.exists(DB_PATH + s)) / 1e6, 1)
    except Exception: mb = None
    runs = [dict(r) for r in c.execute("""SELECT r.id, r.start, r.end, r.last, r.name, r.cc_only, r.wideband, r.ntp, r.rtc, r.gps_off, r.clk,
                 (SELECT COUNT(*) FROM events e WHERE e.run=r.id AND e.kind IN (%s)) AS n,
                 (SELECT COUNT(*) FROM events e WHERE e.run=r.id AND e.watched=1) AS nw,
                 (SELECT GROUP_CONCAT(DISTINCT e.rfss || '-' || e.site) FROM events e WHERE e.run=r.id AND e.kind='SITE') AS sites
               FROM runs r ORDER BY r.id DESC LIMIT 20""" % ",".join("'%s'" % k for k in KINDS))]
    periods = [dict(r) for r in c.execute("SELECT * FROM periods ORDER BY id DESC LIMIT 15")]
    for p in periods:
        p["rids"] = json.loads(p["rids"] or "[]")
        p["n"] = c.execute("SELECT COUNT(*) FROM events WHERE t >= ? AND t <= ? AND watched=1", (p["start"], p["end"] or now)).fetchone()[0]
    p = ST["period"]
    return {"settings": ST["settings"], "db": os.path.basename(DB_PATH or ""), "db_mb": mb, "today": today, "total": total,
            "run": ST["run"], "queue": Q.qsize(), "written": ST["written"], "dropped": ST["dropped"], "err": ST["err"],
            "clock": ST["clock"], "runs": runs, "periods": periods,
            "period": {"id": p["id"], "start": p["start"], "rids": json.loads(p["rids"] or "[]"), "label": p["label"]} if p else None}


# ----------------------------------------------------------------- export / report
def _span(period=None, run=None, t0=None, t1=None):
    c = _conn(); now = time.time(); rids = []; title = ""
    if period:
        p = c.execute("SELECT * FROM periods WHERE id=?", (int(period),)).fetchone()
        if not p: raise ValueError("no such watch period")
        t0, t1 = p["start"], p["end"] or now; rids = json.loads(p["rids"] or "[]")
        title = "Watch period #%d%s" % (p["id"], (" (%s)" % p["label"]) if p["label"] else "") + ("" if p["end"] else " (still open)")
    elif run:
        r = c.execute("SELECT * FROM runs WHERE id=?", (int(run),)).fetchone()
        if not r: raise ValueError("no such run")
        t0, t1 = r["start"], r["end"] or r["last"] or now
        rids = [str(x[0]) for x in c.execute("SELECT DISTINCT rid FROM events WHERE run=? AND watched=1 AND rid IS NOT NULL", (r["id"],))]
        title = "Run #%d: %s" % (r["id"], r["name"] or "")
    else:
        t0 = float(t0 or now - 3600); t1 = float(t1 or now); title = "Control-channel log"
    rids = sorted(set(map(str, rids)) | {str(x) for x in (CTX.get("watch") or set())} if not period else set(map(str, rids)),
                  key=lambda x: int(x) if x.isdigit() else 0)
    return t0, t1, rids, title

def _lt(t, full=False):
    return time.strftime("%Y-%m-%d %H:%M:%S" if full else "%H:%M:%S", time.localtime(t)) if t else ""

def events_csv(period=None, run=None, t0=None, t1=None, watched_only=False):
    t0, t1, rids, _ = _span(period, run, t0, t1)
    buf = io.StringIO(); w = csv.writer(buf)
    w.writerow(["time", "kind", "rid", "rid_alias", "src", "tg", "tg_tag", "freq", "emergency", "encrypted", "granted",
                "detail", "reason", "wacn", "sysid", "rfss", "site", "nac", "cc_mhz", "watched", "lat", "lon", "raw"])
    q = "SELECT * FROM events WHERE t >= ? AND t <= ?" + (" AND watched=1" if watched_only else "") + " ORDER BY t"
    for e in _conn().execute(q, (t0, t1)):
        w.writerow([_lt(e["t"], True), e["kind"], e["rid"] or "", _alias(e["rid"]), e["src"] or "", e["tg"] if e["tg"] is not None else "",
                    _tgt(e["tg"]), e["freq"] or "", e["emerg"] if e["emerg"] is not None else "", e["enc"] if e["enc"] is not None else "",
                    e["granted"] if e["granted"] is not None else "", e["kind2"] or "", e["reason"] or "", e["wacn"] or "", e["sysid"] or "",
                    e["rfss"] if e["rfss"] is not None else "", e["site"] if e["site"] is not None else "", e["nac"] or "", e["cc"] or "",
                    e["watched"], e["lat"] if e["lat"] is not None else "", e["lon"] if e["lon"] is not None else "", e["raw"] or ""])
    return buf.getvalue()

def quality_csv(period=None, run=None, t0=None, t1=None):
    t0, t1, rids, _ = _span(period, run, t0, t1)
    buf = io.StringIO(); w = csv.writer(buf)
    w.writerow(["time", "rid", "rid_alias", "kind", "uplink_rf", "uplink_ber", "voice_err", "tg", "freq", "rfss", "site"])
    for q in _conn().execute("SELECT * FROM quality WHERE t >= ? AND t <= ? ORDER BY t", (t0, t1)):
        w.writerow([_lt(q["t"], True), q["rid"], _alias(q["rid"]), q["kind"], _n(q["rf"]), _n(q["ber"]),
                    "" if q["verr"] is None else "%.4f" % q["verr"], _n(q["tg"]), q["freq"] or "", _n(q["rfss"]), _n(q["site"])])
    return buf.getvalue()

def _n(v): return "" if v is None else v

def _alias(r):
    try: return CTX["rid_alias"](r) if r else ""
    except Exception: return ""

def _tgt(g):
    try: return CTX["tg_tag"](g) if g is not None else ""
    except Exception: return ""

CSS = ("body{font:13px/1.45 system-ui,sans-serif;margin:24px;color:#111;max-width:1300px}h1{font-size:20px;margin:0 0 4px}"
       "h2{font-size:16px;margin:24px 0 6px;border-bottom:2px solid #333;padding-bottom:2px}h3{font-size:14px;margin:14px 0 4px}"
       "table{border-collapse:collapse;margin:6px 0 10px;width:100%}td,th{border:1px solid #bbb;padding:3px 6px;text-align:left;vertical-align:top}"
       "th{background:#eee}td.n,th.n{text-align:right}.mut{color:#666}.warn{background:#fff4d6;border:1px solid #e0b84a;padding:6px 10px;margin:8px 0}"
       ".bad{color:#b00020;font-weight:600}.mono{font-family:ui-monospace,Consolas,monospace;font-size:11px;color:#444;word-break:break-all}"
       ".k{width:230px;color:#444}@media print{h2{page-break-after:avoid}}")

def report(period=None, run=None, t0=None, t1=None):
    """Build an HTML report (+ events / quality CSV) from the database. Returns the HTML file name."""
    flush()
    t0, t1, rids, title = _span(period, run, t0, t1)
    c = _conn(); E = html.escape; out = []
    rd = CTX.get("report_dir") or os.path.expanduser("~/lg-reports"); os.makedirs(rd, exist_ok=True)
    stamp = time.strftime("%Y%m%d-%H%M%S"); base = "cclog-" + stamp + ("-p%s" % period if period else "-r%s" % run if run else "")
    with open(os.path.join(rd, base + "-events.csv"), "w", newline="", encoding="utf-8") as fh: fh.write(events_csv(period, run, t0, t1))
    with open(os.path.join(rd, base + "-quality.csv"), "w", newline="", encoding="utf-8") as fh: fh.write(quality_csv(period, run, t0, t1))

    runs = [dict(r) for r in c.execute("SELECT * FROM runs WHERE start <= ? AND COALESCE(end, last, start) >= ? ORDER BY start", (t1, t0))]
    kq = ",".join("'%s'" % k for k in KINDS)
    ntot = c.execute("SELECT COUNT(*) FROM events WHERE t BETWEEN ? AND ? AND kind IN (%s)" % kq, (t0, t1)).fetchone()[0]
    out.append("<!doctype html><html><head><meta charset='utf-8'><title>%s</title><style>%s</style></head><body>" % (E(title), CSS))
    out.append("<h1>%s</h1><div class='mut'>%s &rarr; %s &middot; %d control-channel events &middot; SDR Looking Glass control-channel log</div>"
               % (E(title), _lt(t0, True), _lt(t1, True), ntot))
    out.append("<div class='mut'>Files: <a href='%s-events.csv'>all events (CSV)</a> &middot; <a href='%s-quality.csv'>watched-radio signal quality (CSV)</a></div>" % (base, base))

    # -- monitoring runs + clock honesty
    out.append("<h2>Monitoring</h2><table><tr><th>Run</th><th>System</th><th>Started</th><th>Ended</th><th>Mode</th><th>Clock</th></tr>")
    warn = []
    for r in runs:
        clk = []
        if r.get("clk") == "GPS": clk.append("set by GPS")
        elif r.get("ntp") == 1: clk.append("network time OK")
        elif r.get("ntp") == 0: clk.append("<span class='bad'>no network time</span>" + ("" if r.get("rtc") else " and no RTC"))
        if r.get("gps_off") is not None: clk.append("GPS says clock is off by %+.0f s" % r["gps_off"])
        if r.get("ntp") == 0 and not r.get("rtc"): warn.append(r["id"])
        mode = "CC only" if r.get("cc_only") else ("wideband (CC + voice)" if r.get("wideband") else "<span class='bad'>following voice</span>")
        out.append("<tr><td>#%d</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>" % (
            r["id"], E(r.get("name") or ""), _lt(r["start"], True), _lt(r.get("end") or r.get("last"), True) or "running", mode, ", ".join(clk) or "-"))
    out.append("</table>")
    if not runs: out.append("<div class='mut'>The station was not monitoring during this time.</div>")
    if warn:
        out.append("<div class='warn'>Run(s) %s had no network time and no real-time clock: the times in this report come from a clock "
                   "that may have restarted from the last shutdown time. The order of events and the gaps between them are still right.</div>"
                   % ", ".join("#%d" % x for x in warn))
    # a correction later in the same run still applies to this span's earlier (stale) times
    jumps = c.execute("SELECT t, kind2, reason FROM events WHERE kind='CLOCK' AND run IN (%s) AND t >= ? ORDER BY t"
                      % ",".join(str(int(r["id"])) for r in runs), (t0,)).fetchall() if runs else []
    if jumps:
        out.append("<div class='warn'>The clock was corrected during this time: %s. Events logged before a correction carry the old, wrong time; "
                   "shift them by the amount shown. Each correction is also on the station timeline.</div>"
                   % "; ".join("%s at %s (%s)" % (E(j["kind2"]), _lt(j["t"], True), E(j["reason"])) for j in jumps))
    if any(not r.get("cc_only") and not r.get("wideband") for r in runs):
        out.append("<div class='warn'>Following voice: with one narrow receiver, the control channel is not heard while a call is being followed, "
                   "so some grants, registrations and affiliations from those moments are missing. Use CC-only for complete control-channel logs.</div>")
    # gaps between runs
    gaps = [(a.get("end") or a.get("last"), b["start"]) for a, b in zip(runs, runs[1:]) if b["start"] - (a.get("end") or a.get("last") or b["start"]) > 120]
    if gaps:
        out.append("<div class='mut'>Not monitoring: " + "; ".join("%s &rarr; %s" % (_lt(a, True), _lt(b, True)) for a, b in gaps) + "</div>")

    # -- sites + control channels
    out.append("<h2>Sites and control channels heard</h2><table><tr><th>WACN</th><th>Sys ID</th><th>RFSS-Site</th><th>NAC</th><th>CC MHz</th>"
               "<th>First</th><th>Last</th><th class='n'>Events</th><th class='n'>CC lost</th><th class='n'>Sync lost</th></tr>")
    for s in c.execute("""SELECT wacn, sysid, rfss, site, nac, cc, MIN(t) a, MAX(t) b,
                 SUM(kind IN (%s)) n, SUM(kind='CCLOST') cl, SUM(kind='SYNCLOST') sl
               FROM events WHERE t BETWEEN ? AND ? AND site IS NOT NULL GROUP BY wacn, sysid, rfss, site, nac, cc ORDER BY a""" % kq, (t0, t1)):
        out.append("<tr><td>%s</td><td>%s</td><td><b>%s-%s</b></td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td class='n'>%d</td><td class='n'>%d</td><td class='n'>%d</td></tr>" % (
            E(s["wacn"] or ""), E(s["sysid"] or ""), s["rfss"], s["site"], E(s["nac"] or ""), E(s["cc"] or ""), _lt(s["a"], True), _lt(s["b"], True),
            s["n"] or 0, s["cl"] or 0, s["sl"] or 0))
    out.append("</table>")
    adj = c.execute("""SELECT kind2, freq, rfss, site, MIN(t) a, MAX(t) b FROM events WHERE kind='ADJ' AND t BETWEEN ? AND ?
                       GROUP BY kind2, freq ORDER BY kind2""", (t0, t1)).fetchall()
    if adj:
        out.append("<h3>Neighbour sites announced by the control channel</h3><table><tr><th>Neighbour</th><th>Its CC MHz</th><th>Announced by</th><th>First</th></tr>")
        for a in adj:
            out.append("<tr><td>%s</td><td>%s</td><td>RFSS-site %s-%s</td><td>%s</td></tr>" % (E(a["kind2"] or ""), E(a["freq"] or ""), a["rfss"], a["site"], _lt(a["a"], True)))
        out.append("</table>")
    tl = c.execute("SELECT * FROM events WHERE kind IN ('START','SITE','CCLOST','NOTE','CLOCK') AND t BETWEEN ? AND ? ORDER BY t LIMIT 400", (t0, t1)).fetchall()
    if tl:
        out.append("<h3>Station timeline</h3><table><tr><th>Time</th><th>Event</th><th>Detail</th><th>Site</th><th>CC / freq</th></tr>")
        for e in tl:
            out.append("<tr><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>" % (_lt(e["t"], True), E(e["kind"]),
                       E(" ".join(x for x in (e["kind2"], e["reason"]) if x)), "%s-%s" % (e["rfss"], e["site"]) if e["site"] is not None else "",
                       E(e["freq"] or e["cc"] or "")))
        out.append("</table>")

    # -- traffic overview
    out.append("<h2>Traffic overview</h2>")
    kc = c.execute("SELECT kind, COUNT(*) n FROM events WHERE t BETWEEN ? AND ? AND kind IN (%s) GROUP BY kind ORDER BY n DESC" % kq, (t0, t1)).fetchall()
    out.append("<table><tr>%s</tr><tr>%s</tr></table>" % ("".join("<th>%s</th>" % E(k["kind"]) for k in kc), "".join("<td class='n'>%d</td>" % k["n"] for k in kc)))
    out.append("<div style='display:flex;gap:16px;flex-wrap:wrap'><div style='flex:1;min-width:380px'><h3>Busiest talkgroups (grants)</h3><table><tr><th>TG</th><th>Tag</th><th class='n'>Grants</th><th class='n'>Radios</th><th class='n'>Enc</th><th class='n'>Emerg</th></tr>")
    for g in c.execute("""SELECT tg, COUNT(*) n, COUNT(DISTINCT NULLIF(rid,0)) r, SUM(enc=1) en, SUM(emerg=1) em FROM events
                          WHERE kind='GRANT' AND t BETWEEN ? AND ? AND tg IS NOT NULL GROUP BY tg ORDER BY n DESC LIMIT 30""", (t0, t1)):
        out.append("<tr><td>%s</td><td>%s</td><td class='n'>%d</td><td class='n'>%d</td><td class='n'>%d</td><td class='n'>%d</td></tr>" % (g["tg"], E(_tgt(g["tg"])), g["n"], g["r"], g["en"] or 0, g["em"] or 0))
    out.append("</table></div><div style='flex:1;min-width:380px'><h3>Busiest radios</h3><table><tr><th>RID</th><th>Alias</th><th class='n'>Events</th><th class='n'>Grants</th><th class='n'>Reg/Aff fails</th><th>Sites</th></tr>")
    for r in c.execute("""SELECT rid, COUNT(*) n, SUM(kind='GRANT') g, SUM(kind='REGFAIL') f, GROUP_CONCAT(DISTINCT rfss || '-' || site) s FROM events
                          WHERE t BETWEEN ? AND ? AND rid IS NOT NULL AND kind IN (%s) GROUP BY rid ORDER BY n DESC LIMIT 30""" % kq, (t0, t1)):
        out.append("<tr><td>%s%s</td><td>%s</td><td class='n'>%d</td><td class='n'>%d</td><td class='n'>%d</td><td>%s</td></tr>" % (
            "&#128065; " if str(r["rid"]) in rids else "", r["rid"], E(_alias(r["rid"])), r["n"], r["g"] or 0, r["f"] or 0, E(r["s"] or "")))
    out.append("</table></div></div>")
    notable = c.execute("""SELECT * FROM events WHERE t BETWEEN ? AND ? AND (kind IN ('EMERG','DENY','REGFAIL','XFN','ALERT','STATUS','QUEUED') OR emerg=1)
                           ORDER BY t LIMIT 600""", (t0, t1)).fetchall()
    out.append("<h3>Notable events (emergencies, denials, failures, remote commands, status) &middot; %d%s</h3>" % (len(notable), " (first 600)" if len(notable) >= 600 else ""))
    if notable: out.append(_ev_table(notable, rids))
    else: out.append("<div class='mut'>None.</div>")

    # -- watched radios
    out.append("<h2>Watched radios</h2>")
    if not rids: out.append("<div class='mut'>No radios were on watch.</div>")
    else:
        out.append("<table><tr><th>RID</th><th>Alias</th><th>First heard</th><th>Last heard</th><th class='n'>Events</th><th class='n'>Grants</th>"
                   "<th class='n'>Reg</th><th class='n'>Affil</th><th class='n'>Fails/denies</th><th class='n'>Emerg</th><th>Sites</th><th>Uplink RF min / BER max</th><th>Voice err avg / max</th></tr>")
        for rid in rids:
            r = c.execute("""SELECT COUNT(*) n, MIN(t) a, MAX(t) b, SUM(kind='GRANT') g, SUM(kind='REG') rg, SUM(kind='AFFIL') af,
                             SUM(kind IN ('REGFAIL','DENY') OR granted=0) f, SUM(emerg=1 OR kind='EMERG') em, GROUP_CONCAT(DISTINCT rfss || '-' || site) s
                             FROM events WHERE (rid=? OR src=?) AND t BETWEEN ? AND ? AND kind IN (%s)""" % kq, (int(rid), int(rid), t0, t1)).fetchone()
            u = c.execute("SELECT MIN(rf) rf, MAX(ber) ber, COUNT(*) n FROM quality WHERE rid=? AND kind='uplink' AND t BETWEEN ? AND ?", (int(rid), t0, t1)).fetchone()
            v = c.execute("SELECT AVG(verr) a, MAX(verr) m, COUNT(*) n FROM quality WHERE rid=? AND kind='voice' AND t BETWEEN ? AND ?", (int(rid), t0, t1)).fetchone()
            out.append("<tr><td><b>%s</b></td><td>%s</td><td>%s</td><td>%s</td><td class='n'>%d</td><td class='n'>%d</td><td class='n'>%d</td><td class='n'>%d</td>"
                       "<td class='n'>%s</td><td class='n'>%d</td><td>%s</td><td>%s</td><td>%s</td></tr>" % (
                rid, E(_alias(rid)), _lt(r["a"], True) or "<span class='mut'>not heard</span>", _lt(r["b"], True), r["n"], r["g"] or 0, r["rg"] or 0, r["af"] or 0,
                ("<span class='bad'>%d</span>" % r["f"]) if r["f"] else "0", r["em"] or 0, E(r["s"] or ""),
                ("%s / %s (%d)" % (u["rf"], u["ber"], u["n"])) if u["n"] else "-", ("%.4f / %.4f (%d)" % (v["a"], v["m"], v["n"])) if v["n"] else "-"))
        out.append("</table><div class='mut'>Uplink RF/BER: the codes the <i>site</i> reports for the radio (P25 Phase 2 power-control signal quality, 0-15; higher RF = stronger, "
                   "higher BER = worse). Voice err: vocoder error rate as this receiver decoded that radio's calls (needs voice following or wideband).</div>")
        for rid in rids:
            out.append("<h3>%s %s</h3>" % (rid, E(_alias(rid))))
            evs = c.execute("SELECT * FROM events WHERE (rid=? OR src=?) AND t BETWEEN ? AND ? AND kind IN (%s) ORDER BY t" % kq, (int(rid), int(rid), t0, t1)).fetchall()
            if not evs:
                out.append("<div class='mut'>Not heard on the control channel during this time.</div>"); continue
            tgs = collections.Counter(e["tg"] for e in evs if e["tg"] is not None)
            sites = collections.OrderedDict()
            for e in evs:
                if e["site"] is None: continue
                k = "%s-%s" % (e["rfss"], e["site"]); s = sites.setdefault(k, [e["t"], e["t"], 0]); s[1] = e["t"]; s[2] += 1
            out.append("<table><tr><td class='k'>Activity</td><td>%s</td></tr>" % E(", ".join("%s %d" % kv for kv in collections.Counter(e["kind"] for e in evs).most_common())))
            out.append("<tr><td class='k'>Talkgroups</td><td>%s</td></tr>" % E(", ".join("%s%s (%d)" % (t, (" " + _tgt(t)) if _tgt(t) else "", n) for t, n in tgs.most_common(20))))
            out.append("<tr><td class='k'>Sites (RFSS-site): first - last, events</td><td>%s</td></tr>" % E("; ".join("%s: %s - %s, %d" % (k, _lt(a), _lt(b), n) for k, (a, b, n) in sites.items())))
            fails = [e for e in evs if e["kind"] in ("REGFAIL", "DENY") or e["granted"] == 0]
            if fails: out.append("<tr><td class='k'>Failures / denials</td><td class='bad'>%s</td></tr>" % E("; ".join("%s %s %s" % (_lt(e["t"]), e["kind"], e["reason"] or e["kind2"] or "") for e in fails[:30])))
            qs = c.execute("SELECT * FROM quality WHERE rid=? AND kind='uplink' AND t BETWEEN ? AND ? ORDER BY t", (int(rid), t0, t1)).fetchall()
            if qs:
                rf = [q["rf"] for q in qs]; ber = [q["ber"] for q in qs]
                out.append("<tr><td class='k'>Uplink sig-qual (site-measured)</td><td>%d reports &middot; RF min %d / avg %.1f / max %d &middot; BER avg %.1f / max %d &middot; last %s: RF %d BER %d</td></tr>"
                           % (len(qs), min(rf), sum(rf) / len(rf), max(rf), sum(ber) / len(ber), max(ber), _lt(qs[-1]["t"]), rf[-1], ber[-1]))
                out.append("<tr><td class='k'>Uplink trend (5-min buckets)</td><td class='mono'>%s</td></tr>" % E(_buckets(qs)))
            vs = c.execute("SELECT * FROM quality WHERE rid=? AND kind='voice' AND t BETWEEN ? AND ? ORDER BY t", (int(rid), t0, t1)).fetchall()
            if vs:
                er = [q["verr"] for q in vs]
                out.append("<tr><td class='k'>Voice error rate (as received)</td><td>%d samples &middot; avg %.4f / max %.4f</td></tr>" % (len(vs), sum(er) / len(er), max(er)))
            out.append("</table>")
            out.append(_ev_table(evs[-1500:], rids, raw=True))
            if len(evs) > 1500: out.append("<div class='mut'>Showing the last 1500 of %d events; the CSV has all of them.</div>" % len(evs))
    out.append("</body></html>")
    with open(os.path.join(rd, base + ".html"), "w", encoding="utf-8") as fh: fh.write("".join(out))
    if period:
        with LOCKW: _conn().execute("UPDATE periods SET report=? WHERE id=?", (base + ".html", int(period)))
    return base + ".html"

def _buckets(qs, span=300):
    b = collections.OrderedDict()
    for q in qs:
        k = int(q["t"] // span) * span; b.setdefault(k, []).append(q)
    return " | ".join("%s RF %d-%d BER %d-%d (%d)" % (_lt(k)[:5], min(x["rf"] for x in v), max(x["rf"] for x in v),
                                                     min(x["ber"] for x in v), max(x["ber"] for x in v), len(v)) for k, v in list(b.items())[-48:])

def _ev_table(evs, rids, raw=False):
    E = html.escape
    o = ["<table><tr><th>Time</th><th>Event</th><th>Radio</th><th>Other radio</th><th>TG</th><th>Freq</th><th>Flags / detail</th><th>Site</th><th>Position</th>%s</tr>" % ("<th>OP25 line</th>" if raw else "")]
    for e in evs:
        flags = " ".join(x for x in (("EMERG" if e["emerg"] else ""), ("ENC" if e["enc"] else ""), ("<b class='bad'>denied/failed</b>" if e["granted"] == 0 else ""),
                                     E(e["kind2"] or ""), E(e["reason"] or "")) if x)
        o.append("<tr><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td>%s</tr>" % (
            _lt(e["t"], True), E(e["kind"]), _rlab(e["rid"], rids), _rlab(e["src"], rids),
            E("%s %s" % (e["tg"], _tgt(e["tg"]))) if e["tg"] is not None else "", E(e["freq"] or ""), flags,
            "%s-%s" % (e["rfss"], e["site"]) if e["site"] is not None else "",
            "%.5f, %.5f" % (e["lat"], e["lon"]) if e["lat"] is not None else "",
            ("<td class='mono'>%s</td>" % E(e["raw"] or "")) if raw else ""))
    o.append("</table>")
    return "".join(o)

def _rlab(r, rids):
    if not r: return ""
    a = _alias(r)
    return "%s%s%s" % ("<b>" if str(r) in rids else "", r, ("</b>" if str(r) in rids else "")) + ((" " + html.escape(a)) if a else "")
