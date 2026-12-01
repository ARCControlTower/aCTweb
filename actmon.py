"""Local aCT data source: the aCT database, job output dirs and aCT logs on this host.

Needs the aCT package (aCT virtualenv). Methods mirror the HTTP API and take plain
argument dicts, so actweb.py can treat this source and remote peers the same way.
"""
import configparser
import glob
import http.client
import json
import logging
import os
import re
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from urllib.parse import quote, urlparse

from act.arc.aCTStatus import ARC_STATE_MAPPING
from act.common.aCTConfig import aCTConfigARC
from flask import Response, abort, send_file
from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.engine import make_url

# aCT-side PanDA job states (actpandastatus) and PanDA server states (pandastatus), in rough order
ACTPANDASTATES = [
    "sent", "starting", "running", "transferring", "tovalidate", "toresubmit", "tobekilled",
    "finished", "failed", "cancelled", "done", "donefailed", "donecancelled",
]
PANDASTATES = ["sent", "starting", "running", "holding", "transferring", "finished", "failed",
               "cancelled", "closed"]
# all aCT arcstates, in rough lifecycle order
# harvester job_table / work_table states, in rough order
HARVESTER_JOBSTATES = ["pending", "starting", "running", "transferring", "finished", "failed", "cancelled", "missed"]
HARVESTER_WORKERSTATES = ["pending", "ready", "submitted", "idle", "running", "finished", "failed", "cancelled", "missed"]
ARCSTATES = [
    "tosubmit", "submitting", "submitted", "running", "holding", "finishing",
    "finished", "tofetch", "done", "donefailed", "failed", "lost", "torerun",
    "toresubmit", "tocancel", "cancelling", "cancelled", "toclean",
]
# all ARC job states (State column), in lifecycle order; Undefined is set on rerun/resubmit
ARC_STATE_ORDER = [
    "Accepted", "Preparing", "Submitting", "Queuing", "Running", "Hold",
    "Finishing", "Finished", "Failed", "Killed", "Deleted", "Undefined",
]
STATES = ARC_STATE_ORDER + sorted(set(ARC_STATE_MAPPING.values()) - set(ARC_STATE_ORDER))
# columns that are never exposed
HIDDEN_COLUMNS = {"DelegationID"}
MAX_LIMIT = 5000      # max jobs per list request (the aggregator fetches offset+limit per host)
MAX_FILES = 2000      # max entries listed in a job output dir
MAX_LOGLINES = 5000   # max aCT log lines returned for a job
MAX_VIEW = 5 << 20    # larger files are only offered for download
MAX_LOGVIEW = 20000   # max log file lines returned for viewing
# CE session directories of running jobs, read live from the CE with the job's proxy (pyarcrest).
# Nothing larger than SESSION_MAX is ever transferred: bigger files are shown in part (the last
# SESSION_MAX bytes, or the first with part=head) and cannot be downloaded.
SESSION_MAX = int(os.environ.get("ACTWEB_SESSION_MAX", 10 << 20))
SESSION_LISTING_MAX = 1 << 20   # max size of a directory listing from the CE
SESSION_TIMEOUT = 20            # s, per CE socket operation
SESSION_DEADLINE = 40           # s, whole request (the peer and Apache proxy timeouts are 60 s)
SESSION_SLOTS = threading.BoundedSemaphore(2)  # concurrent CE requests per worker process
# rotated log files: aCT "<name>.log-YYYYMMDD", harvester "<name>.log.YYYY-MM-DD_HH", logrotate "<name>.log.N",
# optionally compressed; group 1 is the current file name
ROTATED_LOG = re.compile(r"^(.+\.log)(?:-\d{8}|\.\d{4}-\d\d-\d\d(?:_\d\d)?|\.\d+)(?:\.gz)?$")

# columns shown in the job list; also the whitelist for sorting
BASE_LIST_COLUMNS = [
    "id", "appjobid", "jobname", "arcstate", "State", "cluster", "Queue",
    "created", "modified", "tarcstate", "tstate", "SubmissionTime",
    "StartTime", "EndTime", "UsedTotalWallTime", "UsedTotalCPUTime",
    "UsedMainMemory", "ExitCode", "Error", "attemptsleft", "priority",
    "LocalIDFromManager", "Owner",
]
# pjid: pandajobs.id, the key for PanDA jobs that have no ARC job (id is NULL for those)
PANDA_LIST_COLUMNS = ["actpandastatus", "pandastatus", "pjid"]
JOBLOG_EXTS = ("out", "log", "jdl")  # pilot log, ARC gmlog errors, job description (see aCT)
# CRIC PanDA queue fields shown in the queues view
CRIC_QUEUE_FIELDS = ["status", "state", "type", "resource_type", "corecount", "cloud", "country",
                     "atlas_site", "tier", "harvester", "pilot_manager", "workflow", "comment",
                     "status_reason", "last_modified", "maxrss", "maxtime"]
# PanDA job states that count as active in the queues view
ACTIVE_PANDA = ["sent", "starting", "running", "transferring", "toresubmit"]
# harvester worker states that count as active in the queues view
ACTIVE_WORKERS = ["submitted", "idle", "running"]


def clusterName(url):
    if not url:
        return ""
    p = urlparse(url)
    return p.hostname + p.path if p.hostname else url


def jsonValue(v):
    if isinstance(v, datetime):
        # aCT stores naive UTC timestamps
        return v.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(v, (bytes, bytearray)):
        return None
    return v


def rowDict(row, hidden=HIDDEN_COLUMNS):
    d = {k: jsonValue(v) for k, v in row.items() if k not in hidden}
    if "cluster" in d:
        d["clustername"] = clusterName(d["cluster"])
    return d


def resolveInDir(base, path):
    """Resolve path inside base, refusing anything that escapes it (incl. via symlinks)."""
    full = os.path.realpath(os.path.join(base, path))
    if full != base and not full.startswith(base + os.sep):
        abort(404, "file not found")
    return full


def sendFile(full, download):
    """Text files inline as text/plain, anything else (or big, or download requested) as attachment."""
    if not os.path.isfile(full):
        abort(404, "file not found")
    if download or not isText(full) or os.path.getsize(full) > MAX_VIEW:
        return send_file(full, as_attachment=True, download_name=os.path.basename(full))
    return send_file(full, mimetype="text/plain", max_age=0)


def isText(path):
    with open(path, "rb") as f:
        return isTextBytes(f.read(8192))


def fmtSize(n):
    for unit in ("B", "kB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} {unit}"
        n /= 1024


def sessionPath(path):
    """URL path of a session dir entry for A-REX, refusing '.'/'..' components."""
    parts = [p for p in (path or "").split("/") if p]
    if any(p in (".", "..") for p in parts):
        abort(404, "file not found")
    return "/".join(quote(p, safe="") for p in parts)


def readCapped(resp, limit, deadline):
    """Read at most limit bytes of an HTTP response, failing past the deadline."""
    chunks, n = [], 0
    while n < limit:
        if time.monotonic() > deadline:
            abort(504, "CE transfer too slow, try again later")
        b = resp.read(min(1 << 16, limit - n))
        if not b:
            break
        chunks.append(b)
        n += len(b)
    return b"".join(chunks)


def isTextBytes(chunk):
    chunk = chunk[:8192]
    if b"\0" in chunk:
        return False
    try:
        chunk.decode("utf-8")
    except UnicodeDecodeError as e:
        return e.start > len(chunk) - 4  # multi-byte char cut at chunk end
    return True


class LocalSource:
    """This host's aCT instance."""

    url = None

    def __init__(self, name):
        self.name = name
        conf = aCTConfigARC()
        self.tmpdir = os.path.realpath(conf.tmp.dir)
        self.logdir = conf.logger.logdir
        self.proxydir = conf.voms.proxystoredir  # proxiesid<proxyid> files, as aCT uses them
        self.engine = create_engine(
            conf.db.link,
            pool_size=2,
            max_overflow=2,
            pool_pre_ping=True,
            pool_recycle=3600,
        )
        self._detectClientTable()
        self._loadJobLogConf()
        self._harvester = None  # engine for the harvester DB, created on first use
        self._cric = (None, None)  # (mtime, {queue: info}) of the CRIC json aCT keeps
        self.logdirs = self._findLogDirs()

    @staticmethod
    def _harvesterConfig():
        """Path of this host's harvester config ($HARVESTER_CONFIG, else $PANDA_HOME/etc/panda or
        <venv>/etc/panda panda_harvester.cfg), None without harvester."""
        paths = [os.environ.get("HARVESTER_CONFIG")] + [
            os.path.join(d, "etc", "panda", "panda_harvester.cfg")
            for d in (os.environ.get("PANDA_HOME"), sys.prefix) if d]
        return next((p for p in paths if p and os.path.isfile(p)), None)

    def _harvesterEngine(self):
        """Engine for the harvester DB of this host, from the harvester config; None without harvester."""
        if self._harvester is None:
            self._harvester = False
            path = self._harvesterConfig()
            if path:
                cfg = configparser.RawConfigParser()
                cfg.read(path)
                db = cfg["db"] if cfg.has_section("db") else {}
                if db.get("engine", "sqlite") in ("mariadb", "mysql") and db.get("schema"):
                    # same MySQL driver as aCT, harvester's own account and schema
                    url = make_url(str(self.engine.url)).set(
                        username=db.get("user"), password=db.get("password"), host=db.get("host"),
                        port=int(db.get("port") or 3306), database=db.get("schema"))
                    self._harvester = create_engine(url, pool_size=1, max_overflow=2,
                                                    pool_pre_ping=True, pool_recycle=3600)
        return self._harvester or None

    def _findLogDirs(self):
        """Log directories offered in the logs view: {key: path}. aCT's logger.logdir (also holds
        the actweb logs when run as a service) and harvester's [logger] logdir from panda_common.cfg
        next to panda_harvester.cfg."""
        dirs = {}
        if isinstance(self.logdir, str) and os.path.isdir(self.logdir):
            dirs["aCT"] = os.path.realpath(self.logdir)
        harvcfg = self._harvesterConfig()
        if harvcfg:
            cfg = configparser.RawConfigParser()
            cfg.read(os.path.join(os.path.dirname(harvcfg), "panda_common.cfg"))
            d = cfg.get("logger", "logdir", fallback=None)
            if d and os.path.isdir(d):
                dirs["harvester"] = os.path.realpath(d)
        return dirs

    def _logPath(self, dirkey, name):
        """Full path of log file name in log directory dirkey; only plain files directly in it."""
        base = self.logdirs.get(dirkey)
        if not base or not name or "/" in name or name.startswith("."):
            abort(404, "log file not found")
        full = resolveInDir(base, name)
        if os.path.dirname(full) != base or not os.path.isfile(full):
            abort(404, "log file not found")
        return full

    def _cricQueues(self):
        """PanDA queue info from the CRIC json that aCTCRICFetcher keeps up to date (cric.jsonfilename),
        reduced to what the queues view shows and cached until the file changes.
        Returns (file name, mtime or None, {queue: info}); status overrides from the aCT config win."""
        from act.common.aCTConfig import aCTConfigAPP
        conf = aCTConfigAPP()
        path = conf.cric.jsonfilename if isinstance(conf.cric.jsonfilename, str) else None
        mtime = None
        if path:
            try:
                mtime = os.stat(path).st_mtime
            except OSError:
                pass
            if mtime is not None and self._cric[0] != mtime:
                with open(path) as f:
                    raw = json.load(f)
                queues = {}
                for name, q in raw.items():
                    lm = q.get("last_modified")
                    queues[name] = {
                        **{k: q.get(k) for k in CRIC_QUEUE_FIELDS},
                        # CRIC times are UTC without zone
                        "last_modified": lm + "Z" if isinstance(lm, str) and lm[-1:].isdigit() else lm,
                        "ces": [{"endpoint": c.get("ce_endpoint"), "queue": c.get("ce_queue_name"),
                                 "flavour": c.get("ce_flavour"), "state": c.get("ce_state"),
                                 "status": c.get("ce_status")} for c in q.get("queues") or []],
                    }
                self._cric = (mtime, queues)
        queues = {k: dict(v) for k, v in (self._cric[1] or {}).items()} if mtime else {}
        # sites configured in aCT (panda.sites) can override the CRIC status
        try:
            for name, site in conf.panda.sites:
                if isinstance(site.status, str) and site.status:
                    queues.setdefault(name, {"ces": []}).update(status=site.status, statusSource="aCT config")
        except (AttributeError, TypeError):
            pass
        return path, mtime, queues

    def _loadJobLogConf(self):
        """Job log dir/URL from the ATLAS app config, where aCT keeps .out/.log/.jdl per PanDA job
        after the ARC job (and its output dir in tmp) has been cleaned."""
        self.joblogdir = self.joblogurl = None
        if not self.panda:
            return
        try:
            from act.common.aCTConfig import aCTConfigAPP
            joblog = aCTConfigAPP().joblog
        except Exception:
            return
        # missing config keys come back as {}, so only accept strings
        if isinstance(joblog.dir, str) and joblog.dir:
            self.joblogdir = joblog.dir
        if isinstance(joblog.urlprefix, str) and joblog.urlprefix:
            self.joblogurl = joblog.urlprefix.rstrip("/")

    def _detectClientTable(self):
        """aCT client engine uses clientjobs, the ATLAS (PanDA) engine uses pandajobs."""
        with self.engine.connect() as conn:
            tables = {r[0].lower() for r in conn.execute(text("SHOW TABLES"))}
            arccols = {r[0].lower() for r in conn.execute(text("SHOW COLUMNS FROM arcjobs"))}
        # without PanDA, cores come from the slots ARC reports per job (arcjobs.RequestedSlots)
        self.slots = "requestedslots" in arccols
        self.clientTable, jobname, self.clientCols = None, "NULL", None
        if "clientjobs" in tables:
            self.clientTable, jobname = "clientjobs", "c.jobname"
            self.clientCols = "c.id, c.jobname, c.created, c.modified"
        elif "pandajobs" in tables:
            # appjobid is already the PanDA ID, so show the site as the job "name"
            self.clientTable, jobname = "pandajobs", "c.siteName"
            self.clientCols = (
                "c.id, c.siteName AS jobname, c.pandaid, c.pandastatus, c.actpandastatus, "
                "c.prodSourceLabel, c.computingElement, c.node, c.corecount, c.priority, "
                "c.theartbeat, c.sendhb, c.startTime, c.endTime, c.error, "
                "c.created, c.modified")
        self.panda = self.clientTable == "pandajobs"
        self.join = f" LEFT JOIN {self.clientTable} c ON c.arcjobid = a.id" if self.clientTable else ""
        # job list columns that come from the client table, with their SQL expressions
        self.clientExprs = {"jobname": jobname}
        if self.panda:
            self.clientExprs.update(actpandastatus="c.actpandastatus", pandastatus="c.pandastatus",
                                    pjid="c.id",
                                    # PanDA jobs without an ARC job still show their PanDA ID
                                    appjobid="COALESCE(a.appjobid, CAST(c.pandaid AS CHAR))")
            # For PanDA jobs without an ARC job the ARC columns are NULL: show the equivalent
            # pandajobs value instead (ARC values win when there is an ARC job). Display and
            # sorting only; filters keep using the ARC columns.
            self.clientExprs.update(
                cluster="COALESCE(a.cluster, c.computingElement)",
                Owner="COALESCE(a.Owner, (SELECT p.dn FROM proxies p WHERE p.id = c.proxyid))",
                created="COALESCE(a.created, c.created)",
                tstate="COALESCE(a.tstate, c.modified)",
                UsedTotalWallTime="COALESCE(a.UsedTotalWallTime, TIMESTAMPDIFF(SECOND, c.startTime, c.endTime))",
                Error="COALESCE(a.Error, c.error)",
            )
        self.listColumns = BASE_LIST_COLUMNS + (PANDA_LIST_COLUMNS if self.panda else [])

    def _filters(self, args):
        """Build the list of WHERE conditions and params from request arguments."""
        filters = [("arcstate", "a.arcstate"), ("state", "a.State"), ("cluster", "a.cluster"),
                   ("owner", "a.Owner")]
        if self.panda:
            filters += [("actpandastatus", "c.actpandastatus"), ("pandastatus", "c.pandastatus"),
                        ("site", "c.siteName")]
        where, params = [], {}
        for arg, col in filters:
            val = args.get(arg)
            if val is None or val == "":
                continue
            if val == "__none__":
                where.append(f"{col} IS NULL")
            else:
                where.append(f"{col} = :{arg}")
                params[arg] = val
        q = (args.get("q") or "").strip()
        if q:
            conds = [f"{self.clientExprs.get('appjobid', 'a.appjobid')} = :qexact",
                     f"{self.clientExprs['jobname']} LIKE :qlike",
                     "a.JobID LIKE :qlike", "a.LocalIDFromManager = :qexact", "a.Owner LIKE :qlike"]
            if q.isdigit():
                conds.append("a.id = :qint")
                if self.panda:
                    conds.append("c.pandaid = :qint")
                params["qint"] = int(q)
            where.append("(" + " OR ".join(conds) + ")")
            params["qexact"] = q
            params["qlike"] = f"%{q}%"
        return where, params

    def _jobSelects(self, select, where):
        """SELECT statements whose UNION ALL gives all jobs matching where (a list of conditions).

        ARC jobs come with their client (PanDA) job if any. For PanDA, also the PanDA jobs that have
        no ARC job: not created yet, reset for resubmission, or already cleaned while the PanDA job
        is kept until archived. Their ARC columns are NULL (the LEFT JOIN finds no ARC job), so the
        same select list and conditions work for both."""
        cond = lambda extra: " WHERE " + " AND ".join(extra + where) if extra + where else ""
        selects = [f"SELECT {select} FROM arcjobs a{self.join}{cond([])}"]
        if self.panda:
            selects.append(f"SELECT {select} FROM pandajobs c LEFT JOIN arcjobs a ON a.id = c.arcjobid"
                           + cond(["a.id IS NULL"]))
        return selects

    def _jobRow(self, conn, jobid, cols="*"):
        row = conn.execute(text(f"SELECT {cols} FROM arcjobs WHERE id = :id"),
                           {"id": jobid}).mappings().first()
        if row is None:
            abort(404, "job not found")
        return row

    def _outputDir(self, row):
        """Job results directory in aCT tmp dir, named after the ARC job ID (see aCTFetcher)."""
        arcid = row["IDFromEndpoint"] or (row["JobID"] or "").rsplit("/", 1)[-1]
        if not arcid or "/" in arcid or arcid.startswith("."):
            return None
        return os.path.join(self.tmpdir, arcid)

    def _jobLog(self, client):
        """Job log files kept by aCT for a PanDA job: <joblog.dir>/<created date>/<site>/<pandaid>.*"""
        if not self.joblogdir or not client:
            return None
        site, pandaid, created = client.get("jobname"), client.get("pandaid"), client.get("created")
        if not site or not pandaid or not created or "/" in site or site.startswith("."):
            return None
        rel = f"{created.strftime('%Y-%m-%d')}/{site}"
        files = []
        for ext in JOBLOG_EXTS:
            name = f"{pandaid}.{ext}"
            full = os.path.join(self.joblogdir, rel, name)
            if os.path.isfile(full):
                files.append({"name": name, "size": os.path.getsize(full)})
        # files are served by actweb itself (joblogfile), not by joblog.urlprefix: that Apache
        # needs a grid client certificate and is not reachable through the actweb proxy
        return {"dir": os.path.join(self.joblogdir, rel), "pjid": client.get("id"), "files": files}

    # ---- API ----

    def summary(self):
        cols = ["a.cluster", "a.arcstate", "a.State", "a.Owner"]
        if self.panda:
            cols += ["c.siteName", "c.actpandastatus", "c.pandastatus"]
        # also sum the cores of each group: PanDA corecount, else ARC RequestedSlots
        # (jobs without a value count as 1 core)
        agg = "COUNT(*) AS n"
        if self.panda:
            agg += ", CAST(SUM(COALESCE(c.corecount, 1)) AS SIGNED) AS cores"
        elif self.slots:
            agg += ", CAST(SUM(COALESCE(NULLIF(a.RequestedSlots, 0), 1)) AS SIGNED) AS cores"
        with self.engine.connect() as conn:
            rows = conn.execute(text(
                f"SELECT {', '.join(cols)}, {agg} FROM arcjobs a{self.join if self.panda else ''} "
                f"GROUP BY {', '.join(cols)}")).mappings().all()
            if self.panda:
                # PanDA jobs without an ARC job: ARC columns are NULL, shown as "(none)"
                rows += conn.execute(text(
                    f"SELECT {', '.join(cols)}, {agg} FROM pandajobs c "
                    "LEFT JOIN arcjobs a ON a.id = c.arcjobid WHERE a.id IS NULL "
                    f"GROUP BY {', '.join(cols)}")).mappings().all()
        out = {
            "time": jsonValue(datetime.utcnow()),
            "arcstates": ARCSTATES,
            "states": STATES,
            "rows": [{**r, "clustername": clusterName(r["cluster"])} for r in rows],
        }
        if self.panda:
            out.update(actpandastates=ACTPANDASTATES, pandastates=PANDASTATES)
            # CRIC status of all PanDA queues (not only the local sites, so that the aggregator can
            # show it for sites of peers without CRIC info); a broken CRIC file must not break the summary
            try:
                cric = self._cricQueues()[2]
            except (OSError, ValueError) as e:
                cric = {}
                logging.getLogger(__name__).warning("cannot read CRIC queues: %s", e)
            out["queuestatus"] = {name: q.get("status") for name, q in cric.items() if q.get("status")}
        return out

    def jobs(self, args):
        where, params = self._filters(args)
        sort = args.get("sort") or "id"
        if sort not in self.listColumns:
            abort(400, "invalid sort column")
        order = "ASC" if args.get("order") == "asc" else "DESC"
        try:
            limit = min(max(int(args.get("limit", 100)), 1), MAX_LIMIT)
            offset = max(int(args.get("offset", 0)), 0)
        except ValueError:
            abort(400, "invalid limit/offset")

        # every column aliased, so the UNION and the outer ORDER BY can refer to the alias
        cols = ", ".join(f"{self.clientExprs.get(c, f'a.`{c}`')} AS `{c}`" for c in self.listColumns)
        union = " UNION ALL ".join(self._jobSelects(cols, where))
        tiebreak = ", j.`id` DESC" + (", j.`pjid` DESC" if self.panda else "")
        with self.engine.connect() as conn:
            total = conn.execute(text(f"SELECT COUNT(*) FROM ({union}) j"), params).scalar()
            rows = conn.execute(text(
                f"SELECT * FROM ({union}) j ORDER BY j.`{sort}` {order}{tiebreak} "
                "LIMIT :limit OFFSET :offset"),
                {**params, "limit": limit, "offset": offset}).mappings().all()
        return {"total": total, "offset": offset, "limit": limit,
                "jobs": [rowDict(r) for r in rows]}

    def job(self, jobid):
        with self.engine.connect() as conn:
            row = self._jobRow(conn, jobid)
            client = None
            if self.clientTable:
                client = conn.execute(text(
                    f"SELECT {self.clientCols} FROM {self.clientTable} c WHERE c.arcjobid = :id"),
                    {"id": jobid}).mappings().first()
            desc = None
            if row["jobdesc"]:
                desc = conn.execute(text(
                    "SELECT jobdescription FROM jobdescriptions WHERE id = :id"),
                    {"id": row["jobdesc"]}).scalar()
            proxy = None
            if row["proxyid"]:
                proxy = conn.execute(text(
                    "SELECT dn, attribute, expirytime FROM proxies WHERE id = :id"),
                    {"id": row["proxyid"]}).mappings().first()
        return {
            "job": rowDict(row),
            "client": rowDict(client) if client else None,
            "proxy": rowDict(proxy) if proxy else None,
            "jobdescription": desc,
            "joblog": self._jobLog(client) if self.panda else None,
        }

    def pandajob(self, pjid):
        """A PanDA job by pandajobs.id, for jobs without an ARC job (no arcjobs id to look up)."""
        if not self.panda:
            abort(404, "no PanDA jobs on this host")
        with self.engine.connect() as conn:
            client = conn.execute(text(
                f"SELECT {self.clientCols}, c.arcjobid FROM pandajobs c WHERE c.id = :id"),
                {"id": pjid}).mappings().first()
            if client is None:
                abort(404, "PanDA job not found")
            # arcjobid may still point to an ARC job (e.g. a link from an old list)
            arcid = None
            if client["arcjobid"]:
                arcid = conn.execute(text("SELECT id FROM arcjobs WHERE id = :id"),
                                     {"id": client["arcjobid"]}).scalar()
        return {"client": rowDict(client), "arcjobid": arcid, "joblog": self._jobLog(client)}

    def files(self, jobid):
        with self.engine.connect() as conn:
            row = self._jobRow(conn, jobid, "IDFromEndpoint, JobID")
        d = self._outputDir(row)
        if not d or not os.path.isdir(d):
            return {"dir": d, "exists": False, "files": []}
        base = os.path.realpath(d)
        files, truncated = [], False
        for root, dirs, names in os.walk(base):
            dirs.sort()
            for name in sorted(names):
                full = os.path.join(root, name)
                try:
                    st = os.stat(full)
                except OSError:
                    continue
                files.append({"path": os.path.relpath(full, base), "size": st.st_size,
                              "mtime": jsonValue(datetime.utcfromtimestamp(st.st_mtime))})
                if len(files) >= MAX_FILES:
                    truncated = True
                    break
            if truncated:
                break
        return {"dir": d, "exists": True, "files": files, "truncated": truncated}

    def file(self, jobid, path, download):
        """Flask response with the file contents."""
        with self.engine.connect() as conn:
            row = self._jobRow(conn, jobid, "IDFromEndpoint, JobID")
        d = self._outputDir(row)
        if not d or not os.path.isdir(d):
            abort(404, "job has no output directory")
        return sendFile(resolveInDir(os.path.realpath(d), path), download)

    @contextmanager
    def _ceSession(self, jobid):
        """(pyarcrest client, ARC job ID) for the job's CE, with the job's proxy as aCT uses it.
        Limits concurrent CE requests and maps network errors to 502."""
        with self.engine.connect() as conn:
            row = self._jobRow(conn, jobid, "cluster, IDFromEndpoint, proxyid")
        arcid = row["IDFromEndpoint"]
        if not row["cluster"] or not arcid or not row["proxyid"] or "/" in arcid or arcid.startswith("."):
            abort(404, "job is not on a CE (not submitted yet?)")
        proxy = os.path.join(self.proxydir, f"proxiesid{row['proxyid']}")
        if not os.path.isfile(proxy):
            abort(404, "job proxy not found")
        if not SESSION_SLOTS.acquire(timeout=5):
            abort(503, "too many session directory requests, try again")
        client = None
        try:
            from pyarcrest.arc import ARCRest  # aCT's ARC REST client
            try:
                client = ARCRest.getClient(url=row["cluster"], proxypath=proxy, timeout=SESSION_TIMEOUT)
            except Exception as e:  # connection, TLS, expired proxy, unsupported CE
                abort(502, f"cannot connect to the CE: {str(e)[:200]}")
            yield client, arcid
        except (OSError, http.client.HTTPException) as e:  # timeouts, dropped connections
            abort(502, f"CE request failed: {type(e).__name__} {str(e)[:200]}")
        finally:
            if client:
                client.close()  # also drops any unread rest of a capped response
            SESSION_SLOTS.release()

    @staticmethod
    def _ceError(status, what):
        if status == 404:
            abort(404, f"{what} not found on the CE (job finished or cleaned?)")
        abort(502, f"CE answered HTTP {status} for {what}")

    def session(self, jobid, path):
        """Listing of a directory in the job's session directory on the CE (names only)."""
        p = sessionPath(path)
        with self._ceSession(jobid) as (client, arcid):
            resp = client._request("GET", f"/jobs/{arcid}/session/{p}",
                                   headers={"Accept": "application/json"})
            if resp.status != 200:
                self._ceError(resp.status, "session directory")
            ctype = resp.getheader("Content-Type") or ""
            # a file path returns the file itself: never read more than a listing's worth
            body = resp.read(SESSION_LISTING_MAX + 1)
        if "json" not in ctype or len(body) > SESSION_LISTING_MAX:
            abort(400, "not a directory")
        try:
            listing = json.loads(body) if body.strip() else {}
        except ValueError:
            abort(400, "not a directory")
        # A-REX gives a string instead of a list for a single entry (see pyarcrest downloadListing)
        entries = {}
        for key in ("file", "dirs"):
            v = listing.get(key) or []
            entries[key] = sorted(v if isinstance(v, list) else [v])
        files, dirs = entries["file"][:MAX_FILES], entries["dirs"][:MAX_FILES]
        return {"path": "/".join(x for x in (path or "").split("/") if x), "files": files, "dirs": dirs,
                "truncated": len(files) + len(dirs) < len(entries["file"]) + len(entries["dirs"]),
                "maxview": SESSION_MAX}

    def sessionfile(self, jobid, path, part, download):
        """Flask response with a file from the job's session directory on the CE, at most
        SESSION_MAX bytes: the last ones of a bigger file (the first with part=head), which
        is then not offered for download. X-File-Size/X-Range-Start tell what is shown."""
        p = sessionPath(path)
        if not p:
            abort(404, "file not found")
        deadline = time.monotonic() + SESSION_DEADLINE
        with self._ceSession(jobid) as (client, arcid):
            endpoint = f"/jobs/{arcid}/session/{p}"
            resp = client._request("HEAD", endpoint, headers={})
            resp.read()
            if resp.status != 200:
                self._ceError(resp.status, "file")
            try:
                size = int(resp.getheader("Content-Length"))
            except (TypeError, ValueError):
                size = None
            big = size is None or size > SESSION_MAX
            if download and big:
                abort(413, f"file is larger than {fmtSize(SESSION_MAX)}, too big to download through actweb")
            start, headers = 0, {}
            if size is not None and size > SESSION_MAX:
                # explicit range: A-REX ignores suffix ranges (bytes=-N) and sends the whole file
                start = 0 if part == "head" else size - SESSION_MAX
                headers["Range"] = f"bytes={start}-{start + SESSION_MAX - 1}"
            resp = client._request("GET", endpoint, headers=headers)
            if resp.status == 200 and start:
                start = 0  # range not honoured: the beginning of the file comes instead
            elif resp.status not in (200, 206):
                self._ceError(resp.status, "file")
            data = readCapped(resp, SESSION_MAX, deadline)
            # size unknown (no Content-Length): more data means the file was cut
            more = size is None and len(data) == SESSION_MAX and resp.read(1) != b""
        truncated = more or (size is not None and len(data) < size)
        if start:
            # tail: start at a line boundary (also skips a multi-byte character cut in half)
            nl = data.find(b"\n", 0, 1 << 16)
            if nl >= 0:
                data, start = data[nl + 1:], start + nl + 1
        text = isTextBytes(data)
        if not text and truncated:
            abort(413, f"binary file larger than {fmtSize(SESSION_MAX)}, cannot be shown")
        headers = {"X-File-Size": "" if size is None else str(size), "X-Range-Start": str(start),
                   "Cache-Control": "no-store"}
        if download or not text:
            resp = Response(data, mimetype="application/octet-stream", headers=headers)
            resp.headers.set("Content-Disposition", "attachment", filename=path.rsplit("/", 1)[-1])
            return resp
        return Response(data, mimetype="text/plain", headers=headers)

    def joblogfile(self, pjid, name, download):
        """Flask response with one of the job log files of PanDA job pjid (see _jobLog)."""
        if not self.panda or not self.joblogdir:
            abort(404, "no job logs on this host")
        with self.engine.connect() as conn:
            client = conn.execute(text(f"SELECT {self.clientCols} FROM pandajobs c WHERE c.id = :id"),
                                  {"id": pjid}).mappings().first()
        if client is None:
            abort(404, "PanDA job not found")
        joblog = self._jobLog(client)
        # only this job's own <pandaid>.out/.log/.jdl, nothing else from the job log dir
        if not joblog or name not in {f["name"] for f in joblog["files"]}:
            abort(404, "file not found")
        return sendFile(resolveInDir(os.path.realpath(joblog["dir"]), name), download)

    def harvester(self):
        """Harvester jobs and workers grouped by site, status (and CE for workers), with cores."""
        engine = self._harvesterEngine()
        if engine is None:
            return {"time": jsonValue(datetime.utcnow()), "available": False, "jobs": [], "workers": []}
        cores = "CAST(SUM(COALESCE(nCore, 1)) AS SIGNED) AS cores"
        with engine.connect() as conn:
            # prodSourceLabel: in jobParams (JSON) for jobs, jobType for workers
            jobs = conn.execute(text(
                "SELECT computingSite, status, subStatus, resourceType, "
                "JSON_UNQUOTE(JSON_EXTRACT(jobParams, '$.prodSourceLabel')) AS prodSourceLabel, "
                f"COUNT(*) AS n, {cores} FROM job_table "
                "GROUP BY computingSite, status, subStatus, resourceType, prodSourceLabel")).mappings().all()
            workers = conn.execute(text(
                "SELECT computingSite, computingElement, status, resourceType, jobType AS prodSourceLabel, "
                f"COUNT(*) AS n, {cores} FROM work_table "
                "GROUP BY computingSite, computingElement, status, resourceType, jobType")).mappings().all()
        return {"time": jsonValue(datetime.utcnow()), "available": True,
                "jobstates": HARVESTER_JOBSTATES, "workerstates": HARVESTER_WORKERSTATES,
                "jobs": [dict(r) for r in jobs],
                "workers": [{**r, "cename": clusterName(r["computingElement"]) if r["computingElement"] else None}
                            for r in workers]}

    def queues(self):
        """PanDA queues served here (harvester pq_table, sites of aCT's PanDA jobs) with their CRIC
        status, harvester queue limits and activity, and the active jobs/workers per queue."""
        now = jsonValue(datetime.utcnow())
        if not self.panda:
            return {"time": now, "available": False, "queues": []}
        cricfile, cricmtime, cric = self._cricQueues()
        harv, workers, jobs = {}, {}, {}
        cores = "CAST(SUM(COALESCE({}, 1)) AS SIGNED)"
        with self.engine.connect() as conn:
            for r in conn.execute(text(
                    f"SELECT siteName, actpandastatus, COUNT(*) AS n, {cores.format('corecount')} AS cores "
                    "FROM pandajobs GROUP BY siteName, actpandastatus")).mappings():
                if r["siteName"]:
                    jobs.setdefault(r["siteName"], {})[r["actpandastatus"]] = {"n": r["n"], "cores": r["cores"]}
        engine = self._harvesterEngine()
        if engine is not None:
            with engine.connect() as conn:
                for r in conn.execute(text(
                        "SELECT queueName, COUNT(*) AS entries, SUM(maxWorkers) AS maxWorkers, "
                        "SUM(nQueueLimitWorker) AS nQueueLimitWorker, SUM(nQueueLimitJob) AS nQueueLimitJob, "
                        "MAX(jobFetchTime) AS jobFetchTime, MAX(submitTime) AS submitTime "
                        "FROM pq_table GROUP BY queueName")).mappings():
                    # SUM() gives Decimal (or NULL); timestamps are naive UTC
                    harv[r["queueName"]] = {k: (jsonValue(v) if k.endswith("Time") or v is None else int(v))
                                            for k, v in r.items() if k != "queueName"}
                for r in conn.execute(text(
                        f"SELECT computingSite, status, COUNT(*) AS n, {cores.format('nCore')} AS cores "
                        "FROM work_table WHERE status IN :states GROUP BY computingSite, status")
                        .bindparams(bindparam("states", expanding=True)),
                        {"states": ACTIVE_WORKERS}).mappings():
                    workers.setdefault(r["computingSite"], {})[r["status"]] = {"n": r["n"], "cores": r["cores"]}
        names = set(harv) | set(jobs)
        queues = []
        for name in sorted(names, key=str.casefold):
            info = cric.get(name)
            queues.append({"name": name, "cric": info is not None, **(info or {"ces": []}),
                           "harvester_queue": harv.get(name), "jobs": jobs.get(name, {}),
                           "workers": workers.get(name, {})})
        return {"time": now, "available": True, "cricfile": cricfile,
                "crictime": jsonValue(datetime.utcfromtimestamp(cricmtime)) if cricmtime else None,
                "harvester": engine is not None, "activestates": ACTIVE_PANDA,
                "workerstates": ACTIVE_WORKERS, "queues": queues}

    def logs(self):
        """Current log files (rotated versions only counted) of the log directories."""
        files = []
        for key, d in self.logdirs.items():
            rotated, current = {}, []
            try:
                entries = list(os.scandir(d))
            except OSError as e:
                abort(500, f"cannot list {d}: {e.strerror}")
            for e in entries:
                if e.name.startswith("."):
                    continue
                m = ROTATED_LOG.match(e.name)
                if m:
                    rotated[m.group(1)] = rotated.get(m.group(1), 0) + 1
                else:
                    current.append(e)
            for e in current:
                try:
                    if not e.is_file():
                        continue
                    st = e.stat()
                except OSError:
                    continue
                files.append({"dir": key, "name": e.name, "size": st.st_size,
                              "mtime": jsonValue(datetime.utcfromtimestamp(st.st_mtime)),
                              "rotated": rotated.get(e.name, 0)})
        return {"time": jsonValue(datetime.utcnow()), "dirs": self.logdirs, "files": files}

    def logversions(self, dirkey, name):
        """The current file name and its rotated versions, newest first."""
        self._logPath(dirkey, name)
        base = self.logdirs[dirkey]
        out = []
        for e in os.scandir(base):
            m = ROTATED_LOG.match(e.name)
            if e.name == name or (m and m.group(1) == name):
                try:
                    st = e.stat()
                except OSError:
                    continue
                out.append({"name": e.name, "size": st.st_size, "current": e.name == name,
                            "mtime": jsonValue(datetime.utcfromtimestamp(st.st_mtime))})
        out.sort(key=lambda f: (f["current"], f["mtime"]), reverse=True)
        return {"dir": dirkey, "name": name, "versions": out}

    def logfile(self, dirkey, name, args):
        """Last lines of a log file, optionally only lines containing args["grep"] (case-insensitive);
        the whole file as attachment with args["download"]."""
        full = self._logPath(dirkey, name)
        if args.get("download"):
            return sendFile(full, True)
        try:
            nlines = min(max(int(args.get("lines", 1000)), 1), MAX_LOGVIEW)
        except ValueError:
            abort(400, "invalid lines")
        st = os.stat(full)
        info = {"dir": dirkey, "name": name, "size": st.st_size,
                "mtime": jsonValue(datetime.utcfromtimestamp(st.st_mtime))}
        if name.endswith(".gz") or not isText(full):
            return {**info, "binary": True, "text": "", "lines": 0}
        pattern = (args.get("grep") or "").strip()
        tail = ["tail", "-n", str(nlines)]
        try:
            if pattern:
                # grep the whole file, keep the last matches; -a: treat stray binary bytes as text
                grep = subprocess.Popen(["grep", "-F", "-i", "-a", "--", pattern, full], stdout=subprocess.PIPE)
                try:
                    out = subprocess.run(tail, stdin=grep.stdout, stdout=subprocess.PIPE, timeout=20).stdout
                finally:
                    grep.stdout.close()
                    grep.kill()
                    grep.wait()
            else:
                out = subprocess.run(tail + ["--", full], stdout=subprocess.PIPE, timeout=20).stdout
        except subprocess.TimeoutExpired:
            abort(504, "log search timed out")
        text_ = out.decode("utf-8", errors="replace")
        n = text_.count("\n")
        return {**info, "text": text_, "lines": n, "grep": pattern, "limit": nlines,
                "truncated": n >= nlines}

    def processes(self):
        """aCT processes of this user: aCTMain and the processes it started. Per-CE processes
        (aCTSubmitter, aCTStatus, ...) have the CE URL as argument, the others none."""
        try:
            out = subprocess.run(["ps", "-u", str(os.geteuid()), "-o", "pid=,ppid=,etimes=,pcpu=,rss=,args="],
                                 stdout=subprocess.PIPE, encoding="utf-8", errors="replace",
                                 timeout=10, check=True).stdout
        except (subprocess.SubprocessError, OSError) as e:
            abort(500, f"ps failed: {e}")
        procs = {}
        for line in out.splitlines():
            f = line.split(None, 5)
            if len(f) < 6:
                continue
            args = f[5].split()
            procs[int(f[0])] = {"pid": int(f[0]), "ppid": int(f[1]), "etime": int(f[2]),
                                "cpu": float(f[3]), "rss": int(f[4]) * 1024,
                                "name": args[0], "cluster": args[1] if len(args) > 1 else None}
        mains = {pid for pid, p in procs.items() if p["name"] == "aCTMain"}
        result = []
        for p in procs.values():
            if p["pid"] in mains or (p["ppid"] in mains and p["name"].startswith("aCT")):
                p["clustername"] = clusterName(p["cluster"]) if p["cluster"] else None
                result.append(p)
        result.sort(key=lambda p: (p["cluster"] is not None, p["name"], p["cluster"] or ""))
        return {"time": jsonValue(datetime.utcnow()), "main": bool(mains), "processes": result}

    def actlog(self, jobid):
        """aCT log lines mentioning appjob(<appjobid>), from logs written since the job was created."""
        with self.engine.connect() as conn:
            row = self._jobRow(conn, jobid, "appjobid, created")
        if not row["appjobid"]:
            return {"lines": [], "files": [], "truncated": False}
        since = row["created"].replace(tzinfo=timezone.utc).timestamp() if row["created"] else 0
        logs = sorted(f for f in glob.glob(os.path.join(self.logdir, "aCT*.log*"))
                      if os.path.isfile(f) and os.path.getmtime(f) >= since)
        lines = []
        if logs:
            try:
                out = subprocess.run(["grep", "-F", "-H", "--", f"appjob({row['appjobid']})"] + logs,
                                     stdout=subprocess.PIPE, encoding="utf-8", errors="replace",
                                     timeout=20).stdout
            except subprocess.TimeoutExpired:
                abort(504, "log search timed out")
            for line in out.splitlines():
                fname, _, msg = line.partition(":")
                lines.append({"file": os.path.basename(fname), "line": msg})
        # lines start with "[YYYY-mm-dd HH:MM:SS,ms]" so string sort is chronological
        lines.sort(key=lambda l: l["line"])
        truncated = len(lines) > MAX_LOGLINES
        return {"lines": lines[-MAX_LOGLINES:], "truncated": truncated,
                "files": [os.path.basename(f) for f in logs]}
