"""Read-only web viewer for aCT arcjobs, optionally aggregating several aCT hosts.

Data comes from "sources": this host's aCT instance (actmon.LocalSource) and/or peers,
i.e. actweb instances on other aCT hosts, given in ACTWEB_PEERS. Summary and job list
requests are fanned out to all sources and merged; per-job requests are routed to the
source named by the "host" argument. Peers are always queried with local=1, so they
answer with their own data only (no recursion between aggregators).

Environment:
  ACTWEB_NAME     name of this host in the UI (default: short host name)
  ACTWEB_LOCAL    1 (default) serve this host's aCT data, 0 aggregator only (aCT not needed)
  ACTWEB_PEERS    space/comma separated peers, "[name=]https://host:port", e.g.
                  "https://act6.example.org:8443 act7=https://act7.example.org:8443"
                  (default name: short host name of the URL); may list this host itself, which
                  is skipped when serving local data, so all hosts can share the same list
  ACTWEB_PEER_CA  CA directory/file to verify peers (default /etc/grid-security/certificates)
  ACTWEB_ALLOWED_HOSTS  see allowedClients(); peers must list the aggregator host here
  ACTWEB_SESSION_MAX  max bytes of a CE session dir file shown (default 10 MB, see actmon)

Run with the aCT virtualenv, e.g.:
    ./run.sh   (or: <aCT venv>/bin/gunicorn -w 2 -b 127.0.0.1:8443 actweb:app)
"""
import os
import socket
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from urllib.parse import quote, urlparse

import requests
from flask import Flask, Response, abort, jsonify, request, send_from_directory
from werkzeug.exceptions import HTTPException, default_exceptions

MAX_DEPTH = 5000     # max offset+limit for a job list merged from several hosts
PEER_TIMEOUT = 30    # s, per peer request (the aCT log search takes up to 20 s)
SESSION_PEER_TIMEOUT = 55  # s, CE session dir requests (the peer gives up on the CE after 40 s)

app = Flask(__name__, static_folder="static")


def allowedClients():
    """IPs allowed to connect: loopback plus the addresses of ACTWEB_ALLOWED_HOSTS
    (space/comma separated host names or IPs, e.g. the remote Apache proxy).
    Empty/unset means no restriction (use only when bound to 127.0.0.1)."""
    hosts = os.environ.get("ACTWEB_ALLOWED_HOSTS", "").replace(",", " ").split()
    if not hosts:
        return None
    ips = {"127.0.0.1", "::1"}
    for h in hosts:
        try:
            ips.update(ai[4][0] for ai in socket.getaddrinfo(h, None))
        except socket.gaierror as e:
            app.logger.error("cannot resolve allowed host %s: %s", h, e)
    return ips


ALLOWED_CLIENTS = allowedClients()


@app.before_request
def checkClient():
    if ALLOWED_CLIENTS is None:
        return
    addr = request.remote_addr or ""
    if addr.startswith("::ffff:"):  # IPv4-mapped IPv6
        addr = addr[7:]
    if addr not in ALLOWED_CLIENTS:
        abort(403, "forbidden")


# ---------- sources ----------

class SourceError(Exception):
    """A peer request failed; carries the HTTP status to report."""

    def __init__(self, code, message):
        super().__init__(message)
        # peer-side server errors are reported as bad gateway, keeping the message
        self.code = code if code in default_exceptions and code < 500 else 502


class PeerSource:
    """Another actweb instance, queried over https for its local data."""

    def __init__(self, name, url):
        self.name = name
        self.url = url.rstrip("/")
        self.session = requests.Session()
        self.session.verify = os.environ.get("ACTWEB_PEER_CA", "/etc/grid-security/certificates")

    def _get(self, path, params=None, stream=False, timeout=PEER_TIMEOUT):
        try:
            r = self.session.get(self.url + path, params={**(params or {}), "local": 1},
                                 timeout=(5, timeout), stream=stream)
        except requests.RequestException as e:
            app.logger.warning("peer %s: %s", self.name, e)
            if isinstance(e, requests.exceptions.SSLError):
                msg = "TLS error (certificate not trusted or wrong host name?)"
            elif isinstance(e, requests.Timeout):
                msg = "timed out"
            elif isinstance(e, requests.ConnectionError):
                msg = "cannot connect"
            else:
                msg = type(e).__name__
            raise SourceError(502, f"{self.name}: {msg}") from None
        if not r.ok:
            try:
                msg = r.json().get("error") or r.reason
            except ValueError:
                msg = r.reason
            r.close()
            raise SourceError(r.status_code, f"{self.name}: {msg}")
        return r

    def summary(self):
        return self._get("/api/summary").json()

    def processes(self):
        return self._get("/api/processes").json()

    def harvester(self):
        return self._get("/api/harvester").json()

    def queues(self):
        return self._get("/api/queues").json()

    def logs(self):
        return self._get("/api/logs").json()

    def logversions(self, dirkey, name):
        return self._get(f"/api/logs/{quote(dirkey)}/{quote(name)}/versions").json()

    def logfile(self, dirkey, name, args):
        path = f"/api/logs/{quote(dirkey)}/{quote(name)}"
        if args.get("download"):
            return self._stream(path, True)
        return self._get(path, args).json()

    def jobs(self, args):
        return self._get("/api/jobs", args).json()

    def job(self, jobid):
        return self._get(f"/api/jobs/{jobid}").json()

    def files(self, jobid):
        return self._get(f"/api/jobs/{jobid}/files").json()

    def actlog(self, jobid):
        return self._get(f"/api/jobs/{jobid}/actlog").json()

    def pandajob(self, pjid):
        return self._get(f"/api/pandajobs/{pjid}").json()

    def file(self, jobid, path, download):
        return self._stream(f"/api/jobs/{jobid}/files/{quote(path)}", download)

    def joblogfile(self, pjid, name, download):
        return self._stream(f"/api/pandajobs/{pjid}/joblog/{quote(name)}", download)

    def session(self, jobid, path):
        return self._get(f"/api/jobs/{jobid}/session", {"path": path}, timeout=SESSION_PEER_TIMEOUT).json()

    def sessionfile(self, jobid, path, part, download):
        return self._stream(f"/api/jobs/{jobid}/session/{quote(path)}", download,
                            {"part": part} if part else None, timeout=SESSION_PEER_TIMEOUT)

    def _stream(self, path, download, params=None, timeout=PEER_TIMEOUT):
        """Pass a file response from the peer through to the client."""
        params = {**(params or {}), **({"download": 1} if download else {})}
        r = self._get(path, params, stream=True, timeout=timeout)
        headers = {k: r.headers[k] for k in ("Content-Type", "Content-Disposition",
                                              "Content-Length", "Last-Modified", "Cache-Control",
                                              "X-File-Size", "X-Range-Start")
                   if k in r.headers}
        resp = Response(r.raw.stream(1 << 16, decode_content=False), headers=headers,
                        direct_passthrough=True)
        resp.call_on_close(r.close)
        return resp


def parsePeers():
    """[(name, url)] from ACTWEB_PEERS."""
    peers = []
    for entry in os.environ.get("ACTWEB_PEERS", "").replace(",", " ").split():
        name, sep, url = entry.partition("=")
        if not sep or "://" in name:
            name, url = "", entry
        host = urlparse(url).hostname
        if not host:
            raise RuntimeError(f"invalid ACTWEB_PEERS entry {entry}")
        peers.append((name or host.split(".")[0], url))
    return peers


def addresses(host):
    try:
        return {ai[4][0] for ai in socket.getaddrinfo(host, None)}
    except socket.gaierror:
        return set()


def isThisHost(url):
    """True if url points to this host (by name or address)."""
    host = (urlparse(url).hostname or "").lower()
    names = {socket.gethostname().lower(), socket.getfqdn().lower(), "localhost"}
    if host in names or host in {n.split(".")[0] for n in names}:
        return True
    own = {"127.0.0.1", "::1"} | addresses(socket.gethostname()) | addresses(socket.getfqdn())
    return bool(addresses(host) & own)


def makeSources():
    sources, local = {}, None
    if os.environ.get("ACTWEB_LOCAL", "1") != "0":
        import actmon  # needs the aCT package, so only imported when serving local data
        local = actmon.LocalSource(os.environ.get("ACTWEB_NAME") or socket.gethostname().split(".")[0])
        sources[local.name] = local
    for name, url in parsePeers():
        # the same ACTWEB_PEERS can list all hosts: skip this host itself when serving its data
        # (an aggregator without local data keeps it: it may be another actweb on this host)
        if local and (name == local.name or isThisHost(url)):
            app.logger.info("ACTWEB_PEERS: skipping %s (%s), this host", name, url)
            continue
        if name in sources:
            raise RuntimeError(f"duplicate actweb host name {name}")
        sources[name] = PeerSource(name, url)
    if not sources:
        raise RuntimeError("no data sources: set ACTWEB_PEERS or ACTWEB_LOCAL=1")
    return sources


SOURCES = makeSources()
LOCAL = next((s for s in SOURCES.values() if s.url is None), None)


def isLocalRequest():
    return request.args.get("local") not in (None, "", "0")


def targetSource():
    """Source for a single-job request: the "host" argument, or the only/local source."""
    if isLocalRequest():
        if LOCAL is None:
            abort(404, "no local aCT on this host")
        return LOCAL
    host = request.args.get("host")
    if host:
        if host not in SOURCES:
            abort(404, f"unknown host {host}")
        return SOURCES[host]
    if len(SOURCES) == 1:
        return next(iter(SOURCES.values()))
    if LOCAL is not None:
        return LOCAL
    abort(400, "host argument required")


def gather(fn, sources):
    """Run fn(source) for all sources in parallel; returns [(source, result, error)]."""
    def call(src):
        try:
            return src, fn(src), None
        except SourceError as e:
            return src, None, str(e)
        except Exception as e:  # local DB errors etc.: report, don't fail the whole page
            app.logger.error("source %s failed: %r", src.name, e)
            return src, None, f"{src.name}: {getattr(e, 'description', None) or e}"
    if len(sources) == 1:
        return [call(sources[0])]
    with ThreadPoolExecutor(max_workers=len(sources)) as ex:
        return list(ex.map(call, sources))


def forwardArgs(**override):
    args = {k: v for k, v in request.args.items() if k not in ("host", "local")}
    args.update(override)
    return args


def mergeList(into, values):
    """Append values not yet in into, keeping order."""
    for v in values:
        if v not in into:
            into.append(v)


# ---------- routes ----------

@app.route("/")
def index():
    return send_from_directory(app.static_folder, "index.html")


@app.route("/api/whoami")
def whoami():
    """Client certificate subject DN, from the X-Client-DN header set by the TLS-terminating proxy
    (HAProxy/Apache, which overwrite any value sent by the client); null without a proxy."""
    dn = request.headers.get("X-Client-DN", "").strip()
    try:
        dn = dn.encode("latin-1").decode("utf-8")  # HTTP headers are decoded as latin-1
    except UnicodeError:
        pass
    return jsonify({"dn": dn or None})


@app.route("/api/hosts")
def hosts():
    return jsonify([{"name": s.name, "url": s.url, "local": s.url is None} for s in SOURCES.values()])


@app.route("/api/summary")
def summary():
    if isLocalRequest():
        return jsonify(targetSource().summary())
    lists = {k: [] for k in ("arcstates", "states", "actpandastates", "pandastates")}
    rows, hostinfo, queuestatus = [], [], {}
    for src, res, err in gather(lambda s: s.summary(), list(SOURCES.values())):
        hostinfo.append({"name": src.name, "ok": err is None, "error": err,
                         "time": res and res.get("time")})
        if err:
            continue
        rows += [{**r, "host": src.name} for r in res["rows"]]
        for k, v in lists.items():
            mergeList(v, res.get(k) or [])
        # CRIC queue status: the same on all aCT instances, first answer wins
        for site, status in (res.get("queuestatus") or {}).items():
            queuestatus.setdefault(site, status)
    now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    return jsonify({"time": now, "rows": rows, "hosts": hostinfo, "queuestatus": queuestatus,
                    **{k: v for k, v in lists.items() if v}})


@app.route("/api/processes")
def processes():
    """Running aCT processes of all hosts."""
    if isLocalRequest():
        return jsonify(targetSource().processes())
    procs, hostinfo = [], []
    for src, res, err in gather(lambda s: s.processes(), list(SOURCES.values())):
        hostinfo.append({"name": src.name, "ok": err is None, "error": err,
                         "main": bool(res and res.get("main")), "time": res and res.get("time")})
        if not err:
            procs += [{**p, "host": src.name} for p in res["processes"]]
    now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    return jsonify({"time": now, "hosts": hostinfo, "processes": procs})


@app.route("/api/harvester")
def harvester():
    """Harvester job and worker counts of all hosts."""
    if isLocalRequest():
        return jsonify(targetSource().harvester())
    lists = {k: [] for k in ("jobstates", "workerstates")}
    jobs, workers, hostinfo = [], [], []
    for src, res, err in gather(lambda s: s.harvester(), list(SOURCES.values())):
        hostinfo.append({"name": src.name, "ok": err is None, "error": err,
                         "available": bool(res and res.get("available")), "time": res and res.get("time")})
        if err:
            continue
        jobs += [{**r, "host": src.name} for r in res["jobs"]]
        workers += [{**r, "host": src.name} for r in res["workers"]]
        for k, v in lists.items():
            mergeList(v, res.get(k) or [])
    now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    return jsonify({"time": now, "hosts": hostinfo, "jobs": jobs, "workers": workers, **lists})


@app.route("/api/queues")
def queues():
    """PanDA queues (CRIC status, harvester queue state, active jobs/workers) of all hosts."""
    if isLocalRequest():
        return jsonify(targetSource().queues())
    rows, hostinfo = [], []
    for src, res, err in gather(lambda s: s.queues(), list(SOURCES.values())):
        hostinfo.append({"name": src.name, "ok": err is None, "error": err,
                         "available": bool(res and res.get("available")), "time": res and res.get("time"),
                         "crictime": res and res.get("crictime"), "cricfile": res and res.get("cricfile")})
        if not err:
            rows += [{**q, "host": src.name} for q in res["queues"]]
    now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    return jsonify({"time": now, "hosts": hostinfo, "queues": rows})


@app.route("/api/logs")
def logs():
    """Log files (aCT, harvester) of all hosts."""
    if isLocalRequest():
        return jsonify(targetSource().logs())
    files, hostinfo = [], []
    for src, res, err in gather(lambda s: s.logs(), list(SOURCES.values())):
        hostinfo.append({"name": src.name, "ok": err is None, "error": err,
                         "dirs": res and res.get("dirs"), "time": res and res.get("time")})
        if not err:
            files += [{**f, "host": src.name} for f in res["files"]]
    now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    return jsonify({"time": now, "hosts": hostinfo, "files": files})


@app.route("/api/logs/<dirkey>/<name>")
def logFile(dirkey, name):
    """Tail of a log file (lines, grep), or the whole file with download=1."""
    return single(lambda s: s.logfile(dirkey, name, forwardArgs()))


@app.route("/api/logs/<dirkey>/<name>/versions")
def logVersions(dirkey, name):
    return single(lambda s: s.logversions(dirkey, name))


def sortKey(sort):
    """Python equivalent of the MySQL ordering: NULLs lowest, strings case-insensitive."""
    def key(row):
        v = row.get(sort)
        if v is None:
            return (False, 0)
        return (True, v.casefold() if isinstance(v, str) else v)
    return key


@app.route("/api/jobs")
def jobs():
    if isLocalRequest():
        return jsonify(targetSource().jobs(request.args))
    # host: one or more comma separated host names, all hosts when empty
    names = {h for h in (request.args.get("host") or "").split(",") if h}
    unknown = names - SOURCES.keys()
    if unknown:
        abort(404, f"unknown host {', '.join(sorted(unknown))}")
    sources = [s for name, s in SOURCES.items() if not names or name in names]

    if len(sources) == 1:
        src = sources[0]
        try:
            res = src.jobs(forwardArgs())
        except SourceError as e:
            abort(e.code, str(e))
        res["jobs"] = [{**j, "host": src.name} for j in res["jobs"]]
        res["errors"] = []
        return jsonify(res)

    # several hosts: fetch the first offset+limit jobs of each and merge-sort them
    try:
        limit = max(int(request.args.get("limit", 100)), 1)
        offset = max(int(request.args.get("offset", 0)), 0)
    except ValueError:
        abort(400, "invalid limit/offset")
    if offset + limit > MAX_DEPTH:
        abort(400, f"cannot page beyond {MAX_DEPTH} jobs across all hosts: filter by host or narrow the search")
    sub = forwardArgs(offset=0, limit=offset + limit)
    total, merged, errors = 0, [], []
    for src, res, err in gather(lambda s: s.jobs(sub), sources):
        if err:
            errors.append(err)
            continue
        total += res["total"]
        merged += [{**j, "host": src.name} for j in res["jobs"]]
    sort = request.args.get("sort") or "id"
    # tie-break as in SQL: id DESC, pjid DESC; PanDA jobs without an ARC job have id None (lowest)
    merged.sort(key=lambda j: (j["id"] is not None, j["id"] or 0, j.get("pjid") or 0), reverse=True)
    merged.sort(key=sortKey(sort), reverse=request.args.get("order") != "asc")
    return jsonify({"total": total, "offset": offset, "limit": limit,
                    "jobs": merged[offset:offset + limit], "errors": errors})


def single(fn):
    """Call fn(source) on the request's target source, mapping peer errors to HTTP errors."""
    src = targetSource()
    try:
        res = fn(src)
    except SourceError as e:
        abort(e.code, str(e))
    if isinstance(res, dict):
        res = jsonify({**res, "host": src.name})
    return res


@app.route("/api/jobs/<int:jobid>")
def job(jobid):
    return single(lambda s: s.job(jobid))


@app.route("/api/jobs/<int:jobid>/files")
def jobFiles(jobid):
    return single(lambda s: s.files(jobid))


@app.route("/api/jobs/<int:jobid>/files/<path:path>")
def jobFile(jobid, path):
    return single(lambda s: s.file(jobid, path, bool(request.args.get("download"))))


@app.route("/api/jobs/<int:jobid>/session")
def jobSession(jobid):
    """Listing of the job's session directory on the CE (path: subdirectory)."""
    return single(lambda s: s.session(jobid, request.args.get("path", "")))


@app.route("/api/jobs/<int:jobid>/session/<path:path>")
def jobSessionFile(jobid, path):
    """File from the job's session directory on the CE, at most ACTWEB_SESSION_MAX bytes
    (part=head: the beginning of a bigger file instead of its end)."""
    return single(lambda s: s.sessionfile(jobid, path, request.args.get("part"),
                                          bool(request.args.get("download"))))


@app.route("/api/jobs/<int:jobid>/actlog")
def jobActLog(jobid):
    return single(lambda s: s.actlog(jobid))


@app.route("/api/pandajobs/<int:pjid>")
def pandaJob(pjid):
    """PanDA job by pandajobs.id: for PanDA jobs that have no ARC job."""
    return single(lambda s: s.pandajob(pjid))


@app.route("/api/pandajobs/<int:pjid>/joblog/<name>")
def pandaJobLog(pjid, name):
    """Job log file (<pandaid>.out/.log/.jdl) that aCT keeps for a PanDA job."""
    return single(lambda s: s.joblogfile(pjid, name, bool(request.args.get("download"))))


@app.errorhandler(HTTPException)
def handleError(e):
    return jsonify({"error": e.description}), e.code


@app.errorhandler(500)
def handleServerError(e):
    orig = getattr(e, "original_exception", None)
    app.logger.error("internal error: %r", orig or e)
    return jsonify({"error": "internal server error"}), 500


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=8443)
