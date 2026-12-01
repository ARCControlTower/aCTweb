# aCTweb

A read-only web monitor for [ARC Control Tower](https://github.com/ARCControlTower/aCT) (aCT).
It shows the jobs in the aCT database, the aCT daemons, logs and, on ATLAS (PanDA) instances,
PanDA and harvester state. One instance can aggregate several aCT hosts into a single view.

It never writes to the aCT database and has no login of its own: access control is done by
the TLS-terminating proxy in front of it (HAProxy or Apache, with grid client certificates).

## Features

- **Summary**: jobs by aCT state (`arcstate`) and ARC job state (`State`), per ARC-CE, per owner
  (certificate DN) and per aCT host, with running cores. Every count links to the matching jobs.
- **Jobs**: filterable, sortable job list (state, CE, owner, PanDA status, site, free text).
- **Job view**: all job fields, the output directory fetched by aCT, the aCT log lines of the job
  and, for running jobs, the live session directory on the CE (read with the job's proxy).
- **Processes**: the aCT daemons running on each host.
- **Logs**: aCT and harvester log files, including rotated and compressed versions.
- **PanDA only** (shown when the `pandajobs` table exists):
  PanDA status per site, PanDA job pages and pilot logs, and the **Harvester** and **Queues** tabs
  (harvester jobs and workers, CRIC queue status).
- Themes (light, dark, solarized, high contrast, BigPanDA), stacked or grid layout, compact mode.
- The certificate DN the user authenticated with is shown in the page header.

## Layout

| File | Purpose |
|---|---|
| `actweb.py` | Flask app: HTTP API, aggregation over peers, access check |
| `actmon.py` | Local data source: aCT DB, job dirs, logs, CE session dirs (needs the aCT package) |
| `static/index.html` | The whole UI (single page, no build step) |
| `run.sh` | Start gunicorn by hand |
| `actweb.service`, `actweb.sysconfig` | systemd unit and its per-host settings |
| `haproxy/` | HAProxy config, client DN allow list and the Lua DN matcher |
| `apache/` | Apache equivalents: single host, and a remote front end for an aggregator |
| `atlas-arcct.conf` | Example: actweb added to an existing PanDA front-end vhost |

## Requirements

- The aCT virtualenv (the `act` package and its config), with `flask`, `requests`,
  `sqlalchemy` and `gunicorn` installed in it.
- `pyarcrest` (an aCT dependency) to browse CE session directories.
- Read access to the aCT database, tmp/job dirs and logs: run it as the aCT user.

The aCT config is found the same way aCT finds it (`$VIRTUAL_ENV/etc/act/aCTConfigARC.yaml`,
or `ACTCONFIGARC`). Harvester is optional and found through `HARVESTER_CONFIG`, `PANDA_HOME`
or `<venv>/etc/panda/panda_harvester.cfg`.

## Configuration

All settings are environment variables (in `/etc/sysconfig/actweb` for the systemd unit).

| Variable | Default | Meaning |
|---|---|---|
| `ACTWEB_NAME` | short host name | Name of this host in the UI |
| `ACTWEB_LOCAL` | `1` | Serve this host's aCT data; `0` for a pure aggregator (no aCT needed) |
| `ACTWEB_PEERS` | | Other actweb hosts to aggregate, `[name=]https://host:port`, space or comma separated. May list this host itself, so all hosts can share one list |
| `ACTWEB_PEER_CA` | `/etc/grid-security/certificates` | CAs used to verify peers |
| `ACTWEB_ALLOWED_HOSTS` | | Hosts allowed to connect besides localhost (the proxy, the aggregator). Unset means no restriction: only use that when bound to `127.0.0.1` |
| `ACTWEB_SESSION_MAX` | 10 MB | Largest CE session file transferred; larger files are shown in part and cannot be downloaded |

Server settings, used by `run.sh` and `actweb.service`:

| Variable | Default | Meaning |
|---|---|---|
| `BIND` | `0.0.0.0:8443` | gunicorn listen address |
| `SSL_ARGS` (service) / `ACTWEB_SSL`, `SSL_CERT`, `SSL_KEY` (`run.sh`) | host certificate | gunicorn TLS. Turn TLS off (`SSL_ARGS=` / `ACTWEB_SSL=0`) only when bound to `127.0.0.1` behind a local proxy |
| `LOGDIR`, `PIDFILE` | | Access/error logs and gunicorn pid file |
| `VIRTUAL_ENV` (service) / `ACT_VENV` (`run.sh`) | | aCT virtualenv |

`hostkey.pem` is readable by root only. To serve TLS from gunicorn, install a copy for the aCT
user and redo it when the host certificate is renewed:

```sh
install -o <act user> -m 0400 /etc/grid-security/hostkey.pem /etc/grid-security/hostkey-actuser.pem
```

## Deployment

### Single host behind HAProxy

HAProxy terminates TLS on :443 and checks the client certificate; actweb listens on loopback,
plain http.

1. Install and start the service (adapt user, paths and mount in the unit to the host):

   ```sh
   cp actweb.service /etc/systemd/system/
   cp actweb.sysconfig /etc/sysconfig/actweb   # set BIND=127.0.0.1:<port> and SSL_ARGS=
   systemctl daemon-reload
   systemctl enable --now actweb
   ```

2. Merge `haproxy/haproxy.cfg` into the existing config: the `lua-load` line in `global`, the
   `/actweb` redirect and `use_backend` rules in the frontends, and `backend actweb` (point its
   `server` line at the port from step 1). Client certificates are requested at the handshake but
   optional, so other services on the same frontend are not affected.
3. Copy `haproxy/actweb_dn.lua` and `haproxy/actweb-dns.txt` to `/etc/haproxy/`, list the
   allowed DNs, then `haproxy -c -f /etc/haproxy/haproxy.cfg && systemctl reload haproxy`.

### Apache instead of HAProxy

`apache/actweb.conf` is the same setup for Apache (`mod_ssl`, `mod_proxy`), with the DN allow list
in `apache/actweb-dns.conf`. Install notes are at the top of each file.

### Several aCT hosts

Run actweb on every aCT host (`BIND=0.0.0.0:8443`, TLS on, `ACTWEB_ALLOWED_HOSTS=<aggregator>`)
and one aggregator with `ACTWEB_PEERS` listing all of them. The aggregator queries each peer for
its own data only and merges the results; per-job requests go to the host the job belongs to.
Put the aggregator behind a proxy with certificate checks, on the same host or remote
(`apache/actweb-frontend.conf`, or `atlas-arcct.conf` for an existing PanDA vhost).
See `actweb.sysconfig` for an example.

## Access control

- The proxy requires a client certificate from a CA in `/etc/grid-security/certificates` whose
  subject DN matches a pattern in the allow list (`*` matches any characters, `?` one).
  Reload the proxy after editing the list.
- The proxy passes the verified DN to the app in the `X-Client-DN` header (replacing any value the
  client sent); it is only displayed, not used for access decisions.
- actweb itself only accepts connections from localhost and `ACTWEB_ALLOWED_HOSTS`.
- Certificate revocation lists are not checked by the HAProxy setup.

## Operation

```sh
systemctl reload actweb     # pick up code changes: new workers start, then the old ones stop
journalctl -u actweb        # start-up errors
tail -f $LOGDIR/actweb-error.log
```

Without systemd, `run.sh` starts gunicorn as a daemon with the same settings
(see the comments at its top); stop it with `kill $(cat <pid file>)`.

## API

The UI uses a JSON API under `api/`, for example `api/summary`, `api/jobs`, `api/jobs/<id>`,
`api/processes`, `api/logs`, `api/harvester`, `api/queues` and `api/whoami`. With several hosts,
`?host=<name>` selects one host and `?local=1` returns only this host's data (used between peers).
