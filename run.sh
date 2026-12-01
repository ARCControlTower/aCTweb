#!/bin/bash
# Start the read-only aCT arcjobs viewer.
# gunicorn must come from the aCT virtualenv (the app imports the "act" package):
#   ACT_VENV  virtualenv with aCT, flask, sqlalchemy, gunicorn
#             (default: active $VIRTUAL_ENV, else /srv/act/aCT)
#   BIND      host:port (default 0.0.0.0:8443); '127.0.0.1:8443' when the proxy is local
#   ACTWEB_ALLOWED_HOSTS  hosts allowed to connect besides localhost, e.g. frontend.example.org
#             (set this whenever BIND is not 127.0.0.1 - the app has no other auth)
#   ACTWEB_NAME   name of this host in the UI (default: short host name)
#   ACTWEB_PEERS  other actweb hosts to aggregate, "[name=]https://host:port ...", e.g.
#                 "https://act6.example.org:8443 https://act7.example.org:8443";
#                 each peer must list this host in its ACTWEB_ALLOWED_HOSTS
#   ACTWEB_LOCAL  1 (default) include this host's aCT data, 0 aggregator only
#   ACTWEB_PEER_CA  CAs to verify peers (default /etc/grid-security/certificates)
#   ACTWEB_SSL   1 (default) serves https, 0 plain http
#   SSL_CERT  server certificate (default /etc/grid-security/hostcert.pem)
#   SSL_KEY   its private key (default /etc/grid-security/hostkey.pem); must be readable by the
#             user running gunicorn - hostkey.pem is root-only, so as root install a copy, e.g.
#               install -o actuser -m 0400 /etc/grid-security/hostkey.pem /etc/grid-security/actweb-hostkey.pem
#             and run with SSL_KEY=/etc/grid-security/actweb-hostkey.pem
#             (redo whenever the host certificate is renewed)
#   LOGDIR    directory for access/error logs (default: ./log next to this script)
#   PIDFILE   gunicorn pid file (default: ./gunicorn.pid next to this script)
cd "$(dirname "$0")" || exit 1
ACT_VENV="${ACT_VENV:-${VIRTUAL_ENV:-/srv/act/aCT}}"
GUNICORN="$ACT_VENV/bin/gunicorn"
if [ ! -x "$GUNICORN" ]; then
    echo "no gunicorn in $ACT_VENV: run '$ACT_VENV/bin/pip install gunicorn' or set ACT_VENV" >&2
    exit 1
fi

SSL_ARGS=()
if [ "${ACTWEB_SSL:-1}" != 0 ]; then
    SSL_CERT="${SSL_CERT:-/etc/grid-security/hostcert.pem}"
    SSL_KEY="${SSL_KEY:-/etc/grid-security/hostkey-actuser.pem}"
    for f in "$SSL_CERT" "$SSL_KEY"; do
        if [ ! -r "$f" ]; then
            echo "cannot read $f as $(id -un): set SSL_CERT/SSL_KEY (see top of $0) or ACTWEB_SSL=0" >&2
            exit 1
        fi
    done
    SSL_ARGS=(--certfile "$SSL_CERT" --keyfile "$SSL_KEY")
fi

LOGDIR="${LOGDIR:-$PWD/log}"
mkdir -p "$LOGDIR"
# threads: an aggregated request can wait up to 30 s on a slow peer without blocking the site
exec "$GUNICORN" -w 2 --threads 4 --timeout 60 -b "${BIND:-0.0.0.0:8443}" "${SSL_ARGS[@]}" \
    --pid "${PIDFILE:-$PWD/gunicorn.pid}" --access-logfile "$LOGDIR/actweb-access.log" \
    --error-logfile "$LOGDIR/actweb-error.log" --daemon actweb:app
