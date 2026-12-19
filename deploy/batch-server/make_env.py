#!/usr/bin/env python3
"""Build /etc/finedge/finedge.env from the project's .env (the developer format: `export DATABASE_URL_STOCK_DB=postgresql://user:pw@host:port/db?sslmode=require`,
`export FINEDGE_API_KEY=...`). Explicit FINEDGE_* keys in .env win over values derived from the URL. Never prints secret values.
Usage: make_env.py <path/to/.env> <output path> <bcrypt hash for the admin user>"""
import sys, re, os, shlex
from urllib.parse import urlparse, unquote, parse_qs
src, out, admin_hash = sys.argv[1], sys.argv[2], sys.argv[3]
vals = {}
for line in open(src):
    line = line.strip()
    if not line or line.startswith('#'): continue
    line = re.sub(r'^export\s+', '', line)
    if '=' not in line: continue
    k, v = line.split('=', 1)
    v = v.strip()
    if len(v) >= 2 and v[0] == v[-1] and v[0] in "'\"": v = v[1:-1]
    vals[k.strip()] = v
cfg = {
    'FINEDGE_ENVIRONMENT': 'production', 'FINEDGE_API_BASE_URL': 'https://data.finedgeapi.com',
    'FINEDGE_API_RATE_LIMIT_PER_MINUTE': '300', 'FINEDGE_API_RATE_LIMIT_HEADROOM': '0.5',
    'FINEDGE_DB_SCHEMA': 'public', 'FINEDGE_FLYWAY_ENABLED': 'false', 'FINEDGE_SCHEDULER_ENABLED': 'true',
    'FINEDGE_DEFAULT_TIMEZONE': 'Asia/Kolkata',
    'FINEDGE_ENABLED_DATASETS': 'ANNOUNCEMENTS_ALL',   # this batch server runs only all-company corporate announcements
    'SERVER_ADDRESS': '127.0.0.1', 'SERVER_PORT': '8080',   # management API reachable only from the server itself
    'FINEDGE_SYNC_ANNOUNCEMENTS': 'true',
}
url = vals.get('DATABASE_URL_STOCK_DB') or vals.get('DATABASE_URL')
if url:
    u = urlparse(url)
    cfg.update({'FINEDGE_DB_HOST': u.hostname or '', 'FINEDGE_DB_PORT': str(u.port or 5432), 'FINEDGE_DB_NAME': u.path.lstrip('/'),
                'FINEDGE_DB_USER': unquote(u.username or ''), 'FINEDGE_DB_PASSWORD': unquote(u.password or ''),
                'FINEDGE_DB_SSLMODE': parse_qs(u.query).get('sslmode', ['require'])[0]})
for k, v in vals.items():                      # explicit FINEDGE_* settings in .env take precedence
    if k.startswith('FINEDGE_') or k in ('SERVER_ADDRESS', 'SERVER_PORT'): cfg[k] = v
cfg.update({'FINEDGE_SECURITY_USERS_0_USERNAME': 'admin', 'FINEDGE_SECURITY_USERS_0_PASSWORDHASH': admin_hash, 'FINEDGE_SECURITY_USERS_0_ROLES': 'ADMIN'})
for must in ('SERVER_ADDRESS', 'FINEDGE_ENABLED_DATASETS'):   # guard against this file silently losing a setting again
    assert must in cfg, must + ' default missing from make_env.py'
missing = [k for k in ('FINEDGE_API_KEY', 'FINEDGE_DB_HOST', 'FINEDGE_DB_NAME', 'FINEDGE_DB_USER', 'FINEDGE_DB_PASSWORD') if not cfg.get(k)]
if missing: sys.exit('Missing in ' + src + ': ' + ', '.join(missing) + ' (need FINEDGE_API_KEY and DATABASE_URL_STOCK_DB, or the FINEDGE_DB_* settings)')
def q(v): return "'" + v.replace("'", "'\\''") + "'"   # single-quoted: safe for both systemd EnvironmentFile and shell sourcing
fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
with os.fdopen(fd, 'w') as f:
    f.write('# Generated from ' + os.path.abspath(src) + ' by make_env.py. Edit here; values are single-quoted on purpose.\n')
    for k in sorted(cfg): f.write(f'{k}={q(cfg[k])}\n')
print('Wrote', out, '(mode 600) with', len(cfg), 'settings; DB host', cfg['FINEDGE_DB_HOST'], 'db', cfg['FINEDGE_DB_NAME'])
