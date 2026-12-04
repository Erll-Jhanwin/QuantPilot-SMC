import sqlite3, json
from pathlib import Path
from datetime import datetime, timezone
from .config import settings

DB_PATH = settings.database_url.replace('sqlite:///','')
Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True) if str(Path(DB_PATH).parent) not in ('','.') else None

def conn():
    c=sqlite3.connect(DB_PATH); c.row_factory=sqlite3.Row; return c

def init_db():
    with conn() as c:
        c.execute('''CREATE TABLE IF NOT EXISTS trades (id INTEGER PRIMARY KEY, symbol TEXT, side TEXT, entry REAL, exit REAL, quantity REAL, stop_loss REAL, take_profit REAL, opened_at TEXT, closed_at TEXT, gross_pnl REAL, entry_fee REAL, exit_fee REAL, net_pnl REAL, reason TEXT, risk_amount REAL, expected_profit REAL, expected_loss REAL, duration_seconds REAL, entry_signal TEXT, exit_price REAL)''')
        c.execute('''CREATE TABLE IF NOT EXISTS equity_snapshots (id INTEGER PRIMARY KEY AUTOINCREMENT, created_at TEXT, balance REAL, equity REAL, unrealized_pnl REAL)''')
        c.execute('''CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)''')
        c.execute('''CREATE TABLE IF NOT EXISTS open_positions (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)''')

def save_trade(t):
    keys=['id','symbol','side','entry','exit','quantity','stop_loss','take_profit','opened_at','closed_at','gross_pnl','entry_fee','exit_fee','net_pnl','reason','risk_amount','expected_profit','expected_loss','duration_seconds','entry_signal','exit_price']
    with conn() as c:
        c.execute(f"INSERT OR REPLACE INTO trades ({','.join(keys)}) VALUES ({','.join('?' for _ in keys)})",[t.get(k) for k in keys])

def get_trades(limit=500):
    with conn() as c: return [dict(r) for r in c.execute('SELECT * FROM trades ORDER BY closed_at DESC LIMIT ?', (limit,)).fetchall()]

def save_equity(balance,equity,unrealized):
    with conn() as c: c.execute('INSERT INTO equity_snapshots(created_at,balance,equity,unrealized_pnl) VALUES(?,?,?,?)',(datetime.now(timezone.utc).isoformat(),balance,equity,unrealized))

def get_equity(limit=500):
    with conn() as c: return [dict(r) for r in c.execute('SELECT * FROM equity_snapshots ORDER BY id DESC LIMIT ?', (limit,)).fetchall()][::-1]

def get_setting(key,default):
    with conn() as c:
        r=c.execute('SELECT value FROM settings WHERE key=?',(key,)).fetchone()
        return json.loads(r['value']) if r else default

def set_setting(key,value):
    with conn() as c: c.execute('INSERT OR REPLACE INTO settings(key,value) VALUES(?,?)',(key,json.dumps(value)))


def save_account(balance, realized_today, day):
    set_setting('account_state', {'balance': balance, 'realized_today': realized_today, 'day': day.isoformat()})

def load_account(default_balance):
    return get_setting('account_state', {'balance': default_balance, 'realized_today': 0.0, 'day': None})

def save_positions(positions):
    with conn() as c:
        c.execute('DELETE FROM open_positions')
        c.executemany('INSERT INTO open_positions(id,payload) VALUES(?,?)', [(p['id'], json.dumps(p)) for p in positions])

def load_positions():
    with conn() as c: return [json.loads(r['payload']) for r in c.execute('SELECT payload FROM open_positions ORDER BY id').fetchall()]


def max_trade_id():
    with conn() as c:
        row=c.execute('SELECT COALESCE(MAX(id),0) AS max_id FROM trades').fetchone()
        return int(row['max_id'] or 0)
