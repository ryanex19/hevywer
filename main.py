import os
import json
import time
import datetime
import requests
import schedule
import pytz
import psycopg2
from psycopg2.extras import RealDictCursor

GAMMA_API_URL = "https://gamma-api.polymarket.com/events"
DATABASE_URL = os.environ.get("DATABASE_URL")
PORTFOLIO_FILE = "paper_portfolio.json"

# --- DATABASE / STORAGE SETUP ---

def get_db_connection():
    if DATABASE_URL:
        return psycopg2.connect(DATABASE_URL, cursor_factory=RealDictCursor)
    return None

def init_db():
    conn = get_db_connection()
    if conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS active_positions (
                    token_id TEXT PRIMARY KEY,
                    market_id TEXT,
                    question TEXT,
                    outcome_label TEXT,
                    entry_price REAL,
                    shares INTEGER,
                    cost REAL,
                    timestamp TEXT
                );
                CREATE TABLE IF NOT EXISTS closed_positions (
                    id SERIAL PRIMARY KEY,
                    token_id TEXT,
                    market_id TEXT,
                    question TEXT,
                    outcome_label TEXT,
                    entry_price REAL,
                    shares INTEGER,
                    cost REAL,
                    payout REAL,
                    pnl REAL,
                    won BOOLEAN,
                    timestamp TEXT
                );
            """)
            conn.commit()
        conn.close()
    elif not os.path.exists(PORTFOLIO_FILE):
        with open(PORTFOLIO_FILE, "w") as f:
            json.dump({
                "active_positions": [],
                "closed_positions": [],
                "cumulative_pnl": 0.0,
                "total_trades": 0,
                "winning_trades": 0
            }, f, indent=2)

def load_portfolio():
    conn = get_db_connection()
    if conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM active_positions")
            active = [dict(row) for row in cur.fetchall()]
            
            cur.execute("SELECT * FROM closed_positions")
            closed = [dict(row) for row in cur.fetchall()]
            
            pnl = sum(c["pnl"] for c in closed)
            total = len(closed)
            wins = sum(1 for c in closed if c["won"])
            
        conn.close()
        return {
            "active_positions": active,
            "closed_positions": closed,
            "cumulative_pnl": pnl,
            "total_trades": total,
            "winning_trades": wins
        }
    else:
        with open(PORTFOLIO_FILE, "r") as f:
            return json.load(f)

def save_position_db(pos):
    conn = get_db_connection()
    if conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO active_positions (token_id, market_id, question, outcome_label, entry_price, shares, cost, timestamp)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (token_id) DO NOTHING
            """, (pos["token_id"], pos["market_id"], pos["question"], pos["outcome_label"], pos["entry_price"], pos["shares"], pos["cost"], pos["timestamp"]))
            conn.commit()
        conn.close()

def settle_position_db(pos, payout, pnl, won):
    conn = get_db_connection()
    if conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM active_positions WHERE token_id = %s", (pos["token_id"],))
            cur.execute("""
                INSERT INTO closed_positions (token_id, market_id, question, outcome_label, entry_price, shares, cost, payout, pnl, won, timestamp)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (pos["token_id"], pos["market_id"], pos["question"], pos["outcome_label"], pos["entry_price"], pos["shares"], pos["cost"], payout, pnl, won, pos["timestamp"]))
            conn.commit()
        conn.close()

def save_json(data):
    if not DATABASE_URL:
        with open(PORTFOLIO_FILE, "w") as f:
            json.dump(data, f, indent=2)

# --- BOT LOGIC ---

def fetch_top_weather_markets(limit=100):
    params = {
        "tag_slug": "weather",
        "closed": "false",
        "limit": limit,
        "order": "volume",
        "ascending": "false"
    }
    try:
        res = requests.get(GAMMA_API_URL, params=params, timeout=10)
        res.raise_for_status()
        return res.json()
    except Exception as e:
        print(f"[ERROR] Failed to fetch weather markets: {e}", flush=True)
        return []

def scan_and_execute_trades():
    print(f"\n--- Running Daily Weather Market Scan at 1:00 PM Polymarket Time ---", flush=True)
    portfolio = load_portfolio()
    events = fetch_top_weather_markets(limit=100)
    new_trades = 0

    for event in events:
        for market in event.get("markets", []):
            market_id = market.get("id")
            question = market.get("question")
            
            clob_token_ids = json.loads(market.get("clobTokenIds", "[]")) if isinstance(market.get("clobTokenIds"), str) else market.get("clobTokenIds", [])
            outcome_prices = json.loads(market.get("outcomePrices", "[]")) if isinstance(market.get("outcomePrices"), str) else market.get("outcomePrices", [])
            outcomes = json.loads(market.get("outcomes", "[]")) if isinstance(market.get("outcomes"), str) else market.get("outcomes", [])
            
            if not clob_token_ids or not outcome_prices:
                continue

            candidates = []
            for idx, price_str in enumerate(outcome_prices):
                try:
                    price = float(price_str)
                    label = outcomes[idx] if idx < len(outcomes) else f"Outcome #{idx}"
                    token_id = clob_token_ids[idx] if idx < len(clob_token_ids) else None
                    if token_id:
                        candidates.append({"token_id": token_id, "label": label, "price": price})
                except (ValueError, IndexError):
                    continue

            # Sort by highest bid price (highest probability outcome)
            candidates.sort(key=lambda x: x["price"], reverse=True)
            top_3 = candidates[:3]

            for item in top_3:
                already_active = any(pos["token_id"] == item["token_id"] for pos in portfolio["active_positions"])
                if already_active:
                    continue

                cost = round(item["price"] * 10, 4)
                position = {
                    "market_id": market_id,
                    "question": question,
                    "token_id": item["token_id"],
                    "outcome_label": item["label"],
                    "entry_price": item["price"],
                    "shares": 10,
                    "cost": cost,
                    "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat()
                }

                if DATABASE_URL:
                    save_position_db(position)
                else:
                    portfolio["active_positions"].append(position)
                
                new_trades += 1
                print(f"[BUY] 10 shares of '{item['label']}' @ ${item['price']:.2f} (Cost: ${cost:.2f}) | Market: {question[:45]}...", flush=True)

    if not DATABASE_URL:
        save_json(portfolio)
    print(f"--> Scan complete. Executed {new_trades} new paper orders.", flush=True)

def check_market_resolutions():
    portfolio = load_portfolio()
    active = portfolio["active_positions"]
    if not active:
        return

    print("\n--- Checking for Resolved Markets ---", flush=True)
    still_active = []

    for pos in active:
        url = f"https://gamma-api.polymarket.com/markets/{pos['market_id']}"
        try:
            res = requests.get(url, timeout=10).json()
            if res.get("closed", False):
                winning_idx = res.get("winningOutcomeIndex")
                clob_tokens = json.loads(res.get("clobTokenIds", "[]")) if isinstance(res.get("clobTokenIds"), str) else res.get("clobTokenIds", [])
                
                is_win = False
                if winning_idx is not None and winning_idx < len(clob_tokens):
                    is_win = (clob_tokens[winning_idx] == pos["token_id"])

                payout = (pos["shares"] * 1.0) if is_win else 0.0
                pnl = round(payout - pos["cost"], 4)

                if DATABASE_URL:
                    settle_position_db(pos, payout, pnl, is_win)
                else:
                    portfolio["cumulative_pnl"] += pnl
                    portfolio["total_trades"] += 1
                    if is_win:
                        portfolio["winning_trades"] += 1
                    portfolio["closed_positions"].append({**pos, "payout": payout, "pnl": pnl, "won": is_win})

                status = "WIN" if is_win else "LOSS"
                print(f"[{status}] Settled '{pos['outcome_label']}' | Cost: ${pos['cost']:.2f} | Payout: ${payout:.2f} | PnL: ${pnl:+.2f}", flush=True)
            else:
                still_active.append(pos)
        except Exception as e:
            still_active.append(pos)
            print(f"[WARN] Error checking status for {pos['market_id']}: {e}", flush=True)

    if not DATABASE_URL:
        portfolio["active_positions"] = still_active
        save_json(portfolio)

def print_daily_summary():
    check_market_resolutions()
    portfolio = load_portfolio()
    total = portfolio["total_trades"]
    wins = portfolio["winning_trades"]
    win_pct = (wins / total * 100) if total > 0 else 0.0

    print("\n" + "="*45, flush=True)
    print("        DAILY PERFORMANCE METRICS          ", flush=True)
    print("="*45, flush=True)
    print(f" Active Positions (Pending Settlement): {len(portfolio['active_positions'])}", flush=True)
    print(f" Total Resolved Trades               : {total}", flush=True)
    print(f" Winning Trades                      : {wins}", flush=True)
    print(f" Overall Win Percentage               : {win_pct:.2f}%", flush=True)
    print(f" Total Cumulative PnL                 : ${portfolio['cumulative_pnl']:+.2f} USDC", flush=True)
    print("="*45 + "\n", flush=True)

def scheduled_job():
    scan_and_execute_trades()
    print_daily_summary()

if __name__ == "__main__":
    init_db()
    print("Polymarket Weather Paperbot initialized on Railway.", flush=True)

    # Convert 1:00 PM US/Eastern (Polymarket time) to UTC for scheduling
    eastern = pytz.timezone("US/Eastern")
    now_eastern = datetime.datetime.now(eastern)
    target_time_est = "13:00"
    
    # Schedule job in Eastern timezone
    schedule.every().day.at(target_time_est, "US/Eastern").do(scheduled_job)
    print(f"Bot scheduled to run daily at 13:00 EST. Current time EST: {now_eastern.strftime('%H:%M:%S')}", flush=True)
    
    # Run resolution check on boot
    print_daily_summary()

    while True:
        schedule.run_pending()
        time.sleep(30)