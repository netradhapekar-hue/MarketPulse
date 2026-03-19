import requests
from datetime import datetime, timedelta
import clickhouse_connect
import logging
import pandas as pd
from typing import List, Dict
import json

# Logging setup
logging.basicConfig(
    filename='data_collector/logs.log',
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

# ClickHouse connection
client = clickhouse_connect.get_client(
    host='localhost',
    port=8123,
    username='dbuser',
    password='dbpassword'
)

def get_crypto_data():
    """Fetch cryptocurrency data and store in ClickHouse"""
    try:
        # Timestamp Setup 
        current_time = datetime.now().replace(second=0, microsecond=0)

        # Prevent duplicate batch
        existing = client.query(f"""
        SELECT COUNT(*) 
        FROM crypto_db.crypto_prices 
        WHERE timestamp = '{current_time}'
        """).result_rows[0][0]

        if existing > 0:
            print("⚠️ Data already exists for this timestamp. Skipping...")
            return None

        url = "https://api.coingecko.com/api/v3/coins/markets"

        params = {
            "vs_currency": "usd",
            "order": "market_cap_desc",
            "per_page": 20,
            "page": 1
        }

        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()

        data = response.json()

        rows = []

        for coin in data:
            rows.append((
                current_time,
                coin["id"],
                coin["name"],
                coin["symbol"].upper(),
                coin["current_price"],
                coin["market_cap"],
                coin["total_volume"],
                coin["price_change_percentage_24h"],
                coin["circulating_supply"],
                coin["total_supply"],
                coin["ath"],
                coin["atl"]
            ))

        # Insert data
        client.insert(
            'crypto_db.crypto_prices',
            rows,
            column_names=[
                'timestamp',
                'coin_id',
                'name',
                'symbol',
                'price',
                'market_cap',
                'volume',
                'price_change_24h',
                'circulating_supply',
                'total_supply',
                'ath',
                'atl'
            ]
        )

        print(f"✅ Inserted {len(rows)} rows at {current_time}")
        logging.info(f"Inserted {len(rows)} rows at {current_time}")
        
        return current_time

    except Exception as e:
        logging.error(f"Error occurred: {str(e)}")
        print("❌ Error:", e)
        return None

def run_batch_analytics(batch_timestamp):
    """Run analytics queries on the latest batch"""
    try:
        print(f"\n📊 Running analytics for batch: {batch_timestamp}")
        
        # 1. Basic Statistics Query
        basic_stats = client.query("""
        SELECT 
            coin_id,
            symbol,
            price,
            market_cap,
            volume,
            price_change_24h
        FROM crypto_db.crypto_prices 
        WHERE timestamp = %(timestamp)s
        ORDER BY market_cap DESC
        """, parameters={'timestamp': batch_timestamp})
        
        print("\n💰 Top 5 by Market Cap:")
        for row in basic_stats.result_rows[:5]:
            print(f"  {row[1].upper()}: ${row[2]:,.2f} | Market Cap: ${row[3]:,.0f}")
        
        # 2. Top Gainers/Losers
        price_changes = client.query("""
        SELECT 
            coin_id,
            symbol,
            price,
            price_change_24h
        FROM crypto_db.crypto_prices 
        WHERE timestamp = %(timestamp)s
        ORDER BY price_change_24h DESC
        """, parameters={'timestamp': batch_timestamp})
        
        print("\n📈 Top 3 Gainers:")
        for row in price_changes.result_rows[:3]:
            print(f"  {row[1].upper()}: {row[3]:+.2f}% (${row[2]:,.2f})")
        
        print("\n📉 Top 3 Losers:")
        for row in price_changes.result_rows[-3:]:
            print(f"  {row[1].upper()}: {row[3]:+.2f}% (${row[2]:,.2f})")
        
        # 3. Volume Analysis
        volume_stats = client.query("""
        SELECT 
            coin_id,
            symbol,
            volume,
            market_cap,
            (volume / market_cap) as volume_to_mcap_ratio
        FROM crypto_db.crypto_prices 
        WHERE timestamp = %(timestamp)s
        ORDER BY volume_to_mcap_ratio DESC
        """, parameters={'timestamp': batch_timestamp})
        
        print("\n📊 Most Active by Volume/MCap Ratio:")
        for row in volume_stats.result_rows[:3]:
            print(f"  {row[1].upper()}: {row[4]:.4f} ratio | Volume: ${row[2]:,.0f}")
        
        # 4. Market Summary
        market_summary = client.query("""
        SELECT 
            COUNT(*) as coin_count,
            SUM(market_cap) as total_mcap,
            SUM(volume) as total_volume,
            AVG(price_change_24h) as avg_change,
            SUM(CASE WHEN price_change_24h > 0 THEN 1 ELSE 0 END) as gainers,
            SUM(CASE WHEN price_change_24h < 0 THEN 1 ELSE 0 END) as losers
        FROM crypto_db.crypto_prices 
        WHERE timestamp = %(timestamp)s
        """, parameters={'timestamp': batch_timestamp})
        
        summary = market_summary.result_rows[0]
        print(f"\n📌 Market Summary:")
        print(f"  Total Coins: {summary[0]}")
        print(f"  Total Market Cap: ${summary[1]:,.0f}")
        print(f"  Total Volume: ${summary[2]:,.0f}")
        print(f"  Avg 24h Change: {summary[3]:+.2f}%")
        print(f"  Gainers: {summary[4]} | Losers: {summary[5]}")
        
        # Store analytics results in PostgreSQL for dashboard
        store_dashboard_metrics(batch_timestamp, basic_stats.result_rows)
        
        return True
        
    except Exception as e:
        logging.error(f"Analytics error: {str(e)}")
        print(f"❌ Analytics Error: {e}")
        return False

def store_dashboard_metrics(timestamp, data):
    """Store aggregated metrics in PostgreSQL for dashboard"""
    # This would connect to your PostgreSQL database
    # We'll implement this when you set up PostgreSQL
    pass

def compare_with_previous_batch(current_timestamp):
    """Compare current batch with previous batch"""
    try:
        # Get previous batch timestamp
        prev_timestamp = client.query("""
        SELECT DISTINCT timestamp 
        FROM crypto_db.crypto_prices 
        WHERE timestamp < %(timestamp)s
        ORDER BY timestamp DESC 
        LIMIT 1
        """, parameters={'timestamp': current_timestamp})
        
        if not prev_timestamp.result_rows:
            print("No previous batch found")
            return
        
        prev_time = prev_timestamp.result_rows[0][0]
        
        # Compare batches
        comparison = client.query("""
        WITH current AS (
            SELECT 
                coin_id,
                symbol,
                price as curr_price,
                volume as curr_volume
            FROM crypto_db.crypto_prices 
            WHERE timestamp = %(current)s
        ),
        previous AS (
            SELECT 
                coin_id,
                price as prev_price,
                volume as prev_volume
            FROM crypto_db.crypto_prices 
            WHERE timestamp = %(previous)s
        )
        SELECT 
            c.coin_id,
            c.symbol,
            c.curr_price,
            p.prev_price,
            ((c.curr_price - p.prev_price) / p.prev_price * 100) as price_change_pct,
            c.curr_volume,
            p.prev_volume,
            ((c.curr_volume - p.prev_volume) / p.prev_volume * 100) as volume_change_pct
        FROM current c
        JOIN previous p ON c.coin_id = p.coin_id
        ORDER BY ABS(price_change_pct) DESC
        LIMIT 5
        """, parameters={'current': current_timestamp, 'previous': prev_time})
        
        print(f"\n🔄 Biggest Changes since {prev_time}:")
        for row in comparison.result_rows:
            print(f"  {row[1].upper()}: Price: {row[4]:+.2f}% | Volume: {row[7]:+.2f}%")
            
    except Exception as e:
        logging.error(f"Comparison error: {str(e)}")
        print(f"❌ Comparison Error: {e}")

def detect_anomalies(timestamp):
    """Detect price anomalies using z-score"""
    try:
        anomalies = client.query("""
        WITH daily_stats AS (
            SELECT 
                coin_id,
                AVG(price) as avg_price,
                STDDEV_POP(price) as price_stddev
            FROM crypto_db.crypto_prices 
            WHERE timestamp >= now() - INTERVAL 24 HOUR
            GROUP BY coin_id
        )
        SELECT 
            c.coin_id,
            c.symbol,
            c.price,
            d.avg_price,
            (c.price - d.avg_price) / d.price_stddev as z_score
        FROM crypto_db.crypto_prices c
        JOIN daily_stats d ON c.coin_id = d.coin_id
        WHERE c.timestamp = %(timestamp)s
            AND ABS((c.price - d.avg_price) / d.price_stddev) > 2
        ORDER BY z_score DESC
        """, parameters={'timestamp': timestamp})
        
        if anomalies.result_rows:
            print(f"\n⚠️ Anomalies Detected:")
            for row in anomalies.result_rows:
                print(f"  {row[1].upper()}: Z-Score = {row[4]:.2f} (Price: ${row[2]:,.2f} vs 24h Avg: ${row[3]:,.2f})")
        else:
            print("\n✅ No significant anomalies detected")
            
    except Exception as e:
        logging.error(f"Anomaly detection error: {str(e)}")

def prepare_ml_features(timestamp):
    """Prepare features for machine learning model"""
    try:
        features = client.query("""
        SELECT 
            coin_id,
            symbol,
            price,
            volume,
            market_cap,
            price_change_24h,
            -- Calculate moving averages from historical data
            (
                SELECT AVG(price) 
                FROM crypto_db.crypto_prices hist 
                WHERE hist.coin_id = main.coin_id 
                AND hist.timestamp >= %(timestamp)s - INTERVAL 1 HOUR
                AND hist.timestamp <= %(timestamp)s
            ) as ma_1h,
            (
                SELECT AVG(price) 
                FROM crypto_db.crypto_prices hist 
                WHERE hist.coin_id = main.coin_id 
                AND hist.timestamp >= %(timestamp)s - INTERVAL 6 HOUR
                AND hist.timestamp <= %(timestamp)s
            ) as ma_6h,
            (
                SELECT AVG(volume) 
                FROM crypto_db.crypto_prices hist 
                WHERE hist.coin_id = main.coin_id 
                AND hist.timestamp >= %(timestamp)s - INTERVAL 6 HOUR
                AND hist.timestamp <= %(timestamp)s
            ) as avg_volume_6h
        FROM crypto_db.crypto_prices main
        WHERE timestamp = %(timestamp)s
        """, parameters={'timestamp': timestamp})
        
        # Convert to DataFrame for ML processing
        df = pd.DataFrame(
            features.result_rows,
            columns=['coin_id', 'symbol', 'price', 'volume', 'market_cap', 
                    'price_change_24h', 'ma_1h', 'ma_6h', 'avg_volume_6h']
        )
        
        # Add derived features
        df['price_to_ma1h_ratio'] = df['price'] / df['ma_1h']
        df['price_to_ma6h_ratio'] = df['price'] / df['ma_6h']
        df['volume_to_avg_volume'] = df['volume'] / df['avg_volume_6h']
        
        print(f"\n🤖 ML Features prepared for {len(df)} coins")
        
        # Save to CSV for model training
        filename = f"ml_features_{timestamp.strftime('%Y%m%d_%H%M')}.csv"
        df.to_csv(f"ml_data/{filename}", index=False)
        print(f"  Saved to {filename}")
        
        return df
        
    except Exception as e:
        logging.error(f"ML features error: {str(e)}")
        print(f"❌ ML Features Error: {e}")
        return None

def generate_dashboard_json(timestamp):
    """Generate JSON summary for dashboard"""
    try:
        summary = {}
        
        # Get market summary
        market_data = client.query("""
        SELECT 
            SUM(market_cap) as total_mcap,
            SUM(volume) as total_volume,
            AVG(price_change_24h) as avg_change,
            MAX(price) as highest_price,
            MIN(price) as lowest_price,
            COUNT(*) as total_coins
        FROM crypto_db.crypto_prices 
        WHERE timestamp = %(timestamp)s
        """, parameters={'timestamp': timestamp})
        
        m_row = market_data.result_rows[0]
        summary['market'] = {
            'total_mcap': float(m_row[0]),
            'total_volume': float(m_row[1]),
            'avg_24h_change': float(m_row[2]),
            'highest_price': float(m_row[3]),
            'lowest_price': float(m_row[4]),
            'active_coins': int(m_row[5]),
            'timestamp': timestamp.isoformat()
        }
        
        # Get top coins
        top_coins = client.query("""
        SELECT 
            symbol,
            price,
            market_cap,
            volume,
            price_change_24h
        FROM crypto_db.crypto_prices 
        WHERE timestamp = %(timestamp)s
        ORDER BY market_cap DESC
        LIMIT 10
        """, parameters={'timestamp': timestamp})
        
        summary['top_coins'] = [
            {
                'symbol': row[0],
                'price': float(row[1]),
                'market_cap': float(row[2]),
                'volume': float(row[3]),
                'price_change': float(row[4])
            }
            for row in top_coins.result_rows
        ]
        
        # Save to file
        filename = f"dashboard_data_{timestamp.strftime('%Y%m%d_%H%M')}.json"
        with open(f"dashboard_data/{filename}", 'w') as f:
            json.dump(summary, f, indent=2)
        
        print(f"\n📱 Dashboard data saved to {filename}")
        
        return summary
        
    except Exception as e:
        logging.error(f"Dashboard JSON error: {str(e)}")
        return None

if __name__ == "__main__":
    print("🚀 Starting Crypto Data Collection & Analytics")
    
    # Fetch new data
    batch_time = get_crypto_data()
    
    if batch_time:
        # Run analytics on the new batch
        run_batch_analytics(batch_time)
        
        # Compare with previous batch
        compare_with_previous_batch(batch_time)
        
        # Detect anomalies
        detect_anomalies(batch_time)
        
        # Prepare ML features
        prepare_ml_features(batch_time)
        
        # Generate dashboard data
        generate_dashboard_json(batch_time)
        
        print("\n✅ All tasks completed successfully!")
    else:
        print("❌ No new data to process")