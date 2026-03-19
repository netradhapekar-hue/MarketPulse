
-- Create new table with all 12 columns
CREATE TABLE crypto_db.crypto_prices (
    timestamp DateTime,
    coin_id String,
    name String,
    symbol String,
    price Float64,
    market_cap Float64,
    volume Float64,
    price_change_24h Float64,
    circulating_supply Float64,
    total_supply Float64,
    ath Float64,               -- All Time High
    atl Float64                -- All Time Low
)
ENGINE = MergeTree()
ORDER BY (timestamp, coin_id);

-- Verify the table structure
DESCRIBE TABLE crypto_db.crypto_prices;

-- Check total records
SELECT COUNT(*) as total_records 
FROM crypto_db.crypto_prices;

-- Check date range of your data
SELECT 
    MIN(timestamp) as earliest_data,
    MAX(timestamp) as latest_data,
    COUNT(DISTINCT toDate(timestamp)) as days_of_data
FROM crypto_db.crypto_prices;

-- Check for any NULL values
SELECT 
    COUNT(*) as total_rows,
    SUM(CASE WHEN price IS NULL THEN 1 ELSE 0 END) as null_prices,
    SUM(CASE WHEN market_cap IS NULL THEN 1 ELSE 0 END) as null_mcap,
    SUM(CASE WHEN volume IS NULL THEN 1 ELSE 0 END) as null_volume,
    SUM(CASE WHEN price_change_24h IS NULL THEN 1 ELSE 0 END) as null_price_change
FROM crypto_db.crypto_prices;

-- Delete records with zero or negative prices (invalid data)
DELETE FROM crypto_db.crypto_prices 
WHERE price <= 0 OR market_cap <= 0;

-- Delete records older than 30 days (if you want to keep only recent data)
DELETE FROM crypto_db.crypto_prices 
WHERE timestamp < now() - INTERVAL 30 DAY;

-- Delete duplicate records (keep only one per timestamp per coin)
DELETE FROM crypto_db.crypto_prices 
WHERE (timestamp, coin_id) IN (
    SELECT timestamp, coin_id
    FROM crypto_db.crypto_prices
    GROUP BY timestamp, coin_id
    HAVING COUNT(*) > 1
) AND row_number() OVER (PARTITION BY timestamp, coin_id ORDER BY timestamp) > 1;

-- Remove outliers (prices that are 5 standard deviations from mean)
WITH stats AS (
    SELECT 
        coin_id,
        AVG(price) as avg_price,
        STDDEV_POP(price) as price_stddev
    FROM crypto_db.crypto_prices
    GROUP BY coin_id
)
DELETE FROM crypto_db.crypto_prices 
WHERE (price - (SELECT avg_price FROM stats WHERE stats.coin_id = crypto_prices.coin_id)) 
    > 5 * (SELECT price_stddev FROM stats WHERE stats.coin_id = crypto_prices.coin_id);
