WITH ranked_fuels AS (
    SELECT 
        station_id, 
        sale_date, 
        fuel_type,
        SUM(liters_sold) as total_fuel_liters,
        ROW_NUMBER() OVER(PARTITION BY station_id, sale_date ORDER BY SUM(liters_sold) DESC) as rn
    FROM raw.fuel_sales
    WHERE sale_date = '{{ ds }}'
    GROUP BY station_id, sale_date, fuel_type
),
top_fuels AS (
    SELECT station_id, sale_date, fuel_type as top_fuel_type
    FROM ranked_fuels
    WHERE rn = 1
)
INSERT INTO mart.daily_station_summary
    (station_id, sale_date, total_liters_sold, top_fuel_type, transaction_cnt, updated_at)
SELECT 
    r.station_id, 
    r.sale_date,
    SUM(r.liters_sold), 
    MAX(t.top_fuel_type),
    COUNT(*), 
    NOW()
FROM raw.fuel_sales r
JOIN top_fuels t ON r.station_id = t.station_id AND r.sale_date = t.sale_date
WHERE r.sale_date = '{{ ds }}'
GROUP BY r.station_id, r.sale_date
ON CONFLICT (station_id, sale_date) DO UPDATE SET
    total_liters_sold  = EXCLUDED.total_liters_sold,
    top_fuel_type      = EXCLUDED.top_fuel_type,
    transaction_cnt    = EXCLUDED.transaction_cnt,
    updated_at         = NOW();