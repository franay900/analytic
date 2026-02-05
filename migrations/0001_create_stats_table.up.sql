CREATE TABLE IF NOT EXISTS ad_stats_hourly
(
    date Date,
    hour UInt8,

    cabinet_id UInt64,
    ad_id UInt64,

    impressions UInt64,
    clicks UInt64,
    conversions UInt64,

    cost Float64,
    revenue Float64
)
    ENGINE = MergeTree
    PARTITION BY date
    ORDER BY (cabinet_id, ad_id, hour);
