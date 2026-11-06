-- Run only after the four Gold tables are separately approved and populated.
-- B2B: places ranked by eligible review sentiment.
SELECT place_id, eligible_review_count, positive_review_share, negative_review_share
FROM travel.gold_v2.fact_place_overview
ORDER BY eligible_review_count DESC
LIMIT 20;

-- B2B: aspect weaknesses without inflating review counts.
SELECT place_id, aspect_code, aspect_review_count, negative_review_share
FROM travel.gold_v2.fact_place_aspect
WHERE aspect_review_count >= 5
ORDER BY negative_review_share DESC, aspect_review_count DESC
LIMIT 50;

-- B2C: place details and available source/review metrics.
SELECT d.place_id, d.place_name, d.address_raw, o.source_rating,
       o.source_rating_scale, o.eligible_review_count, o.positive_review_share
FROM travel.gold_v2.dim_place d
JOIN travel.gold_v2.fact_place_overview o USING (place_id)
WHERE d.place_id = ?;

-- B2C: aspect summary for one place.
SELECT aspect_code, aspect_review_count, positive_review_share,
       negative_review_share, total_mention_count
FROM travel.gold_v2.fact_place_aspect
WHERE place_id = ?
ORDER BY aspect_review_count DESC, aspect_code;

-- Trend is intentionally empty until genuine review-created or observed time exists.
SELECT month_start, eligible_review_count, positive_review_count,
       neutral_review_count, negative_review_count, review_time_basis
FROM travel.gold_v2.fact_place_trend
WHERE place_id = ?
ORDER BY month_start;
