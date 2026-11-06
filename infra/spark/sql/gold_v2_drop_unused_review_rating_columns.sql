-- PROPOSAL ONLY. Do not execute without separate schema-migration approval.
-- Verify the current Gold snapshot and all-null evidence before applying.
ALTER TABLE travel.gold_v2.fact_place_overview
  DROP COLUMN avg_review_rating;

ALTER TABLE travel.gold_v2.fact_place_overview
  DROP COLUMN review_rating_scale;

-- Post-migration read-only checks:
-- DESCRIBE travel.gold_v2.fact_place_overview;
-- SELECT count(*) FROM travel.gold_v2.fact_place_overview;
