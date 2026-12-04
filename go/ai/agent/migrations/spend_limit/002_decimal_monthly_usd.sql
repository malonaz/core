-- Convert legacy SpendCap JSONB rows where monthly_usd was serialized as a JSON
-- number (or omitted for $0 under proto3 double) into google.type.Decimal
-- objects ({"value": "<decimal>"}).
UPDATE spend_limit
SET cap = CASE
    WHEN jsonb_typeof(cap -> 'monthly_usd') = 'number' THEN
        jsonb_set(cap, '{monthly_usd}', jsonb_build_object('value', cap ->> 'monthly_usd'))
    WHEN jsonb_typeof(cap -> 'monthlyUsd') = 'number' THEN
        jsonb_set(cap - 'monthlyUsd', '{monthly_usd}', jsonb_build_object('value', cap ->> 'monthlyUsd'))
    WHEN NOT (cap ? 'monthly_usd') AND NOT (cap ? 'monthlyUsd') THEN
        jsonb_set(cap, '{monthly_usd}', '{"value": "0"}'::jsonb)
    ELSE cap
END
WHERE cap IS NOT NULL
  AND (
      jsonb_typeof(cap -> 'monthly_usd') = 'number'
      OR jsonb_typeof(cap -> 'monthlyUsd') = 'number'
      OR (NOT (cap ? 'monthly_usd') AND NOT (cap ? 'monthlyUsd'))
  );
