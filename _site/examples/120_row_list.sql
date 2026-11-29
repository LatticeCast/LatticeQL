SELECT table_id,
       row_id,
       row_data,
       created_by,
       updated_by,
       created_at,
       updated_at
FROM (
  SELECT table_id, row_id, row_data, created_by, updated_by, created_at, updated_at
  FROM rows
  WHERE table_id = (
    SELECT table_id FROM tables
    WHERE workspace_id = CAST(:workspace_id AS uuid)
      AND table_name = 'Tasks'
  )
) AS source_rows
WHERE row_data @> '{"col-status":"blocked"}'::jsonb
LIMIT 20;