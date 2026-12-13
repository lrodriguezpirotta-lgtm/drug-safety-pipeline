SELECT
    reactionmeddrapt,
    COUNT(DISTINCT safetyreportid) AS reacciones_reportadas
FROM {{ref('stg_reacciones')}}
WHERE reactionmeddrapt IS NOT NULL
GROUP BY reactionmeddrapt