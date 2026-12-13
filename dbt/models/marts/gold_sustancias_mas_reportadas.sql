SELECT
    activesubstancename,
    COUNT(DISTINCT safetyreportid) AS sustancias_reportadas
FROM {{ref('stg_medicamentos')}}
WHERE activesubstancename IS NOT NULL
GROUP BY activesubstancename
