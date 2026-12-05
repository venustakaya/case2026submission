-- One row per missing directly declared prerequisite, not per participant.
-- A strictly earlier course date proxies for prior completion; the source
-- does not contain registration dates or completion status.
SELECT e.enrollment_id, e.participant_id, e.participant_name,
       e.course_id, c.name AS course_name, e.course_date,
       CAST(p.value AS INTEGER) AS missing_prerequisite_id,
       pc.name AS missing_prerequisite_name
FROM enrollments AS e
JOIN courses AS c ON c.course_id = e.course_id
JOIN json_each(COALESCE(c.prerequisites, '[]')) AS p
JOIN courses AS pc ON pc.course_id = p.value
WHERE NOT EXISTS (
    SELECT 1 FROM enrollments AS prior
    WHERE prior.participant_id = e.participant_id
      AND prior.course_id = p.value
      AND prior.course_date < e.course_date
)
ORDER BY e.enrollment_id, missing_prerequisite_id;
