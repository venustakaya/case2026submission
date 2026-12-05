-- Each result row is one missing prerequisite for one enrolment.
-- An enrolment missing two courses will appear twice.
SELECT e.enrollment_id, e.participant_id, e.participant_name,
       e.course_id, c.name AS course_name, e.course_date,
       CAST(p.value AS INTEGER) AS missing_prerequisite_id,
       pc.name AS missing_prerequisite_name
-- Start with the learner's enrolment (e) and the course they signed up for (c).
FROM enrollments AS e
JOIN courses AS c ON c.course_id = e.course_id
-- Turn a list like [1, 2] into one row per required course. NULL means no requirements.
JOIN json_each(COALESCE(c.prerequisites, '[]')) AS p
-- Look up the required course's name for the report.
JOIN courses AS pc ON pc.course_id = p.value
-- Report the requirement only if this learner has no earlier enrolment in it.
-- The data has no completion status, so an earlier course date is a proxy.
WHERE NOT EXISTS (
    SELECT 1 FROM enrollments AS prior
    WHERE prior.participant_id = e.participant_id
      AND prior.course_id = p.value
      -- Use a strict comparison: an enrolment on the same day does not count.
      AND prior.course_date < e.course_date
)
ORDER BY e.enrollment_id, missing_prerequisite_id;
