
WITH avg_salary AS (
SELECT AVG(salary) AS overall_avg
FROM df_salaries
),
dept_avg AS (
SELECT e.department_id, AVG(s.salary) AS dept_avg
FROM df_salaries s
JOIN df_employees e ON s.employee_id = e.id
GROUP BY e.department_id
)
SELECT d.name AS department_name, dept_avg.dept_avg
FROM dept_avg
JOIN df_departments d ON d.id::text = dept_avg.department_id,
avg_salary
WHERE dept_avg.dept_avg > avg_salary.overall_avg