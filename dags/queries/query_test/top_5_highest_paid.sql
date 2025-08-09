
SELECT e.name, d.name AS department, s.salary
FROM df_salaries s
JOIN df_employees e ON s.employee_id = e.id
JOIN df_departments d ON e.department_id = d.id::text
WHERE s.effective_date = (
SELECT MAX(effective_date)
FROM df_salaries s2
WHERE s2.employee_id = s.employee_id
)
ORDER BY s.salary DESC
LIMIT 5