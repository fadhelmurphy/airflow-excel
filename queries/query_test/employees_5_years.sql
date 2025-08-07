
SELECT name, hire_date
FROM df_employees
WHERE date_diff('year', hire_date, current_date) > 5