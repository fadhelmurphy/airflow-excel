
SELECT name, hire_date
FROM df_employees
WHERE EXTRACT(YEAR FROM AGE(current_date, hire_date)) > 5;