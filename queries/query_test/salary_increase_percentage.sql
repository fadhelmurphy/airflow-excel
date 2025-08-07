
            WITH salary_ranked AS (
                SELECT *,
                       ROW_NUMBER() OVER (PARTITION BY employee_id ORDER BY effective_date) AS rn
                FROM df_salaries
            ),
            prev_curr AS (
                SELECT
                    curr.employee_id,
                    curr.salary AS current_salary,
                    prev.salary AS previous_salary
                FROM salary_ranked curr
                JOIN salary_ranked prev
                ON curr.employee_id = prev.employee_id
                AND curr.rn = prev.rn + 1
            )
            SELECT e.name, 
                   ROUND(((current_salary - previous_salary) * 100.0 / previous_salary), 2) AS percent_increase
            FROM prev_curr
            JOIN df_employees e ON e.id = prev_curr.employee_id