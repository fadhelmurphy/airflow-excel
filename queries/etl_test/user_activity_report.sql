SELECT
  User_ID,
  Activity_Type,
  DATE(Activity_Date) AS Activity_Date,
  COUNT(Activity_ID) AS Activity_Count
FROM df_activity
GROUP BY User_ID, Activity_Type, DATE(Activity_Date)
ORDER BY User_ID, Activity_Type, Activity_Date
