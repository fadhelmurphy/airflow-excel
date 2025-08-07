
WITH membership_last AS (
  SELECT
    User_ID,
    Membership_Type AS Last_Membership_Type,
    Expiry_Date AS Last_Membership_Expiry_Date,
    ROW_NUMBER() OVER (PARTITION BY User_ID ORDER BY Expiry_Date DESC) AS rn
  FROM df_memberships
),
membership_active AS (
  SELECT
    User_ID,
    Membership_Type AS Current_Membership_Type,
    Expiry_Date AS Membership_Expiry_Date,
    ROW_NUMBER() OVER (PARTITION BY User_ID ORDER BY Expiry_Date DESC) AS rn
  FROM df_memberships
  WHERE Expiry_Date >= DATE '{{today}}'
)
SELECT
  u.User_ID,
  u.Name,
  u.Email,
  u.Phone,
  MIN(t.Timestamp) AS First_Transaction_Date,
  ma.Current_Membership_Type,
  ma.Membership_Expiry_Date,
  ml.Last_Membership_Type,
  ml.Last_Membership_Expiry_Date
FROM df_users u
LEFT JOIN df_transactions t ON u.User_ID = t.User_ID
LEFT JOIN membership_active ma ON u.User_ID = ma.User_ID AND ma.rn = 1
LEFT JOIN membership_last ml ON u.User_ID = ml.User_ID AND ml.rn = 1
GROUP BY
  u.User_ID, u.Name, u.Email, u.Phone,
  ma.Current_Membership_Type, ma.Membership_Expiry_Date,
  ml.Last_Membership_Type, ml.Last_Membership_Expiry_Date
ORDER BY u.User_ID