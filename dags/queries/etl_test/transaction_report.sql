WITH user_membership AS (
  SELECT
    m.User_ID,
    m.Membership_Type,
    m.Purchase_Date,
    m.Expiry_Date
  FROM df_memberships m
),
transaction_with_membership AS (
  SELECT
    t.Transaction_ID,
    t.User_ID,
    t.Transaction_Amount,
    DATE(t.Timestamp) AS Transaction_Date,
    m.Membership_Type
  FROM df_transactions t
  LEFT JOIN user_membership m
    ON t.User_ID = m.User_ID
    AND DATE(t.Timestamp) BETWEEN m.Purchase_Date AND m.Expiry_Date
),
transaction_with_mdr AS (
  SELECT
    twm.User_ID,
    twm.Transaction_Date,
    COUNT(twm.Transaction_ID) AS Transaction_Count,
    SUM(twm.Transaction_Amount) AS Total_Transaction_Amount,
    COALESCE(mdr.MDR_Percentage, 0) AS MDR_Percentage,
    SUM(twm.Transaction_Amount * COALESCE(mdr.MDR_Percentage, 0)/100) AS Total_MDR_Amount
  FROM transaction_with_membership twm
  LEFT JOIN df_mdr mdr ON twm.Membership_Type = mdr.Membership_Type
  GROUP BY twm.User_ID, twm.Transaction_Date, mdr.MDR_Percentage
)
SELECT * FROM transaction_with_mdr
ORDER BY User_ID, Transaction_Date
