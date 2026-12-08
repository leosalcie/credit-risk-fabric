# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "97589172-abbc-49e2-8fd5-b60761be9f24",
# META       "default_lakehouse_name": "lh_credit_risk",
# META       "default_lakehouse_workspace_id": "a3b154c8-0f15-4865-ac61-1605286d4ed6",
# META       "known_lakehouses": [
# META         {
# META           "id": "97589172-abbc-49e2-8fd5-b60761be9f24"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

df = spark.table("silver_loans_enriched")
print(f"Loaded {df.count()} rows from silver_loans_enriched")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# One row per loan — main fact table for Power BI
df.write.format("delta").mode("overwrite").saveAsTable("gold_loan_summary")
print("✅ Gold table created: gold_loan_summary")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM lh_credit_risk.dbo.gold_loan_summary LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import count, sum, avg, round

monthly = (df.groupBy("issue_dt", "grade")          # ⬅ FIXED: group by the DATE, not the text
    .agg(
        count("*").alias("loan_count"),
        round(sum("funded_amnt"), 2).alias("total_funded"),
        round(avg("int_rate"), 4).alias("avg_int_rate"),
        sum("is_default").alias("default_count"),
        sum("is_completed").alias("completed_count")  # ⬅ FIXED: enables a correct default rate
    )
    .orderBy("issue_dt", "grade"))

monthly.write.format("delta").mode("overwrite").saveAsTable("gold_portfolio_monthly")
print("✅ Gold table created: gold_portfolio_monthly")
monthly.show(5)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

state = (df.groupBy("addr_state", "risk_band").agg(
    count("*").alias("loan_count"),
    round(avg("dti"), 4).alias("avg_dti"),
    round(avg("fico_mid"), 1).alias("avg_fico"),
    round(sum("recoveries"), 2).alias("total_recoveries")
))

state.write.format("delta").mode("overwrite").saveAsTable("gold_state_risk")
print("✅ Gold table created: gold_state_risk")
state.show(5)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
