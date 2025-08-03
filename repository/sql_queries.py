"""
  Usage in Cloud Function:
    This module can be used in a Google Cloud Function to dynamically construct SQL queries
    for querying data from BigQuery. These functions help
    in creating reusable and maintainable SQL query strings within the cloud function.
    This module contains SQL query building functions for a specific project.
"""
from datetime import datetime, timezone
import os
from google.cloud import bigquery
import time
import logging


def job_config_query():
  return f"""
  SELECT
  f.job,
  f.gcs_bucket,
  f.sftp_hostname,
  f.sftp_port,
  f.sftp_username_secret,
  f.sftp_pwd_secret,
  f.sftp_private_key_secret,
  f.sftp_passphrase_secret,
  f.file_encryption_secret,
  f.smtp_server,
  f.smtp_port,
  f.email_recipients_secret,
  config.cadence,
  config.file_name,
  config.file_date_format,
  config.file_date_offset,
  config.gcs_folder,
  config.delimiter,
  config.compression,
  config.file_format,
  config.query,
  config.sftp_folder
FROM `IC_Test.File` f
JOIN UNNEST(f.config) AS config
WHERE f.job = @job_name
AND config.file_name = @file_name
  """



def prodx_weekly_product_query():
    return f"""
WITH top_vendor AS (
SELECT
av.ave_keyword1,
av.ave_vendorCode,
TRIM(Process_Control.FormatUPC(Process_Control.RemoveSpecialChars(IFNULL(si.ite_upc,'')))) AS ite_upc,
COUNT(*) AS total
FROM edp_product.Shared_Item AS si
LEFT JOIN edp_product.Shared_ItemDetail AS sid ON sid.ide_iteid = si.ite_iteid
LEFT JOIN edp_financial.Shared_APVendor AS av ON sid.ide_aveid = av.ave_aveid
LEFT JOIN edp_shared.Shared_StoreList AS ssl ON ssl.sli_sliid = sid.ide_sliid
GROUP BY
av.ave_keyword1,
si.ite_upc,
av.ave_vendorCode 
),
ranked_vendors AS (
SELECT
ite_upc,
ave_keyword1,
ave_vendorCode,
RANK() OVER (PARTITION BY ite_upc ORDER BY total DESC) AS rnk
FROM top_vendor 
),
dist_sid AS (
SELECT DISTINCT 
sid.ide_aveid,
sid.ide_iteid
FROM
edp_product.Shared_ItemDetail AS sid
JOIN edp_product.Shared_ItemVendor AS siv ON siv.ive_iteid = sid.ide_iteid
AND siv.ive_rank = 1
AND siv.ive_aveid = sid.ide_aveid 
),
ranked_vendor_data AS (
SELECT
ite_upc,
ave_keyword1,
ave_vendorCode
FROM ranked_vendors
WHERE rnk = 1 
),
sales_data AS (
SELECT
sid.UPC,
SUM(slf.LineItemFacts[SAFE_OFFSET(0)].SaleAmount) AS Sales
FROM edp_sale.GK_SalesBasketFact slf
JOIN edp_product.POS_StoreItemDimension sid ON slf.LineItemFacts[SAFE_OFFSET(0)].Product.StoreItemDimensionID = sid.StoreItemDimensionID
WHERE DATE(EndDateTime) >= DATE_SUB(CURRENT_DATE('America/Chicago'), INTERVAL 3 YEAR) 
AND slf.datedimensionid >= CAST(FORMAT_DATE('%Y%m%d', DATE_SUB(CURRENT_DATE('America/Chicago'), INTERVAL 3 YEAR) ) AS INT64)
GROUP BY sid.UPC 
),
total_sales AS (
SELECT SUM(slf.LineItemFacts[SAFE_OFFSET(0)].SaleAmount) AS TotalSales
FROM edp_sale.GK_SalesBasketFact slf
WHERE DATE(EndDateTime) >= DATE_SUB(CURRENT_DATE('America/Chicago'), INTERVAL 3 YEAR)
AND slf.datedimensionid >= CAST(FORMAT_DATE('%Y%m%d', DATE_SUB(CURRENT_DATE('America/Chicago'), INTERVAL 3 YEAR) ) AS INT64)
),
weight_item_data AS (
SELECT DISTINCT ide_iteid
FROM edp_product.Shared_ItemDetail
WHERE ide_weightitem = TRUE 
),
uom_data AS (
SELECT sid.upc,
MAX(uom.uom_descrip) AS unit_of_measure
FROM edp_product.POS_StoreItemDimension sid
LEFT JOIN edp_product.Shared_Item ste ON ste.ite_upc = sid.upc
LEFT JOIN edp_product.Shared_ItemAttribute ite ON ste.ite_iteid = ite.iat_iteid
LEFT JOIN edp_shared.Shared_UnitOfMeasure uom ON ite.iat_uomid = uom.uom_uomid
GROUP BY sid.upc 
)
SELECT 
upc_code,
upc_description,
retail_product_identifier,
item_description,
department_name,
department_number,
category,
subcategory,
level1_categoryname,
level2_categoryname,
level3_categoryname,
level4_categoryname,
level5_categoryname,
level6_categoryname,
manufacturer_name,
manufacturer_number,
brand_name,
brand_number,
discointinued_indicator,
discontinued_status,
retail_pack_size,
added_date,
unit_of_measure,
private_label_indicator,
LastSoldDate,
weight_item,
Sales,
PercSales
FROM 
(
SELECT --distinct
TRIM(Process_Control.FormatUPC(Process_Control.RemoveSpecialChars(IFNULL(sitd.UPC,'')))) AS upc_code,
Process_Control.RemoveSpecialChars(REPLACE(ste.ite_descrip, '|', '')) AS upc_description,
ste.ite_iteid AS retail_product_identifier,
Process_Control.RemoveSpecialChars(REPLACE(ste.ite_descrip, '|', '')) AS item_description,
Process_Control.RemoveSpecialChars(sitd.corporatedepartment) AS department_name,
sitd.CorporateDepartment AS department_number,
sitd.category AS category,
sitd.subcategory AS subcategory,
sitd.ProdX.Level1Category.name AS level1_categoryname,
sitd.ProdX.Level2Category.name AS level2_categoryname,
sitd.ProdX.Level3Category.name AS level3_categoryname,
sitd.ProdX.Level4Category.name AS level4_categoryname,
sitd.ProdX.Level5Category.name AS level5_categoryname,
sitd.ProdX.Level6Category.name AS level6_categoryname,
COALESCE(ss.sup_descrip, r.ave_keyword1) AS manufacturer_name,
COALESCE(ss.sup_number, r.ave_vendorCode) AS manufacturer_number,
Process_Control.RemoveSpecialChars(sitd.NielsenParentBrand) AS brand_name,
sitd.ParentBrand AS brand_number,
CASE WHEN sitd.discontinuedstatus = 'Discontinued' THEN 'Y' ELSE 'N' END AS discointinued_indicator,
sitd.discontinuedstatus AS discontinued_status,
sitd.casepack AS retail_pack_size,
ste.ite_added_date AS added_date,
COALESCE(uom_data.unit_of_measure, '') AS unit_of_measure,
CASE WHEN sitd.privatelabel = 'Private Label' then 'Y' ELSE 'N' END AS private_label_indicator,
LastSoldDate,
ROW_NUMBER() OVER(PARTITION BY TRIM(Process_Control.FormatUPC(Process_Control.RemoveSpecialChars(IFNULL(sitd.UPC,'')))) ORDER BY TRIM(Process_Control.FormatUPC(Process_Control.RemoveSpecialChars(IFNULL(sitd.UPC,''))))) AS RN,
CASE WHEN ste.ite_iteid IN ( SELECT ide_iteid FROM weight_item_data) THEN 'True' ELSE 'False' END AS weight_item,
CAST(ROUND(COALESCE(sd.Sales, 0), 10) AS STRING) AS Sales,
CAST(ROUND(COALESCE(sd.Sales / ts.TotalSales, 0), 10) AS STRING) AS PercSales
FROM edp_product.POS_StoreItemDimension sitd 
JOIN edp_product.Shared_Item ste ON
TRIM(Process_Control.FormatUPC(Process_Control.RemoveSpecialChars(IFNULL(ste.ite_upc,'')))) = TRIM(Process_Control.FormatUPC(Process_Control.RemoveSpecialChars(sitd.UPC)))
LEFT JOIN edp_product.CAT_Catalog ON ite_catalog_catid = cat_catid AND
TRIM(Process_Control.FormatUPC(Process_Control.RemoveSpecialChars(IFNULL(sitd.upc,'')))) = TRIM(Process_Control.FormatUPC(Process_Control.RemoveSpecialChars(cat_upc)))
LEFT JOIN edp_product.Shared_Supplier ss ON cat_supid = ss.sup_supid
LEFT JOIN dist_sid ON ste.ite_iteid = dist_sid.ide_iteid
LEFT JOIN edp_financial.Shared_APVendor AS sav ON sav.ave_aveid = dist_sid.ide_aveid
LEFT JOIN ranked_vendor_data AS r ON TRIM(Process_Control.FormatUPC(Process_Control.RemoveSpecialChars(IFNULL(ste.ite_upc,'')))) = r.ite_upc
LEFT JOIN uom_data ON uom_data.upc = sitd.UPC
LEFT JOIN sales_data AS sd ON sitd.UPC = sd.UPC
LEFT JOIN total_sales AS ts ON 1=1 -- Cartesian product TO include total_sales FOR each ROW
WHERE sd.sales IS NOT NULL
AND sd.sales > 0 
)a
WHERE RN = 1
    """

# This function is used to track job completion in the Process_Control.DataFeedLog table
# This will be the last step of every cloud function.
def insert_into_data_feed_log(process_name, file_name, schedule_type, process_type, execution_time, file_rows_count):
  # Get the current datetime in the specified format
  completion_date = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')

  insert_data_feed_log_query = f"""
  INSERT INTO `Process_Control.DataFeedLog` (
    dfl_process_name,
    dfl_file_name,
    dfl_schedule_type,
    dfl_process_type,
    dfl_completion_date,
    dfl_execution_time,
    dfl_file_rows_count
  ) VALUES (
    '{process_name}',
    '{file_name}',
    '{schedule_type}',
    '{process_type}',
    '{completion_date}',
    {execution_time:.2f},
    {file_rows_count}
  );
  """
  project_id = os.environ.get('PROJECT_ID', 'hy-vee-data-int-dev')
  # Execute the query in BigQuery
  client = bigquery.Client(project=project_id)
  try:
      start_time = time.time()
      query_job = client.query(insert_data_feed_log_query)
      query_job.result()  # Wait for the job to complete
      end_time = time.time()
      logging.info(f"{file_name}: Record inserted to Data Feed Log table in {end_time - start_time:.2f} seconds")
  except Exception as e:
      logging.exception(f"❌ Failed to insert record to Data Feed Log table: {e}")
      return "Error inserting record to DataFeedLog", 500

  return "Inserted into DataFeedLog table successfully", 200
