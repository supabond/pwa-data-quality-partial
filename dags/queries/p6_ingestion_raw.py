def get_view_dashboard_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = f"""
            (pwaincidentid IN ({values_sql})) AS is_reprocess -- Edit
        """
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH vd AS ( -- Edit
    -------------------------------- Main Table Edit --------------------------------
    SELECT
        pwaincidentid AS pwaincidentid,
        regexp_replace(pwaincidentno, '[\\r\\n]', '') AS pwaincidentno,
        regexp_replace(custcode, '[\\r\\n]', '') AS custcode,
        regexp_replace(customername, '[\\r\\n]', '') AS customername,
        regexp_replace(telephone, '[\\r\\n]', '') AS telephone,
        regexp_replace(requesttype, '[\\r\\n]', '') AS requesttype,
        requesttype_id AS requesttype_id,
        regexp_replace(requestcategory, '[\\r\\n]', '') AS requestcategory,
        requestcategory_id AS requestcategory_id,
        regexp_replace(requestcategorysubject, '[\\r\\n]', '') AS requestcategorysubject,
        requestcategorysubject_id AS requestcategorysubject_id,
        regexp_replace(branchno, '[\\r\\n]', '') AS branchno,
        regexp_replace(ww_code, '[\\r\\n]', '') AS ww_code,
        regexp_replace(branchname, '[\\r\\n]', '') AS branchname,
        areacode AS areacode,
        regexp_replace(receivedcasedate, '[\\r\\n]', '') AS receivedcasedate,
        regexp_replace(completedcasedate, '[\\r\\n]', '') AS completedcasedate,
        informchannel_id AS informchannel_id,
        regexp_replace(informchannel, '[\\r\\n]', '') AS informchannel,
        processstatusid AS processstatusid,
        regexp_replace(statustext, '[\\r\\n]', '') AS statustext,
        regexp_replace(startsladate, '[\\r\\n]', '') AS startsladate,
        regexp_replace(endsladate, '[\\r\\n]', '') AS endsladate,
        regexp_replace(slastatus, '[\\r\\n]', '') AS slastatus,
        oversla AS oversla,
        regexp_replace(createddate, '[\\r\\n]', '') AS createddate,
        regexp_replace(updateddate, '[\\r\\n]', '') AS updateddate,
        rwid AS rwid,
        regexp_replace(latitude, '[\\r\\n]', '') AS latitude,
        regexp_replace(longtitude, '[\\r\\n]', '') AS longtitude,
        regexp_replace(version, '[\\r\\n]', '') AS version,
        regexp_replace(yyyymm, '[\\r\\n]', '') AS yyyymm,
        --------------------------------End Main Table Edit--------------------------------
        """ + is_reprocess_sql + f""",
        ((
	        CreatedDate >= '{start_ts}'
		    AND CreatedDate <  '{end_ts}'
		)
		OR
		(
		    UpdatedDate >= '{start_ts}'
		    AND UpdatedDate <  '{end_ts}'
		)) AS is_date_match_manual,
		((
	    CreatedDate >= '{start_ts_schedule}'
		    AND CreatedDate <  '{end_ts_schedule}'
		)
		OR
		(
		    UpdatedDate >= '{start_ts_schedule}'
		    AND UpdatedDate <  '{end_ts_schedule}'
		)) AS is_date_match_schedule,
        COUNT(*) OVER (
            PARTITION BY pwaincidentid --Edit
        ) AS dup_cnt,
        ROW_NUMBER() OVER (
            PARTITION BY pwaincidentid --Edit
            ORDER BY
                COALESCE(UpdatedDate, CreatedDate) DESC
        ) AS rn
    FROM bda_lake.bda_smart1662_incident_monthly -- Edit
    WHERE pwaincidentid IS NOT NULL -- Edit
)
SELECT
	vd.*,
    ----------------------------------------------------------
    CASE 
		WHEN is_date_match_manual then 'DM'
		WHEN is_reprocess and not is_date_match_manual then 'RE'
		else 'NA'
	END as RecordStatus,
    CASE
        WHEN dup_cnt > 1 THEN dup_cnt
        ELSE 0
    END AS DuplicatedCount,
    null AS Flag,
    null as errordescriptions
FROM vd -- Edit
WHERE vd.rn = 1 -- Edit
AND (vd.is_reprocess OR vd.is_date_match_manual OR vd.is_date_match_schedule) -- Edit
"""

def get_view_dashboard_staging_schema():
    return [
        {'name': 'pwaincidentid', 'type': 'INT'},
        {'name': 'pwaincidentno', 'type': 'STRING'},
        {'name': 'custcode', 'type': 'STRING'},
        {'name': 'customername', 'type': 'STRING'},
        {'name': 'telephone', 'type': 'STRING'},
        {'name': 'requesttype', 'type': 'STRING'},
        {'name': 'requesttype_id', 'type': 'INT'},
        {'name': 'requestcategory', 'type': 'STRING'},
        {'name': 'requestcategory_id', 'type': 'INT'},
        {'name': 'requestcategorysubject', 'type': 'STRING'},
        {'name': 'requestcategorysubject_id', 'type': 'INT'},
        {'name': 'branchno', 'type': 'STRING'},
        {'name': 'ww_code', 'type': 'STRING'},
        {'name': 'branchname', 'type': 'STRING'},
        {'name': 'areacode', 'type': 'INT'},
        {'name': 'receivedcasedate', 'type': 'STRING'},
        {'name': 'completedcasedate', 'type': 'STRING'},
        {'name': 'informchannel_id', 'type': 'INT'},
        {'name': 'informchannel', 'type': 'STRING'},
        {'name': 'processstatusid', 'type': 'INT'},
        {'name': 'statustext', 'type': 'STRING'},
        {'name': 'startsladate', 'type': 'STRING'},
        {'name': 'endsladate', 'type': 'STRING'},
        {'name': 'slastatus', 'type': 'STRING'},
        {'name': 'oversla', 'type': 'INT'},
        {'name': 'createddate', 'type': 'TIMESTAMP'},
        {'name': 'updateddate', 'type': 'TIMESTAMP'},
        {'name': 'rwid', 'type': 'INT'},
        {'name': 'latitude', 'type': 'STRING'},
        {'name': 'longtitude', 'type': 'STRING'},
        {'name': 'version', 'type': 'STRING'},
        {'name': 'yyyymm', 'type': 'STRING'},
        {'name': 'RecordStatus', 'type': 'STRING'},
        {'name': 'DuplicatedCount', 'type': 'INT'},
        {'name': 'Flag', 'type': 'BOOLEAN'},
        {'name': 'ErrorDescriptions', 'type': 'STRING'},
    ]
    
def get_feedback_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = f"""
            (pid IN ({values_sql})) AS is_reprocess -- Edit
        """
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH t1 AS (
    SELECT
        pid AS pid,
        ch1 AS ch1,
        ch2 AS ch2,
        ch3 AS ch3,
        ch6 AS ch6,
        ch41 AS ch41,
        ch42 AS ch42,
        ch43 AS ch43,
        ch5 AS ch5,
        staffid AS staffid,
        regexp_replace(myba, '[\\r\\n]', '') AS myba,
        reportid AS reportid,
        statreport AS statreport,
        regexp_replace(ymcode, '[\\r\\n]', '') AS ymcode,
        CAST(
            CONCAT(
                CAST((CAST(SUBSTR(ymcode,1,2) AS INT) + 2500 - 543) AS STRING),
                '-',
                SUBSTR(ymcode,3,2),
                '-01 00:00:00'
            ) AS TIMESTAMP
        ) AS createddate,
        CAST(
            CONCAT(
                CAST((CAST(SUBSTR(ymcode,1,2) AS INT) + 2500 - 543) AS STRING),
                '-',
                SUBSTR(ymcode,3,2),
                '-01 00:00:00'
            ) AS TIMESTAMP
        ) AS updateddate
    FROM bda_lake.bda_feedback_2023 -- Edit
),
fbck AS ( -- Edit
    -------------------------------- Main Table Edit --------------------------------
    SELECT
        *,
        --------------------------------End Main Table Edit--------------------------------
        """ + is_reprocess_sql + f""",
        ((
	        CreatedDate >= TIMESTAMP '{start_ts}'
		    AND CreatedDate <  TIMESTAMP '{end_ts}'
		)
		OR
		(
		    UpdatedDate >= TIMESTAMP '{start_ts}'
		    AND UpdatedDate <  TIMESTAMP '{end_ts}'
		)) AS is_date_match_manual,
		((
	    CreatedDate >= TIMESTAMP '{start_ts_schedule}'
		    AND CreatedDate <  TIMESTAMP '{end_ts_schedule}'
		)
		OR
		(
		    UpdatedDate >= TIMESTAMP '{start_ts_schedule}'
		    AND UpdatedDate <  TIMESTAMP '{end_ts_schedule}'
		)) AS is_date_match_schedule,
        COUNT(*) OVER (
            PARTITION BY pid --Edit
        ) AS dup_cnt,
        ROW_NUMBER() OVER (
            PARTITION BY pid --Edit
            ORDER BY
                COALESCE(UpdatedDate, CreatedDate) DESC
        ) AS rn
    FROM t1 -- Edit
)
SELECT
    fbck.*,
    ----------------------------------------------------------
    CASE 
		WHEN is_date_match_manual then 'DM'
		WHEN is_reprocess and not is_date_match_manual then 'RE'
		else 'NA'
	END as RecordStatus,
    CASE
        WHEN dup_cnt > 1 THEN dup_cnt
        ELSE 0
    END AS DuplicatedCount,
    null AS Flag,
    null as errordescriptions
FROM fbck -- Edit
WHERE fbck.rn = 1 -- Edit
AND (fbck.is_reprocess OR fbck.is_date_match_manual OR fbck.is_date_match_schedule) -- Edit
"""

def get_feedback_staging_schema():
    return [
        {'name': 'pid', 'type': 'INT'},
        {'name': 'ch1', 'type': 'INT'},
        {'name': 'ch2', 'type': 'INT'},
        {'name': 'ch3', 'type': 'INT'},
        {'name': 'ch6', 'type': 'INT'},
        {'name': 'ch41', 'type': 'INT'},
        {'name': 'ch42', 'type': 'INT'},
        {'name': 'ch43', 'type': 'INT'},
        {'name': 'ch5', 'type': 'INT'},
        {'name': 'staffid', 'type': 'INT'},
        {'name': 'myba', 'type': 'STRING'},
        {'name': 'reportid', 'type': 'INT'},
        {'name': 'statreport', 'type': 'INT'},
        {'name': 'ymcode', 'type': 'STRING'},
        {'name': 'RecordStatus', 'type': 'STRING'},
        {'name': 'DuplicatedCount', 'type': 'INT'},
        {'name': 'Flag', 'type': 'BOOLEAN'},
        {'name': 'ErrorDescriptions', 'type': 'STRING'},
        {'name': 'CreatedDate', 'type': 'TIMESTAMP'},
        {'name': 'UpdatedDate', 'type': 'TIMESTAMP'},
    ]
    
def get_fact_prnews_detail_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = f"""
            (prnews_id IN ({values_sql})) AS is_reprocess -- Edit
        """
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH dfpd AS ( -- Edit
    -------------------------------- Main Table Edit --------------------------------
    SELECT
        
        --------------------------------End Main Table Edit--------------------------------
        """ + is_reprocess_sql + f""",
        ((
	        CreatedDate >= '{start_ts}'
		    AND CreatedDate <  '{end_ts}'
		)
		OR
		(
		    UpdatedDate >= '{start_ts}'
		    AND UpdatedDate <  '{end_ts}'
		)) AS is_date_match_manual,
		((
	    CreatedDate >= '{start_ts_schedule}'
		    AND CreatedDate <  '{end_ts_schedule}'
		)
		OR
		(
		    UpdatedDate >= '{start_ts_schedule}'
		    AND UpdatedDate <  '{end_ts_schedule}'
		)) AS is_date_match_schedule,
        COUNT(*) OVER (
            PARTITION BY prnews_id --Edit
        ) AS dup_cnt,
        ROW_NUMBER() OVER (
            PARTITION BY prnews_id --Edit
            ORDER BY
                COALESCE(UpdatedDate, CreatedDate) DESC
        ) AS rn
    FROM c6.dbo_fact_prnews_detail -- Edit
    WHERE prnews_id IS NOT NULL -- Edit
)
SELECT
	dfpd.*,
    ----------------------------------------------------------
    CASE 
		WHEN is_date_match_manual then 'DM'
		WHEN is_reprocess and not is_date_match_manual then 'RE'
		else 'NA'
	END as RecordStatus,
    CASE
        WHEN dup_cnt > 1 THEN dup_cnt
        ELSE 0
    END AS DuplicatedCount,
    null AS Flag,
    null as errordescriptions, 
    dfpd.CreatedDate AS CreatedDate, -- Edit / Delete if existed
    dfpd.UpdatedDate AS UpdatedDate -- Edit / Delete if existed
FROM dfpd -- Edit
WHERE dfpd.rn = 1 -- Edit
AND (dfpd.is_reprocess OR dfpd.is_date_match_manual OR dfpd.is_date_match_schedule) -- Edit
"""

def get_fact_prnews_detail_staging_schema():
    return [

    ]
    
