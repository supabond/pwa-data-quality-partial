def get_pwa_base_wateruse_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = f"""
            (wateruse_id IN ({values_sql})) AS is_reprocess -- Edit
        """
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH pbw AS ( -- Edit
    -------------------------------- Main Table Edit --------------------------------
    SELECT
        wateruse_id AS wateruse_id,
        office_id AS office_id,
        plant_id AS plant_id,
        type_id AS type_id,
        machine_id AS machine_id,
        water_id AS water_id,
        tele_id AS tele_id,
        wateruse_latitude AS wateruse_latitude,
        wateruse_longitude AS wateruse_longitude,
        regexp_replace(wateruse_image, '[\\r\\n]', '') AS wateruse_image,
        wateruse_max_qty AS wateruse_max_qty,
        wateruse_min_qty AS wateruse_min_qty,
        wateruse_use_qty AS wateruse_use_qty,
        wateruse_qty_total AS wateruse_qty_total,
        wateruse_qty_waitdate AS wateruse_qty_waitdate,
        wateruse_qty_level3 AS wateruse_qty_level3,
        wateruse_qty_level2 AS wateruse_qty_level2,
        wateruse_qty_level1 AS wateruse_qty_level1,
        wateruse_max_level AS wateruse_max_level,
        wateruse_max_levels AS wateruse_max_levels,
        wateruse_min_level AS wateruse_min_level,
        wateruse_level_level5 AS wateruse_level_level5,
        wateruse_level_level4 AS wateruse_level_level4,
        wateruse_level_level3 AS wateruse_level_level3,
        wateruse_level_level2 AS wateruse_level_level2,
        wateruse_level_level1 AS wateruse_level_level1,
        wateruse_min_product AS wateruse_min_product,
        wateruse_summer_date AS wateruse_summer_date,
        wateruse_rain_date AS wateruse_rain_date,
        wateruse_winter_date AS wateruse_winter_date,
        wateruse_cost AS wateruse_cost,
        regexp_replace(wateruse_owner, '[\\r\\n]', '') AS wateruse_owner,
        wateruse_price AS wateruse_price,
        wateruse_type AS wateruse_type,
        wateruse_join AS wateruse_join,
        wateruse_status AS wateruse_status,
        wateruse_dalate AS wateruse_dalate,
        wateruse_delete AS wateruse_delete,
        wateruse_dup AS wateruse_dup,
        user_id AS user_id,
        regexp_replace(user_client, '[\\r\\n]', '') AS user_client,
        regexp_replace(user_server, '[\\r\\n]', '') AS user_server,
        ingdte AS ingdte,
        ingyer AS ingyer,
        ingmth AS ingmth,
        ingday AS ingday,
        --------------------------------End Main Table Edit--------------------------------
        """ + is_reprocess_sql + f""",
        (
	        ingdte >=  TIMESTAMP '{start_ts}' -- Edit
		    AND ingdte <  TIMESTAMP '{end_ts}' -- Edit
		) AS is_date_match_manual,
		(
	        ingdte >= TIMESTAMP '{start_ts_schedule}' -- Edit
		    AND ingdte <  TIMESTAMP '{end_ts_schedule}' -- Edit
		) AS is_date_match_schedule,
        COUNT(*) OVER (
            PARTITION BY wateruse_id -- Edit
        ) AS dup_cnt,
        ROW_NUMBER() OVER (
            PARTITION BY wateruse_id -- Edit
            ORDER BY
                ingdte DESC
        ) AS rn
    FROM ois.dbo_pwa_base_wateruse -- Edit
    WHERE wateruse_id IS NOT NULL -- Edit
)
SELECT
	pbw.*,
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
    pbw.ingdte AS CreatedDate, -- Edit
    pbw.ingdte AS UpdatedDate -- Edit
FROM pbw -- Edit
WHERE pbw.rn = 1 -- Edit
AND (pbw.is_reprocess OR pbw.is_date_match_manual OR pbw.is_date_match_schedule) -- Edit
"""

def get_pwa_base_wateruse_staging_schema():
    return [
        {'name': 'wateruse_id', 'type': 'INT'},
        {'name': 'office_id', 'type': 'INT'},
        {'name': 'plant_id', 'type': 'INT'},
        {'name': 'type_id', 'type': 'INT'},
        {'name': 'machine_id', 'type': 'INT'},
        {'name': 'water_id', 'type': 'INT'},
        {'name': 'tele_id', 'type': 'INT'},
        {'name': 'wateruse_latitude', 'type': 'FLOAT'},
        {'name': 'wateruse_longitude', 'type': 'FLOAT'},
        {'name': 'wateruse_image', 'type': 'STRING'},
        {'name': 'wateruse_max_qty', 'type': 'BIGINT'},
        {'name': 'wateruse_min_qty', 'type': 'BIGINT'},
        {'name': 'wateruse_use_qty', 'type': 'BIGINT'},
        {'name': 'wateruse_qty_total', 'type': 'BIGINT'},
        {'name': 'wateruse_qty_waitdate', 'type': 'BIGINT'},
        {'name': 'wateruse_qty_level3', 'type': 'BIGINT'},
        {'name': 'wateruse_qty_level2', 'type': 'BIGINT'},
        {'name': 'wateruse_qty_level1', 'type': 'BIGINT'},
        {'name': 'wateruse_max_level', 'type': 'FLOAT'},
        {'name': 'wateruse_max_levels', 'type': 'FLOAT'},
        {'name': 'wateruse_min_level', 'type': 'FLOAT'},
        {'name': 'wateruse_level_level5', 'type': 'FLOAT'},
        {'name': 'wateruse_level_level4', 'type': 'FLOAT'},
        {'name': 'wateruse_level_level3', 'type': 'FLOAT'},
        {'name': 'wateruse_level_level2', 'type': 'FLOAT'},
        {'name': 'wateruse_level_level1', 'type': 'FLOAT'},
        {'name': 'wateruse_min_product', 'type': 'FLOAT'},
        {'name': 'wateruse_summer_date', 'type': 'TIMESTAMP'},
        {'name': 'wateruse_rain_date', 'type': 'TIMESTAMP'},
        {'name': 'wateruse_winter_date', 'type': 'TIMESTAMP'},
        {'name': 'wateruse_cost', 'type': 'INT'},
        {'name': 'wateruse_owner', 'type': 'STRING'},
        {'name': 'wateruse_price', 'type': 'FLOAT'},
        {'name': 'wateruse_type', 'type': 'BOOLEAN'},
        {'name': 'wateruse_join', 'type': 'INT'},
        {'name': 'wateruse_status', 'type': 'BOOLEAN'},
        {'name': 'wateruse_dalate', 'type': 'BOOLEAN'},
        {'name': 'wateruse_delete', 'type': 'BOOLEAN'},
        {'name': 'wateruse_dup', 'type': 'BOOLEAN'},
        {'name': 'user_id', 'type': 'INT'},
        {'name': 'user_client', 'type': 'STRING'},
        {'name': 'user_server', 'type': 'STRING'},
        {'name': 'ingdte', 'type': 'TIMESTAMP'},
        {'name': 'ingyer', 'type': 'FLOAT'},
        {'name': 'ingmth', 'type': 'FLOAT'},
        {'name': 'ingday', 'type': 'FLOAT'},
        {'name': 'RecordStatus', 'type': 'STRING'},
        {'name': 'DuplicatedCount', 'type': 'INT'},
        {'name': 'Flag', 'type': 'BOOLEAN'},
        {'name': 'ErrorDescriptions', 'type': 'STRING'},
        {'name': 'CreatedDate', 'type': 'TIMESTAMP'},
        {'name': 'UpdatedDate', 'type': 'TIMESTAMP'},
    ]
    

def get_pwa_data_untreated_water_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = """FALSE AS is_reprocess"""
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH prw AS ( -- Edit
    SELECT
        water_id AS prw_water_id, -- Edit
        regexp_replace(water_name, '[\\r\\n]', '') AS prw_water_name,
    ROW_NUMBER() OVER (
        PARTITION BY water_id -- Edit
        ORDER BY ingdte DESC
    ) AS rn
    FROM ois.dbo_pwa_ref_water -- Edit
    WHERE water_id IS NOT NULL -- Edit 
),
pduw AS (
    SELECT *
    FROM (
        SELECT
            untreated_id,
            status_id,
            untreated_date,
            plant_id,
            water_id,
            machine_id,
            untreated_volume,
            untreated_level,
            untreated_use,
            untreated_before,
            untreated_after,
            untreated_plump,
            user_id,
            regexp_replace(user_client, '[\\r\\n]', '') AS user_client,
            regexp_replace(user_server, '[\\r\\n]', '') AS user_server,
            user_date,
            edit_id,
            regexp_replace(edit_client, '[\\r\\n]', '') AS edit_client,
            regexp_replace(edit_server, '[\\r\\n]', '') AS edit_server,
            edit_date,
            ingdte,
            ingyer,
            ingmth,
            ingday,
            partition_id,
            true AS is_reprocess, -- Edit
            true AS is_date_match_manual, -- Edit
            true AS is_date_match_schedule, -- Edit
            0 AS dup_cnt,
            ROW_NUMBER() OVER (
                PARTITION BY water_id
                ORDER BY ingdte DESC
            ) AS rn
        FROM ois.dbo_pwa_data_untreated_water
        WHERE untreated_id IS NOT NULL
          AND untreated_date >= TIMESTAMP '{start_ts}'
          AND untreated_date <  TIMESTAMP '{end_ts}'
    ) t
    WHERE rn = 1
)
SELECT
	prw.*,
    pduw.*,
    ----------------------------------------------------------
    'DM' AS RecordStatus,
    0 AS DuplicatedCount,
    null AS Flag,
    null as errordescriptions, 
    from_unixtime(unix_timestamp('{end_ts}') - 86400) AS CreatedDate,
    from_unixtime(unix_timestamp('{end_ts}') - 86400) AS UpdatedDate
FROM prw -- Edit
LEFT JOIN (
    SELECT *
    FROM pduw
    WHERE rn = 1
        AND (is_date_match_manual OR is_date_match_schedule) -- Edit
) pduw
ON prw.prw_water_id = pduw.water_id -- Edit
where prw.rn = 1 -- Edit
"""

def get_pwa_data_untreated_water_staging_schema():
    return [
        {'name': 'untreated_id', 'type': 'INT'},
        {'name': 'status_id', 'type': 'INT'},
        {'name': 'untreated_date', 'type': 'TIMESTAMP'},
        {'name': 'plant_id', 'type': 'INT'},
        {'name': 'water_id', 'type': 'INT'},
        {'name': 'machine_id', 'type': 'INT'},
        {'name': 'untreated_volume', 'type': 'FLOAT'},
        {'name': 'untreated_level', 'type': 'FLOAT'},
        {'name': 'untreated_use', 'type': 'INT'},
        {'name': 'untreated_before', 'type': 'FLOAT'},
        {'name': 'untreated_after', 'type': 'FLOAT'},
        {'name': 'untreated_plump', 'type': 'FLOAT'},
        {'name': 'user_id', 'type': 'INT'},
        {'name': 'user_client', 'type': 'STRING'},
        {'name': 'user_server', 'type': 'STRING'},
        {'name': 'user_date', 'type': 'TIMESTAMP'},
        {'name': 'edit_id', 'type': 'INT'},
        {'name': 'edit_client', 'type': 'STRING'},
        {'name': 'edit_server', 'type': 'STRING'},
        {'name': 'edit_date', 'type': 'TIMESTAMP'},
        {'name': 'ingdte', 'type': 'TIMESTAMP'},
        {'name': 'ingyer', 'type': 'FLOAT'},
        {'name': 'ingmth', 'type': 'FLOAT'},
        {'name': 'ingday', 'type': 'FLOAT'},
        {'name': 'partition_id', 'type': 'INT'},
        {'name': 'prw_water_id', 'type': 'INT'},
        {'name': 'prw_water_name', 'type': 'STRING'},
        {'name': 'RecordStatus', 'type': 'STRING'},
        {'name': 'DuplicatedCount', 'type': 'INT'},
        {'name': 'Flag', 'type': 'BOOLEAN'},
        {'name': 'ErrorDescriptions', 'type': 'STRING'},
        {'name': 'CreatedDate', 'type': 'TIMESTAMP'},
        {'name': 'UpdatedDate', 'type': 'TIMESTAMP'},
    ]