def get_pwa_data_test_menu_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = f"""
            (menu_id IN ({values_sql})) AS is_reprocess -- Edit
        """
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH pdtm AS ( -- Edit
    -------------------------------- Main Table Edit --------------------------------
    SELECT
        menu_id AS menu_id,
        status_id AS status_id,
        plant_id AS plant_id,
        menu_date AS menu_date,
        regexp_replace(menu_time, '[\\r\\n]', '') AS menu_time,
        menu_ph1 AS menu_ph1,
        menu_ph2 AS menu_ph2,
        menu_ntu1 AS menu_ntu1,
        menu_ntu2 AS menu_ntu2,
        menu_ph3 AS menu_ph3,
        menu_ntu3 AS menu_ntu3,
        menu_ptco AS menu_ptco,
        menu_cl AS menu_cl,
        menu_co AS menu_co,
        tester_id AS tester_id,
        delete_flag AS delete_flag,
        regexp_replace(user_id, '[\\r\\n]', '') AS user_id,
        regexp_replace(user_client, '[\\r\\n]', '') AS user_client,
        regexp_replace(user_server, '[\\r\\n]', '') AS user_server,
        user_date AS user_date,
        ingdte AS ingdte,
        ingyer AS ingyer,
        ingmth AS ingmth,
        ingday AS ingday,
        partition_id AS partition_id,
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
            PARTITION BY menu_id -- Edit
        ) AS dup_cnt,
        ROW_NUMBER() OVER (
            PARTITION BY menu_id -- Edit
            ORDER BY
                ingdte DESC
        ) AS rn
    FROM ois.dbo_pwa_data_test_menu -- Edit
    WHERE menu_id IS NOT NULL -- Edit
),
pbw AS ( -- Edit
    SELECT
        water_id AS pbw_water_id, -- Edit
        plant_id AS pbw_plant_id, -- Edit
        ROW_NUMBER() OVER (
            PARTITION BY plant_id  -- Edit
            ORDER BY ingdte DESC
        ) AS rn
    FROM ois.dbo_pwa_base_wateruse -- Edit
    WHERE plant_id IS NOT NULL
)
SELECT
	pdtm.*,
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
    pdtm.ingdte AS CreatedDate, -- Edit
    pdtm.ingdte AS UpdatedDate -- Edit
FROM pdtm -- Edit
LEFT JOIN pbw ON (pdtm.plant_id = pbw.pbw_plant_id AND pbw.rn = 1) -- Edit
WHERE pdtm.rn = 1 -- Edit
AND (pdtm.is_reprocess OR pdtm.is_date_match_manual OR pdtm.is_date_match_schedule) -- Edit
"""

def get_pwa_data_test_menu_staging_schema():
    return [
        {'name': 'menu_id', 'type': 'INT'},
        {'name': 'status_id', 'type': 'INT'},
        {'name': 'plant_id', 'type': 'INT'},
        {'name': 'menu_date', 'type': 'TIMESTAMP'},
        {'name': 'menu_time', 'type': 'STRING'},
        {'name': 'menu_ph1', 'type': 'FLOAT'},
        {'name': 'menu_ph2', 'type': 'FLOAT'},
        {'name': 'menu_ntu1', 'type': 'FLOAT'},
        {'name': 'menu_ntu2', 'type': 'FLOAT'},
        {'name': 'menu_ph3', 'type': 'FLOAT'},
        {'name': 'menu_ntu3', 'type': 'FLOAT'},
        {'name': 'menu_ptco', 'type': 'FLOAT'},
        {'name': 'menu_cl', 'type': 'FLOAT'},
        {'name': 'menu_co', 'type': 'FLOAT'},
        {'name': 'tester_id', 'type': 'INT'},
        {'name': 'delete_flag', 'type': 'BOOLEAN'},
        {'name': 'user_id', 'type': 'STRING'},
        {'name': 'user_client', 'type': 'STRING'},
        {'name': 'user_server', 'type': 'STRING'},
        {'name': 'user_date', 'type': 'TIMESTAMP'},
        {'name': 'ingdte', 'type': 'TIMESTAMP'},
        {'name': 'ingyer', 'type': 'FLOAT'},
        {'name': 'ingmth', 'type': 'FLOAT'},
        {'name': 'ingday', 'type': 'FLOAT'},
        {'name': 'partition_id', 'type': 'INT'},
        {'name': 'pbw_plant_id', 'type': 'INT'},
        {'name': 'pbw_water_id', 'type': 'INT'},
        {'name': 'RecordStatus', 'type': 'STRING'},
        {'name': 'DuplicatedCount', 'type': 'INT'},
        {'name': 'Flag', 'type': 'BOOLEAN'},
        {'name': 'ErrorDescriptions', 'type': 'STRING'},
        {'name': 'CreatedDate', 'type': 'TIMESTAMP'},
        {'name': 'UpdatedDate', 'type': 'TIMESTAMP'},
    ]
   
    
def get_pwa_data_test_untreat_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = f"""
            (untreat_id IN ({values_sql})) AS is_reprocess -- Edit
        """
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH pdtu AS ( -- Edit
    -------------------------------- Main Table Edit --------------------------------
    SELECT
        untreat_id AS untreat_id,
        status_id AS status_id,
        plant_id AS plant_id,
        untreat_date AS untreat_date,
        regexp_replace(untreat_time, '[\\r\\n]', '') AS untreat_time,
        water_id AS water_id,
        untreat_ph AS untreat_ph,
        untreat_ntu AS untreat_ntu,
        untreat_ptco AS untreat_ptco,
        untreat_odor AS untreat_odor,
        untreat_elec AS untreat_elec,
        untreat_do AS untreat_do,
        untreat_mn AS untreat_mn,
        untreat_cr AS untreat_cr,
        untreat_orp AS untreat_orp,
        regexp_replace(untreat_other, '[\\r\\n]', '') AS untreat_other,
        tester_id AS tester_id,
        delete_flag AS delete_flag,
        user_id AS user_id,
        regexp_replace(user_client, '[\\r\\n]', '') AS user_client,
        regexp_replace(user_server, '[\\r\\n]', '') AS user_server,
        user_date AS user_date,
        edit_id AS edit_id,
        regexp_replace(edit_client, '[\\r\\n]', '') AS edit_client,
        regexp_replace(edit_server, '[\\r\\n]', '') AS edit_server,
        edit_date AS edit_date,
        ingdte AS ingdte,
        ingyer AS ingyer,
        ingmth AS ingmth,
        ingday AS ingday,
        partition_id AS partition_id,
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
            PARTITION BY untreat_id -- Edit
        ) AS dup_cnt,
        ROW_NUMBER() OVER (
            PARTITION BY untreat_id -- Edit
            ORDER BY
                ingdte DESC
        ) AS rn
    FROM ois.dbo_pwa_data_test_untreat -- Edit
    WHERE untreat_id IS NOT NULL -- Edit
)
SELECT
	pdtu.*,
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
    pdtu.ingdte AS CreatedDate, -- Edit
    pdtu.ingdte AS UpdatedDate -- Edit
FROM pdtu -- Edit
WHERE pdtu.rn = 1 -- Edit
AND (pdtu.is_reprocess OR pdtu.is_date_match_manual OR pdtu.is_date_match_schedule) -- Edit
"""

def get_pwa_data_test_untreat_staging_schema():
    return [
        {'name': 'untreat_id', 'type': 'INT'},
        {'name': 'status_id', 'type': 'INT'},
        {'name': 'plant_id', 'type': 'INT'},
        {'name': 'untreat_date', 'type': 'TIMESTAMP'},
        {'name': 'untreat_time', 'type': 'STRING'},
        {'name': 'water_id', 'type': 'INT'},
        {'name': 'untreat_ph', 'type': 'FLOAT'},
        {'name': 'untreat_ntu', 'type': 'FLOAT'},
        {'name': 'untreat_ptco', 'type': 'FLOAT'},
        {'name': 'untreat_odor', 'type': 'FLOAT'},
        {'name': 'untreat_elec', 'type': 'FLOAT'},
        {'name': 'untreat_do', 'type': 'FLOAT'},
        {'name': 'untreat_mn', 'type': 'FLOAT'},
        {'name': 'untreat_cr', 'type': 'FLOAT'},
        {'name': 'untreat_orp', 'type': 'FLOAT'},
        {'name': 'untreat_other', 'type': 'STRING'},
        {'name': 'tester_id', 'type': 'INT'},
        {'name': 'delete_flag', 'type': 'BOOLEAN'},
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
        {'name': 'RecordStatus', 'type': 'STRING'},
        {'name': 'DuplicatedCount', 'type': 'INT'},
        {'name': 'Flag', 'type': 'BOOLEAN'},
        {'name': 'ErrorDescriptions', 'type': 'STRING'},
        {'name': 'CreatedDate', 'type': 'TIMESTAMP'},
        {'name': 'UpdatedDate', 'type': 'TIMESTAMP'},
    ]
    
    
def get_pwa_data_product_untreat_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = f"""
            (untreat_id IN ({values_sql})) AS is_reprocess -- Edit
        """
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH pdpu AS ( -- Edit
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
            PARTITION BY untreat_id --Edit
        ) AS dup_cnt,
        ROW_NUMBER() OVER (
            PARTITION BY untreat_id --Edit
            ORDER BY
                COALESCE(UpdatedDate, CreatedDate) DESC
        ) AS rn
    FROM ois.dbo_pwa_data_product_untreat -- Edit
    WHERE untreat_id IS NOT NULL -- Edit
)
SELECT
	pdpu.*,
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
    pdpu.CreatedDate AS CreatedDate, -- Edit / Delete if existed
    pdpu.UpdatedDate AS UpdatedDate -- Edit / Delete if existed
FROM pdpu -- Edit
WHERE pdpu.rn = 1 -- Edit
AND (pdpu.is_reprocess OR pdpu.is_date_match_manual OR pdpu.is_date_match_schedule) -- Edit
"""

def get_pwa_data_product_untreat_staging_schema():
    return [

    ]
    
def get_pwa_data_use_chem_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = f"""
            (menu_id IN ({values_sql})) AS is_reprocess -- Edit
        """
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH pduc AS ( -- Edit
    -------------------------------- Main Table Edit --------------------------------
    SELECT
        use_id AS use_id,
        status_id AS status_id,
        use_date AS use_date,
        plant_id AS plant_id,
        material_id AS material_id,
        use_total AS use_total,
        user_id AS user_id,
        regexp_replace(user_client, '[\\r\\n]', '') AS user_client,
        regexp_replace(user_server, '[\\r\\n]', '') AS user_server,
        user_date AS user_date,
        edit_id AS edit_id,
        regexp_replace(edit_client, '[\\r\\n]', '') AS edit_client,
        regexp_replace(edit_server, '[\\r\\n]', '') AS edit_server,
        edit_date AS edit_date,
        ingdte AS ingdte,
        ingyer AS ingyer,
        ingmth AS ingmth,
        ingday AS ingday,
        partition_id AS partition_id,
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
            PARTITION BY use_id -- Edit
        ) AS dup_cnt,
        ROW_NUMBER() OVER (
            PARTITION BY use_id -- Edit
            ORDER BY
                ingdte DESC
        ) AS rn
    FROM ois.dbo_pwa_data_use_chem -- Edit
    WHERE use_id IS NOT NULL -- Edit
),
prm AS ( -- Edit
    SELECT
        material_id AS prm_material_id, -- Edit
        regexp_replace(material_name, '[\\r\\n]', '') AS prm_material_name, -- Edit
        ROW_NUMBER() OVER (
            PARTITION BY material_id  -- Edit
            ORDER BY ingdte DESC
        ) AS rn
    FROM ois.dbo_pwa_ref_material -- Edit
    WHERE material_id IS NOT NULL
)
SELECT
	pduc.*,
    prm.prm_material_name, -- Edit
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
    pduc.ingdte AS CreatedDate, -- Edit
    pduc.ingdte AS UpdatedDate -- Edit
FROM pduc -- Edit
LEFT JOIN prm ON (pduc.material_id = prm.prm_material_id AND prm.rn = 1) -- Edit
WHERE pduc.rn = 1 -- Edit
AND (pduc.is_reprocess OR pduc.is_date_match_manual OR pduc.is_date_match_schedule) -- Edit
"""

def get_pwa_data_use_chem_staging_schema():
    return [
        {'name': 'use_id', 'type': 'INT'},
        {'name': 'status_id', 'type': 'INT'},
        {'name': 'use_date', 'type': 'TIMESTAMP'},
        {'name': 'plant_id', 'type': 'INT'},
        {'name': 'material_id', 'type': 'INT'},
        {'name': 'use_total', 'type': 'FLOAT'},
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
        {'name': 'prm_material_name', 'type': 'STRING'},
        {'name': 'RecordStatus', 'type': 'STRING'},
        {'name': 'DuplicatedCount', 'type': 'INT'},
        {'name': 'Flag', 'type': 'BOOLEAN'},
        {'name': 'ErrorDescriptions', 'type': 'STRING'},
        {'name': 'CreatedDate', 'type': 'TIMESTAMP'},
        {'name': 'UpdatedDate', 'type': 'TIMESTAMP'},
    ]