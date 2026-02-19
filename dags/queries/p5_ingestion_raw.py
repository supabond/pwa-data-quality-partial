def get_tb_tr_cust_meter_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = f"""
            (id IN ({values_sql})) AS is_reprocess -- Edit
        """
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH ttcm AS ( -- Edit
    -------------------------------- Main Table Edit --------------------------------
    SELECT
        id AS id,
        cust_id AS cust_id,
        mtr_size_id AS mtr_size_id,
        mtr_type_id AS mtr_type_id,
        regexp_replace(meter_no, '[\\r\\n]', '') AS meter_no,
        mtr_brand_id AS mtr_brand_id,
        largemeter_amt AS largemeter_amt,
        house_amt AS house_amt,
        regexp_replace(lb_bgn, '[\\r\\n]', '') AS lb_bgn,
        install_date AS install_date,
        average AS average,
        pipe_size AS pipe_size,
        tap_size AS tap_size,
        tap_amt AS tap_amt,
        regexp_replace(largemeter_no, '[\\r\\n]', '') AS largemeter_no,
        lstmtrcnt AS lstmtrcnt,
        present_meter_count AS present_meter_count,
        duplicate_amt AS duplicate_amt,
        before_amt AS before_amt,
        status_id AS status_id,
        present_meter_date AS present_meter_date,
        mrt_state_id AS mrt_state_id,
        lostwater_unit AS lostwater_unit,
        created_by AS created_by,
        update_by AS update_by,
        update_date AS update_date,
        created_date AS created_date,
        duplicate_vat AS duplicate_vat,
        duplicate_total AS duplicate_total,
        before_vat AS before_vat,
        before_total AS before_total,
        regexp_replace(is_deleted, '[\\r\\n]', '') AS is_deleted,
        tempwater_unit AS tempwater_unit,
        estimate_meter_count AS estimate_meter_count,
        estimate_water_use AS estimate_water_use,
        mtr_state_mm_id AS mtr_state_mm_id,
        regexp_replace(remark, '[\\r\\n]', '') AS remark,
        avg_bkup AS avg_bkup,
        regexp_replace(avg_remark, '[\\r\\n]', '') AS avg_remark,
        regexp_replace(asset_no, '[\\r\\n]', '') AS asset_no,
        --------------------------------End Main Table Edit--------------------------------
        """ + is_reprocess_sql + f""",
        ((
	        Created_Date >= TIMESTAMP '{start_ts}'
		    AND Created_Date < TIMESTAMP '{end_ts}'
		)
		OR
		(
		    Update_Date >= TIMESTAMP '{start_ts}'
		    AND Update_Date <  TIMESTAMP '{end_ts}'
		)) AS is_date_match_manual,
		((
	        Created_Date >= TIMESTAMP '{start_ts_schedule}'
		    AND Created_Date <  TIMESTAMP '{end_ts_schedule}'
		)
		OR
		(
		    Update_Date >= TIMESTAMP '{start_ts_schedule}'
		    AND Update_Date <  TIMESTAMP '{end_ts_schedule}'
		)) AS is_date_match_schedule,
        COUNT(*) OVER (
            PARTITION BY id -- Edit
        ) AS dup_cnt,
        ROW_NUMBER() OVER (
            PARTITION BY id -- Edit
            ORDER BY
                COALESCE(Update_Date, Created_Date) DESC
        ) AS rn
    FROM gisc.cis_tb_tr_cust_meter -- Edit
    WHERE id IS NOT NULL -- Edit
)
SELECT
	ttcm.*,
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
    ttcm.created_date AS CreatedDate, -- Edit
    ttcm.update_date AS UpdatedDate -- Edit
FROM ttcm -- Edit
WHERE ttcm.rn = 1 -- Edit
AND (ttcm.is_reprocess OR ttcm.is_date_match_manual OR ttcm.is_date_match_schedule) -- Edit
"""

def get_tb_tr_cust_meter_staging_schema():
    return [
        {'name': 'id', 'type': 'FLOAT'},
        {'name': 'cust_id', 'type': 'FLOAT'},
        {'name': 'mtr_size_id', 'type': 'FLOAT'},
        {'name': 'mtr_type_id', 'type': 'FLOAT'},
        {'name': 'meter_no', 'type': 'STRING'},
        {'name': 'mtr_brand_id', 'type': 'FLOAT'},
        {'name': 'largemeter_amt', 'type': 'FLOAT'},
        {'name': 'house_amt', 'type': 'FLOAT'},
        {'name': 'lb_bgn', 'type': 'STRING'},
        {'name': 'install_date', 'type': 'TIMESTAMP'},
        {'name': 'average', 'type': 'FLOAT'},
        {'name': 'pipe_size', 'type': 'FLOAT'},
        {'name': 'tap_size', 'type': 'FLOAT'},
        {'name': 'tap_amt', 'type': 'FLOAT'},
        {'name': 'largemeter_no', 'type': 'STRING'},
        {'name': 'lstmtrcnt', 'type': 'INT'},
        {'name': 'present_meter_count', 'type': 'INT'},
        {'name': 'duplicate_amt', 'type': 'FLOAT'},
        {'name': 'before_amt', 'type': 'FLOAT'},
        {'name': 'status_id', 'type': 'FLOAT'},
        {'name': 'present_meter_date', 'type': 'TIMESTAMP'},
        {'name': 'mrt_state_id', 'type': 'FLOAT'},
        {'name': 'lostwater_unit', 'type': 'FLOAT'},
        {'name': 'created_by', 'type': 'FLOAT'},
        {'name': 'update_by', 'type': 'FLOAT'},
        {'name': 'update_date', 'type': 'TIMESTAMP'},
        {'name': 'created_date', 'type': 'TIMESTAMP'},
        {'name': 'duplicate_vat', 'type': 'FLOAT'},
        {'name': 'duplicate_total', 'type': 'FLOAT'},
        {'name': 'before_vat', 'type': 'FLOAT'},
        {'name': 'before_total', 'type': 'FLOAT'},
        {'name': 'is_deleted', 'type': 'STRING'},
        {'name': 'tempwater_unit', 'type': 'FLOAT'},
        {'name': 'estimate_meter_count', 'type': 'FLOAT'},
        {'name': 'estimate_water_use', 'type': 'FLOAT'},
        {'name': 'mtr_state_mm_id', 'type': 'FLOAT'},
        {'name': 'remark', 'type': 'STRING'},
        {'name': 'avg_bkup', 'type': 'FLOAT'},
        {'name': 'avg_remark', 'type': 'STRING'},
        {'name': 'asset_no', 'type': 'STRING'},
        {'name': 'RecordStatus', 'type': 'STRING'},
        {'name': 'DuplicatedCount', 'type': 'INT'},
        {'name': 'Flag', 'type': 'BOOLEAN'},
        {'name': 'ErrorDescriptions', 'type': 'STRING'},
        {'name': 'CreatedDate', 'type': 'TIMESTAMP'},
        {'name': 'UpdatedDate', 'type': 'TIMESTAMP'},
    ]
    
    
def get_tb_tr_debt_trn_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = f"""
            (id IN ({values_sql})) AS is_reprocess -- Edit
        """
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH ttdt AS ( -- Edit
    -------------------------------- Main Table Edit --------------------------------
    SELECT
        id AS id,
        regexp_replace(ba_code, '[\\r\\n]', '') AS ba_code,
        regexp_replace(invoice_no, '[\\r\\n]', '') AS invoice_no,
        regexp_replace(account_page, '[\\r\\n]', '') AS account_page,
        cust_id AS cust_id,
        regexp_replace(invoice_date, '[\\r\\n]', '') AS invoice_date,
        cust_type_id AS cust_type_id,
        cust_type_grp_id AS cust_type_grp_id,
        readmeter_id AS readmeter_id,
        regexp_replace(present_meter_date, '[\\r\\n]', '') AS present_meter_date,
        present_meter_count AS present_meter_count,
        present_water_usg AS present_water_usg,
        normal_water_amt AS normal_water_amt,
        discount_amt AS discount_amt,
        net_water_amt AS net_water_amt,
        service_amt AS service_amt,
        net_water_amt2 AS net_water_amt2,
        vat_amt AS vat_amt,
        total_water_amt AS total_water_amt,
        regexp_replace(is_center, '[\\r\\n]', '') AS is_center,
        regexp_replace(is_wrn_ltt, '[\\r\\n]', '') AS is_wrn_ltt,
        regexp_replace(wrn_ltt_date, '[\\r\\n]', '') AS wrn_ltt_date,
        regexp_replace(last_wrn_ltt_date, '[\\r\\n]', '') AS last_wrn_ltt_date,
        org_cc_id AS org_cc_id,
        old_invoice_id AS old_invoice_id,
        regexp_replace(is_sent_bank, '[\\r\\n]', '') AS is_sent_bank,
        regexp_replace(cancelflag, '[\\r\\n]', '') AS cancelflag,
        created_by AS created_by,
        regexp_replace(created_date, '[\\r\\n]', '') AS created_date,
        updated_by AS updated_by,
        regexp_replace(updated_date, '[\\r\\n]', '') AS updated_date,
        regexp_replace(is_deleted, '[\\r\\n]', '') AS is_deleted,
        org_owner_id AS org_owner_id,
        org_user_id AS org_user_id,
        vat_rate AS vat_rate,
        regexp_replace(cust_code, '[\\r\\n]', '') AS cust_code,
        regexp_replace(cust_name, '[\\r\\n]', '') AS cust_name,
        regexp_replace(cust_address, '[\\r\\n]', '') AS cust_address,
        regexp_replace(cust_zipcode, '[\\r\\n]', '') AS cust_zipcode,
        regexp_replace(bank_date, '[\\r\\n]', '') AS bank_date,
        regexp_replace(barcode, '[\\r\\n]', '') AS barcode,
        regexp_replace(is_print_a4, '[\\r\\n]', '') AS is_print_a4,
        dpt_invoice_id AS dpt_invoice_id,
        regexp_replace(last_meter_date, '[\\r\\n]', '') AS last_meter_date,
        last_meter_count AS last_meter_count,
        duplicate_amt AS duplicate_amt,
        before_amt AS before_amt,
        unpaid_amt AS unpaid_amt,
        regexp_replace(status, '[\\r\\n]', '') AS status,
        regexp_replace(cancel_invoice_date, '[\\r\\n]', '') AS cancel_invoice_date,
        regexp_replace(is_discount, '[\\r\\n]', '') AS is_discount,
        discount_id AS discount_id,
        regexp_replace(discount_name, '[\\r\\n]', '') AS discount_name,
        duplicate_vat AS duplicate_vat,
        duplicate_total AS duplicate_total,
        before_vat AS before_vat,
        before_total AS before_total,
        tempwater_unit AS tempwater_unit,
        regexp_replace(is_print_invoice, '[\\r\\n]', '') AS is_print_invoice,
        regexp_replace(due_date, '[\\r\\n]', '') AS due_date,
        regexp_replace(temp_text, '[\\r\\n]', '') AS temp_text,
        instalment_seq AS instalment_seq,
        total_water_amt_fact AS total_water_amt_fact,
        regexp_replace(cancel_remark, '[\\r\\n]', '') AS cancel_remark,
        count_unpaid AS count_unpaid,
        regexp_replace(status_date, '[\\r\\n]', '') AS status_date,
        large_meter_id AS large_meter_id,
        small_water_usg AS small_water_usg,
        small_discount_amt AS small_discount_amt,
        old_cust_type_id AS old_cust_type_id,
        small_water_amt AS small_water_amt,
        house_amt AS house_amt,
        deduct_amt AS deduct_amt,
        wallet_amt AS wallet_amt,
        wallet_vat AS wallet_vat,
        wallet_total AS wallet_total,
        promo_amt AS promo_amt,
        distemp_amt AS distemp_amt,
        distemp_vat AS distemp_vat,
        distemp_total AS distemp_total,
        regexp_replace(ing_date, '[\\r\\n]', '') AS ing_date,
        ing_year AS ing_year,
        ing_month AS ing_month,
        ing_day AS ing_day,
        regexp_replace(debt_ym, '[\\r\\n]', '') AS debt_ym,
        --------------------------------End Main Table Edit--------------------------------
        """ + is_reprocess_sql + f""",
        ((
	        Created_Date >= '{start_ts}'
		    AND Created_Date <  '{end_ts}'
		)
		OR
		(
		    Updated_Date >= '{start_ts}'
		    AND Updated_Date <  '{end_ts}'
		)) AS is_date_match_manual,
		((
	        Created_Date >= '{start_ts_schedule}'
		    AND Created_Date <  '{end_ts_schedule}'
		)
		OR
		(
		    Updated_Date >= '{start_ts_schedule}'
		    AND Updated_Date <  '{end_ts_schedule}'
		)) AS is_date_match_schedule,
        COUNT(*) OVER (
            PARTITION BY cust_id, debt_ym -- Edit
        ) AS dup_cnt,
        ROW_NUMBER() OVER (
            PARTITION BY id -- Edit
            ORDER BY
                COALESCE(Updated_Date, Created_Date) DESC
        ) AS rn
    FROM bda_lake.bda_cis_tb_tr_debt_trn -- Edit
    WHERE id IS NOT NULL -- Edit
)
SELECT
	ttdt.*,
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
    ttdt.Created_Date AS CreatedDate, -- Edit
    ttdt.Updated_Date AS UpdatedDate -- Edit
FROM ttdt -- Edit
WHERE ttdt.rn = 1 -- Edit
AND (ttdt.is_reprocess OR ttdt.is_date_match_manual OR ttdt.is_date_match_schedule) -- Edit
"""

def get_tb_tr_debt_trn_staging_schema():
    return [
        {'name': 'id', 'type': 'FLOAT'},
        {'name': 'ba_code', 'type': 'STRING'},
        {'name': 'invoice_no', 'type': 'STRING'},
        {'name': 'account_page', 'type': 'STRING'},
        {'name': 'cust_id', 'type': 'FLOAT'},
        {'name': 'invoice_date', 'type': 'STRING'},
        {'name': 'cust_type_id', 'type': 'FLOAT'},
        {'name': 'cust_type_grp_id', 'type': 'FLOAT'},
        {'name': 'readmeter_id', 'type': 'FLOAT'},
        {'name': 'present_meter_date', 'type': 'STRING'},
        {'name': 'present_meter_count', 'type': 'FLOAT'},
        {'name': 'present_water_usg', 'type': 'FLOAT'},
        {'name': 'normal_water_amt', 'type': 'FLOAT'},
        {'name': 'discount_amt', 'type': 'FLOAT'},
        {'name': 'net_water_amt', 'type': 'FLOAT'},
        {'name': 'service_amt', 'type': 'FLOAT'},
        {'name': 'net_water_amt2', 'type': 'FLOAT'},
        {'name': 'vat_amt', 'type': 'FLOAT'},
        {'name': 'total_water_amt', 'type': 'FLOAT'},
        {'name': 'is_center', 'type': 'STRING'},
        {'name': 'is_wrn_ltt', 'type': 'STRING'},
        {'name': 'wrn_ltt_date', 'type': 'STRING'},
        {'name': 'last_wrn_ltt_date', 'type': 'STRING'},
        {'name': 'org_cc_id', 'type': 'FLOAT'},
        {'name': 'old_invoice_id', 'type': 'FLOAT'},
        {'name': 'is_sent_bank', 'type': 'STRING'},
        {'name': 'cancelflag', 'type': 'STRING'},
        {'name': 'created_by', 'type': 'FLOAT'},
        {'name': 'created_date', 'type': 'STRING'},
        {'name': 'updated_by', 'type': 'FLOAT'},
        {'name': 'updated_date', 'type': 'STRING'},
        {'name': 'is_deleted', 'type': 'STRING'},
        {'name': 'org_owner_id', 'type': 'FLOAT'},
        {'name': 'org_user_id', 'type': 'FLOAT'},
        {'name': 'vat_rate', 'type': 'FLOAT'},
        {'name': 'cust_code', 'type': 'STRING'},
        {'name': 'cust_name', 'type': 'STRING'},
        {'name': 'cust_address', 'type': 'STRING'},
        {'name': 'cust_zipcode', 'type': 'STRING'},
        {'name': 'bank_date', 'type': 'STRING'},
        {'name': 'barcode', 'type': 'STRING'},
        {'name': 'is_print_a4', 'type': 'STRING'},
        {'name': 'dpt_invoice_id', 'type': 'FLOAT'},
        {'name': 'last_meter_date', 'type': 'STRING'},
        {'name': 'last_meter_count', 'type': 'FLOAT'},
        {'name': 'duplicate_amt', 'type': 'FLOAT'},
        {'name': 'before_amt', 'type': 'FLOAT'},
        {'name': 'unpaid_amt', 'type': 'FLOAT'},
        {'name': 'status', 'type': 'STRING'},
        {'name': 'cancel_invoice_date', 'type': 'STRING'},
        {'name': 'is_discount', 'type': 'STRING'},
        {'name': 'discount_id', 'type': 'FLOAT'},
        {'name': 'discount_name', 'type': 'STRING'},
        {'name': 'duplicate_vat', 'type': 'FLOAT'},
        {'name': 'duplicate_total', 'type': 'FLOAT'},
        {'name': 'before_vat', 'type': 'FLOAT'},
        {'name': 'before_total', 'type': 'FLOAT'},
        {'name': 'tempwater_unit', 'type': 'FLOAT'},
        {'name': 'is_print_invoice', 'type': 'STRING'},
        {'name': 'due_date', 'type': 'STRING'},
        {'name': 'temp_text', 'type': 'STRING'},
        {'name': 'instalment_seq', 'type': 'FLOAT'},
        {'name': 'total_water_amt_fact', 'type': 'FLOAT'},
        {'name': 'cancel_remark', 'type': 'STRING'},
        {'name': 'count_unpaid', 'type': 'FLOAT'},
        {'name': 'status_date', 'type': 'STRING'},
        {'name': 'large_meter_id', 'type': 'FLOAT'},
        {'name': 'small_water_usg', 'type': 'FLOAT'},
        {'name': 'small_discount_amt', 'type': 'FLOAT'},
        {'name': 'old_cust_type_id', 'type': 'FLOAT'},
        {'name': 'small_water_amt', 'type': 'FLOAT'},
        {'name': 'house_amt', 'type': 'FLOAT'},
        {'name': 'deduct_amt', 'type': 'FLOAT'},
        {'name': 'wallet_amt', 'type': 'FLOAT'},
        {'name': 'wallet_vat', 'type': 'FLOAT'},
        {'name': 'wallet_total', 'type': 'FLOAT'},
        {'name': 'promo_amt', 'type': 'FLOAT'},
        {'name': 'distemp_amt', 'type': 'FLOAT'},
        {'name': 'distemp_vat', 'type': 'FLOAT'},
        {'name': 'distemp_total', 'type': 'FLOAT'},
        {'name': 'ing_date', 'type': 'STRING'},
        {'name': 'ing_year', 'type': 'FLOAT'},
        {'name': 'ing_month', 'type': 'FLOAT'},
        {'name': 'ing_day', 'type': 'FLOAT'},
        {'name': 'debt_ym', 'type': 'STRING'},
        {'name': 'RecordStatus', 'type': 'STRING'},
        {'name': 'DuplicatedCount', 'type': 'INT'},
        {'name': 'Flag', 'type': 'BOOLEAN'},
        {'name': 'ErrorDescriptions', 'type': 'STRING'},
        {'name': 'CreatedDate', 'type': 'TIMESTAMP'},
        {'name': 'UpdatedDate', 'type': 'TIMESTAMP'},
    ]
    
    
    
def get_tb_rp_water_contract_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = f"""
            (id IN ({values_sql})) AS is_reprocess -- Edit
        """
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH trwc AS ( -- Edit
    -------------------------------- Main Table Edit --------------------------------
    SELECT
        id AS id,
        address_id AS address_id,
        cust_id AS cust_id,
        org_id AS org_id,
        regexp_replace(district_id, '[\\r\\n]', '') AS district_id,
        regexp_replace(amphur_id, '[\\r\\n]', '') AS amphur_id,
        regexp_replace(province_id, '[\\r\\n]', '') AS province_id,
        regexp_replace(cust_surname, '[\\r\\n]', '') AS cust_surname,
        regexp_replace(cust_title, '[\\r\\n]', '') AS cust_title,
        regexp_replace(cust_name, '[\\r\\n]', '') AS cust_name,
        regexp_replace(org_name, '[\\r\\n]', '') AS org_name,
        regexp_replace(address_no, '[\\r\\n]', '') AS address_no,
        regexp_replace(card_id, '[\\r\\n]', '') AS card_id,
        regexp_replace(soi, '[\\r\\n]', '') AS soi,
        regexp_replace(road, '[\\r\\n]', '') AS road,
        regexp_replace(is_deleted, '[\\r\\n]', '') AS is_deleted,
        created_by AS created_by,
        regexp_replace(created_date, '[\\r\\n]', '') AS created_date,
        updated_by AS updated_by,
        regexp_replace(updated_date, '[\\r\\n]', '') AS updated_date,
        org_owner_id AS org_owner_id,
        org_user_id AS org_user_id,
        regexp_replace(status, '[\\r\\n]', '') AS status,
        regexp_replace(remove_date, '[\\r\\n]', '') AS remove_date,
        regexp_replace(contracno, '[\\r\\n]', '') AS contracno,
        regexp_replace(contract_date, '[\\r\\n]', '') AS contract_date,
        --------------------------------End Main Table Edit--------------------------------
        """ + is_reprocess_sql + f""",
        ((
	        Created_Date >= '{start_ts}'
		    AND Created_Date <  '{end_ts}'
		)
		OR
		(
		    Updated_Date >= '{start_ts}'
		    AND Updated_Date <  '{end_ts}'
		)) AS is_date_match_manual,
		((
	        Created_Date >= '{start_ts_schedule}'
		    AND Created_Date <  '{end_ts_schedule}'
		)
		OR
		(
		    Updated_Date >= '{start_ts_schedule}'
		    AND Updated_Date <  '{end_ts_schedule}'
		)) AS is_date_match_schedule,
        COUNT(*) OVER (
            PARTITION BY id -- Edit
        ) AS dup_cnt,
        ROW_NUMBER() OVER (
            PARTITION BY id -- Edit
            ORDER BY
                COALESCE(Updated_Date, Created_Date) DESC
        ) AS rn
    FROM bda_lake.bda_cis_tb_rp_water_contract -- Edit
    WHERE id IS NOT NULL -- Edit
)
SELECT
	trwc.*,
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
    trwc.created_date AS CreatedDate, -- Edit
    trwc.updated_date AS UpdatedDate -- Edit
FROM trwc -- Edit
WHERE trwc.rn = 1 -- Edit
AND (trwc.is_reprocess OR trwc.is_date_match_manual OR trwc.is_date_match_schedule) -- Edit
"""

def get_tb_rp_water_contract_staging_schema():
    return [
        {'name': 'id', 'type': 'FLOAT'},
        {'name': 'address_id', 'type': 'FLOAT'},
        {'name': 'cust_id', 'type': 'FLOAT'},
        {'name': 'org_id', 'type': 'FLOAT'},
        {'name': 'district_id', 'type': 'STRING'},
        {'name': 'amphur_id', 'type': 'STRING'},
        {'name': 'province_id', 'type': 'STRING'},
        {'name': 'cust_surname', 'type': 'STRING'},
        {'name': 'cust_title', 'type': 'STRING'},
        {'name': 'cust_name', 'type': 'STRING'},
        {'name': 'org_name', 'type': 'STRING'},
        {'name': 'address_no', 'type': 'STRING'},
        {'name': 'card_id', 'type': 'STRING'},
        {'name': 'soi', 'type': 'STRING'},
        {'name': 'road', 'type': 'STRING'},
        {'name': 'is_deleted', 'type': 'STRING'},
        {'name': 'created_by', 'type': 'FLOAT'},
        {'name': 'created_date', 'type': 'STRING'},
        {'name': 'updated_by', 'type': 'FLOAT'},
        {'name': 'updated_date', 'type': 'STRING'},
        {'name': 'org_owner_id', 'type': 'FLOAT'},
        {'name': 'org_user_id', 'type': 'FLOAT'},
        {'name': 'status', 'type': 'STRING'},
        {'name': 'remove_date', 'type': 'STRING'},
        {'name': 'contracno', 'type': 'STRING'},
        {'name': 'contract_date', 'type': 'STRING'},
        {'name': 'RecordStatus', 'type': 'STRING'},
        {'name': 'DuplicatedCount', 'type': 'INT'},
        {'name': 'Flag', 'type': 'BOOLEAN'},
        {'name': 'ErrorDescriptions', 'type': 'STRING'},
        {'name': 'CreatedDate', 'type': 'TIMESTAMP'},
        {'name': 'UpdatedDate', 'type': 'TIMESTAMP'},
    ]
    

def get_tb_tr_customer_inf_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = f"""
            (id IN ({values_sql})) AS is_reprocess -- Edit
        """
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH tlu AS ( -- Edit
    SELECT
        id AS tb_lt_usetype_id -- Edit
    FROM gisc.cis_tb_lt_usetype -- Edit
    WHERE id IS NOT NULL
),
ttci AS ( -- Edit
    -------------------------------- Main Table Edit --------------------------------
    SELECT
        id AS id,
        regexp_replace(cus_code, '[\\r\\n]', '') AS cus_code,
        cus_type_id AS cus_type_id,
        regexp_replace(status, '[\\r\\n]', '') AS status,
        regexp_replace(install_cus_title, '[\\r\\n]', '') AS install_cus_title,
        regexp_replace(install_cus_name, '[\\r\\n]', '') AS install_cus_name,
        regexp_replace(install_cus_surname, '[\\r\\n]', '') AS install_cus_surname,
        regexp_replace(card_id, '[\\r\\n]', '') AS card_id,
        card_bgn AS card_bgn,
        card_expire AS card_expire,
        birthdate AS birthdate,
        regexp_replace(career, '[\\r\\n]', '') AS career,
        regexp_replace(dpt_id, '[\\r\\n]', '') AS dpt_id,
        dpt_subject AS dpt_subject,
        dpt_expire AS dpt_expire,
        dpt_bgn AS dpt_bgn,
        org_owner_id AS org_owner_id,
        regexp_replace(is_deleted, '[\\r\\n]', '') AS is_deleted,
        updated_by AS updated_by,
        created_date AS created_date,
        created_by AS created_by,
        org_user_id AS org_user_id,
        bgn_date AS bgn_date,
        regexp_replace(install_type, '[\\r\\n]', '') AS install_type,
        regexp_replace(contracno, '[\\r\\n]', '') AS contracno,
        lstlvmtrdt AS lstlvmtrdt,
        regexp_replace(oldcustno, '[\\r\\n]', '') AS oldcustno,
        proj_id AS proj_id,
        org_cc_id AS org_cc_id,
        regexp_replace(taxinvo, '[\\r\\n]', '') AS taxinvo,
        taxinvodt AS taxinvodt,
        regexp_replace(dbnoteno, '[\\r\\n]', '') AS dbnoteno,
        regexp_replace(ref_doc, '[\\r\\n]', '') AS ref_doc,
        garuntamt AS garuntamt,
        garunttax AS garunttax,
        meter_route_id AS meter_route_id,
        regexp_replace(is_center, '[\\r\\n]', '') AS is_center,
        regexp_replace(corporate_no, '[\\r\\n]', '') AS corporate_no,
        updated_date AS updated_date,
        regexp_replace(bank_type, '[\\r\\n]', '') AS bank_type,
        bank_id AS bank_id,
        regexp_replace(bank_account_no, '[\\r\\n]', '') AS bank_account_no,
        regexp_replace(bank_account_name, '[\\r\\n]', '') AS bank_account_name,
        regexp_replace(bank_account_type, '[\\r\\n]', '') AS bank_account_type,
        regexp_replace(is_paid_bank, '[\\r\\n]', '') AS is_paid_bank,
        regexp_replace(is_post, '[\\r\\n]', '') AS is_post,
        subbank_id AS subbank_id,
        meter_route_seq AS meter_route_seq,
        regexp_replace(pay_type, '[\\r\\n]', '') AS pay_type,
        regexp_replace(is_head_dpt, '[\\r\\n]', '') AS is_head_dpt,
        regexp_replace(person_type, '[\\r\\n]', '') AS person_type,
        pay_dpt_id AS pay_dpt_id,
        regexp_replace(is_print, '[\\r\\n]', '') AS is_print,
        regexp_replace(cust_status, '[\\r\\n]', '') AS cust_status,
        regexp_replace(email, '[\\r\\n]', '') AS email,
        contrac_id AS contrac_id,
        dpt_cust_id AS dpt_cust_id,
        rqfinishdate AS rqfinishdate,
        garuntnet AS garuntnet,
        regexp_replace(restore, '[\\r\\n]', '') AS restore,
        regexp_replace(tax_no, '[\\r\\n]', '') AS tax_no,
        calculate_type_id AS calculate_type_id,
        regexp_replace(dpt_position, '[\\r\\n]', '') AS dpt_position,
        is_center_updated_by AS is_center_updated_by,
        regexp_replace(subbank_name, '[\\r\\n]', '') AS subbank_name,
        paidoff_date AS paidoff_date,
        regexp_replace(is_center_inv, '[\\r\\n]', '') AS is_center_inv,
        regexp_replace(branch_order, '[\\r\\n]', '') AS branch_order,
        regexp_replace(card_id_tmp, '[\\r\\n]', '') AS card_id_tmp,
        regexp_replace(corporate_no_tmp, '[\\r\\n]', '') AS corporate_no_tmp,
        regexp_replace(branch_order_tmp, '[\\r\\n]', '') AS branch_order_tmp,
        old_cus_type_id AS old_cus_type_id,
        chg_cctr_date_in AS chg_cctr_date_in,
        chg_cctr_date_out AS chg_cctr_date_out,
        regexp_replace(pwa_flag, '[\\r\\n]', '') AS pwa_flag,
        --------------------------------End Main Table Edit--------------------------------
        """ + is_reprocess_sql + f""",
        ((
	        Created_Date >= TIMESTAMP '{start_ts}'
		    AND Created_Date < TIMESTAMP '{end_ts}'
		)
		OR
		(
		    Updated_Date >= TIMESTAMP '{start_ts}'
		    AND Updated_Date <  TIMESTAMP '{end_ts}'
		)) AS is_date_match_manual,
		((
	        Created_Date >= TIMESTAMP '{start_ts_schedule}'
		    AND Created_Date <  TIMESTAMP '{end_ts_schedule}'
		)
		OR
		(
		    Updated_Date >= TIMESTAMP '{start_ts_schedule}'
		    AND Updated_Date <  TIMESTAMP '{end_ts_schedule}'
		)) AS is_date_match_schedule,
        COUNT(*) OVER (
            PARTITION BY id -- Edit
        ) AS dup_cnt,
        ROW_NUMBER() OVER (
            PARTITION BY id -- Edit
            ORDER BY
                COALESCE(Updated_Date, Created_Date) DESC
        ) AS rn
    FROM gisc.cis_tb_tr_customer_inf -- Edit
    WHERE id IS NOT NULL -- Edit
)
SELECT
	ttci.*,
    tlu.tb_lt_usetype_id, -- Edit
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
    ttci.created_date AS CreatedDate, -- Edit
    ttci.updated_date AS UpdatedDate -- Edit
FROM ttci -- Edit
LEFT JOIN tlu ON ttci.cus_type_id = tlu.tb_lt_usetype_id -- Edit
WHERE ttci.rn = 1 -- Edit
AND (ttci.is_reprocess OR ttci.is_date_match_manual OR ttci.is_date_match_schedule) -- Edit
"""

def get_tb_tr_customer_inf_staging_schema():
    return [
        {'name': 'id', 'type': 'BIGINT'},
        {'name': 'cus_code', 'type': 'STRING'},
        {'name': 'cus_type_id', 'type': 'FLOAT'},
        {'name': 'status', 'type': 'STRING'},
        {'name': 'install_cus_title', 'type': 'STRING'},
        {'name': 'install_cus_name', 'type': 'STRING'},
        {'name': 'install_cus_surname', 'type': 'STRING'},
        {'name': 'card_id', 'type': 'STRING'},
        {'name': 'card_bgn', 'type': 'TIMESTAMP'},
        {'name': 'card_expire', 'type': 'TIMESTAMP'},
        {'name': 'birthdate', 'type': 'TIMESTAMP'},
        {'name': 'career', 'type': 'STRING'},
        {'name': 'dpt_id', 'type': 'STRING'},
        {'name': 'dpt_subject', 'type': 'FLOAT'},
        {'name': 'dpt_expire', 'type': 'TIMESTAMP'},
        {'name': 'dpt_bgn', 'type': 'TIMESTAMP'},
        {'name': 'org_owner_id', 'type': 'FLOAT'},
        {'name': 'is_deleted', 'type': 'STRING'},
        {'name': 'updated_by', 'type': 'FLOAT'},
        {'name': 'created_date', 'type': 'TIMESTAMP'},
        {'name': 'created_by', 'type': 'FLOAT'},
        {'name': 'org_user_id', 'type': 'FLOAT'},
        {'name': 'bgn_date', 'type': 'TIMESTAMP'},
        {'name': 'install_type', 'type': 'STRING'},
        {'name': 'contracno', 'type': 'STRING'},
        {'name': 'lstlvmtrdt', 'type': 'TIMESTAMP'},
        {'name': 'oldcustno', 'type': 'STRING'},
        {'name': 'proj_id', 'type': 'FLOAT'},
        {'name': 'org_cc_id', 'type': 'FLOAT'},
        {'name': 'taxinvo', 'type': 'STRING'},
        {'name': 'taxinvodt', 'type': 'TIMESTAMP'},
        {'name': 'dbnoteno', 'type': 'STRING'},
        {'name': 'ref_doc', 'type': 'STRING'},
        {'name': 'garuntamt', 'type': 'FLOAT'},
        {'name': 'garunttax', 'type': 'FLOAT'},
        {'name': 'meter_route_id', 'type': 'FLOAT'},
        {'name': 'is_center', 'type': 'STRING'},
        {'name': 'corporate_no', 'type': 'STRING'},
        {'name': 'updated_date', 'type': 'TIMESTAMP'},
        {'name': 'bank_type', 'type': 'STRING'},
        {'name': 'bank_id', 'type': 'FLOAT'},
        {'name': 'bank_account_no', 'type': 'STRING'},
        {'name': 'bank_account_name', 'type': 'STRING'},
        {'name': 'bank_account_type', 'type': 'STRING'},
        {'name': 'is_paid_bank', 'type': 'STRING'},
        {'name': 'is_post', 'type': 'STRING'},
        {'name': 'subbank_id', 'type': 'FLOAT'},
        {'name': 'meter_route_seq', 'type': 'INT'},
        {'name': 'pay_type', 'type': 'STRING'},
        {'name': 'is_head_dpt', 'type': 'STRING'},
        {'name': 'person_type', 'type': 'STRING'},
        {'name': 'pay_dpt_id', 'type': 'FLOAT'},
        {'name': 'is_print', 'type': 'STRING'},
        {'name': 'cust_status', 'type': 'STRING'},
        {'name': 'email', 'type': 'STRING'},
        {'name': 'contrac_id', 'type': 'FLOAT'},
        {'name': 'dpt_cust_id', 'type': 'FLOAT'},
        {'name': 'rqfinishdate', 'type': 'TIMESTAMP'},
        {'name': 'garuntnet', 'type': 'FLOAT'},
        {'name': 'restore', 'type': 'STRING'},
        {'name': 'tax_no', 'type': 'STRING'},
        {'name': 'calculate_type_id', 'type': 'FLOAT'},
        {'name': 'dpt_position', 'type': 'STRING'},
        {'name': 'is_center_updated_by', 'type': 'FLOAT'},
        {'name': 'subbank_name', 'type': 'STRING'},
        {'name': 'paidoff_date', 'type': 'TIMESTAMP'},
        {'name': 'is_center_inv', 'type': 'STRING'},
        {'name': 'branch_order', 'type': 'STRING'},
        {'name': 'card_id_tmp', 'type': 'STRING'},
        {'name': 'corporate_no_tmp', 'type': 'STRING'},
        {'name': 'branch_order_tmp', 'type': 'STRING'},
        {'name': 'old_cus_type_id', 'type': 'FLOAT'},
        {'name': 'chg_cctr_date_in', 'type': 'TIMESTAMP'},
        {'name': 'chg_cctr_date_out', 'type': 'TIMESTAMP'},
        {'name': 'pwa_flag', 'type': 'STRING'},
        {'name': 'tb_lt_usetype_id', 'type': 'INT'},
        {'name': 'RecordStatus', 'type': 'STRING'},
        {'name': 'DuplicatedCount', 'type': 'INT'},
        {'name': 'Flag', 'type': 'BOOLEAN'},
        {'name': 'ErrorDescriptions', 'type': 'STRING'},
        {'name': 'CreatedDate', 'type': 'TIMESTAMP'},
        {'name': 'UpdatedDate', 'type': 'TIMESTAMP'},
    ]
  
    
def get_tb_tr_water_bill_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = f"""
            (id IN ({values_sql})) AS is_reprocess -- Edit
        """
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH ttwb AS ( -- Edit
    -------------------------------- Main Table Edit --------------------------------
    SELECT
        id AS id,
        regexp_replace(org_owner_code, '[\\r\\n]', '') AS org_owner_code,
        regexp_replace(org_owner_name, '[\\r\\n]', '') AS org_owner_name,
        cust_id AS cust_id,
        regexp_replace(cust_code, '[\\r\\n]', '') AS cust_code,
        regexp_replace(cust_name, '[\\r\\n]', '') AS cust_name,
        regexp_replace(cust_address, '[\\r\\n]', '') AS cust_address,
        regexp_replace(route_code, '[\\r\\n]', '') AS route_code,
        regexp_replace(account_page, '[\\r\\n]', '') AS account_page,
        regexp_replace(present_meter_date, '[\\r\\n]', '') AS present_meter_date,
        present_meter_count AS present_meter_count,
        present_water_usg AS present_water_usg,
        normal_water_amt AS normal_water_amt,
        discount_amt AS discount_amt,
        net_water_amt AS net_water_amt,
        service_amt AS service_amt,
        net_water_amt2 AS net_water_amt2,
        vat_amt AS vat_amt,
        total_water_amt AS total_water_amt,
        regexp_replace(paid_date, '[\\r\\n]', '') AS paid_date,
        regexp_replace(doc_no, '[\\r\\n]', '') AS doc_no,
        paid_money AS paid_money,
        paid_cheque AS paid_cheque,
        paid_amt AS paid_amt,
        invoice_id AS invoice_id,
        regexp_replace(water_bill_no, '[\\r\\n]', '') AS water_bill_no,
        regexp_replace(is_center, '[\\r\\n]', '') AS is_center,
        regexp_replace(paid_channel, '[\\r\\n]', '') AS paid_channel,
        regexp_replace(is_before_paid, '[\\r\\n]', '') AS is_before_paid,
        regexp_replace(is_paid_cut, '[\\r\\n]', '') AS is_paid_cut,
        regexp_replace(remark, '[\\r\\n]', '') AS remark,
        created_by AS created_by,
        regexp_replace(created_date, '[\\r\\n]', '') AS created_date,
        cancel_by AS cancel_by,
        regexp_replace(cancel_date, '[\\r\\n]', '') AS cancel_date,
        org_owner_id AS org_owner_id,
        org_user_id AS org_user_id,
        org_cc_id AS org_cc_id,
        regexp_replace(doc_date, '[\\r\\n]', '') AS doc_date,
        regexp_replace(is_cancel, '[\\r\\n]', '') AS is_cancel,
        regexp_replace(cancel_reason, '[\\r\\n]', '') AS cancel_reason,
        remain_amt AS remain_amt,
        dpt_id AS dpt_id,
        regexp_replace(org_cc_code, '[\\r\\n]', '') AS org_cc_code,
        regexp_replace(org_cc_name, '[\\r\\n]', '') AS org_cc_name,
        old_water_bill_id AS old_water_bill_id,
        vat_rate AS vat_rate,
        updated_by AS updated_by,
        regexp_replace(updated_date, '[\\r\\n]', '') AS updated_date,
        regexp_replace(bank_acc_no, '[\\r\\n]', '') AS bank_acc_no,
        regexp_replace(invoice_no, '[\\r\\n]', '') AS invoice_no,
        duplicate_amt AS duplicate_amt,
        before_amt AS before_amt,
        regexp_replace(use_name, '[\\r\\n]', '') AS use_name,
        regexp_replace(last_meter_date, '[\\r\\n]', '') AS last_meter_date,
        last_meter_count AS last_meter_count,
        regexp_replace(gfmis_code, '[\\r\\n]', '') AS gfmis_code,
        regexp_replace(money_flag, '[\\r\\n]', '') AS money_flag,
        total_net_amt AS total_net_amt,
        total_vat_amt AS total_vat_amt,
        event_id AS event_id,
        dpt_code AS dpt_code,
        deduct_amt AS deduct_amt,
        wallet_total AS wallet_total,
        regexp_replace(is_etax, '[\\r\\n]', '') AS is_etax,
        regexp_replace(ing_date, '[\\r\\n]', '') AS ing_date,
        ing_year AS ing_year,
        ing_month AS ing_month,
        ing_day AS ing_day,
        regexp_replace(debt_ym, '[\\r\\n]', '') AS debt_ym,
        --------------------------------End Main Table Edit--------------------------------
        """ + is_reprocess_sql + f""",
        ((
	        Created_Date >= '{start_ts}'
		    AND Created_Date <  '{end_ts}'
		)
		OR
		(
		    Updated_Date >= '{start_ts}'
		    AND Updated_Date <  '{end_ts}'
		)) AS is_date_match_manual,
		((
	        Created_Date >= '{start_ts_schedule}'
		    AND Created_Date <  '{end_ts_schedule}'
		)
		OR
		(
		    Updated_Date >= '{start_ts_schedule}'
		    AND Updated_Date <  '{end_ts_schedule}'
		)) AS is_date_match_schedule,
        COUNT(*) OVER (
            PARTITION BY id -- Edit
        ) AS dup_cnt,
        ROW_NUMBER() OVER (
            PARTITION BY id -- Edit
            ORDER BY
                COALESCE(Updated_Date, Created_Date) DESC
        ) AS rn
    FROM bda_lake.bda_cis_tb_tr_water_bill -- Edit
    WHERE id IS NOT NULL -- Edit
)
SELECT
	ttwb.*,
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
    ttwb.created_date AS CreatedDate, -- Edit
    ttwb.updated_date AS UpdatedDate -- Edit
FROM ttwb -- Edit
WHERE ttwb.rn = 1 -- Edit
AND (ttwb.is_reprocess OR ttwb.is_date_match_manual OR ttwb.is_date_match_schedule) -- Edit
"""

def get_tb_tr_water_bill_staging_schema():
    return [
        {'name': 'id', 'type': 'FLOAT'},
        {'name': 'org_owner_code', 'type': 'STRING'},
        {'name': 'org_owner_name', 'type': 'STRING'},
        {'name': 'cust_id', 'type': 'FLOAT'},
        {'name': 'cust_code', 'type': 'STRING'},
        {'name': 'cust_name', 'type': 'STRING'},
        {'name': 'cust_address', 'type': 'STRING'},
        {'name': 'route_code', 'type': 'STRING'},
        {'name': 'account_page', 'type': 'STRING'},
        {'name': 'present_meter_date', 'type': 'STRING'},
        {'name': 'present_meter_count', 'type': 'FLOAT'},
        {'name': 'present_water_usg', 'type': 'FLOAT'},
        {'name': 'normal_water_amt', 'type': 'FLOAT'},
        {'name': 'discount_amt', 'type': 'FLOAT'},
        {'name': 'net_water_amt', 'type': 'FLOAT'},
        {'name': 'service_amt', 'type': 'FLOAT'},
        {'name': 'net_water_amt2', 'type': 'FLOAT'},
        {'name': 'vat_amt', 'type': 'FLOAT'},
        {'name': 'total_water_amt', 'type': 'FLOAT'},
        {'name': 'paid_date', 'type': 'STRING'},
        {'name': 'doc_no', 'type': 'STRING'},
        {'name': 'paid_money', 'type': 'FLOAT'},
        {'name': 'paid_cheque', 'type': 'FLOAT'},
        {'name': 'paid_amt', 'type': 'FLOAT'},
        {'name': 'invoice_id', 'type': 'FLOAT'},
        {'name': 'water_bill_no', 'type': 'STRING'},
        {'name': 'is_center', 'type': 'STRING'},
        {'name': 'paid_channel', 'type': 'STRING'},
        {'name': 'is_before_paid', 'type': 'STRING'},
        {'name': 'is_paid_cut', 'type': 'STRING'},
        {'name': 'remark', 'type': 'STRING'},
        {'name': 'created_by', 'type': 'FLOAT'},
        {'name': 'created_date', 'type': 'STRING'},
        {'name': 'cancel_by', 'type': 'FLOAT'},
        {'name': 'cancel_date', 'type': 'STRING'},
        {'name': 'org_owner_id', 'type': 'FLOAT'},
        {'name': 'org_user_id', 'type': 'FLOAT'},
        {'name': 'org_cc_id', 'type': 'FLOAT'},
        {'name': 'doc_date', 'type': 'STRING'},
        {'name': 'is_cancel', 'type': 'STRING'},
        {'name': 'cancel_reason', 'type': 'STRING'},
        {'name': 'remain_amt', 'type': 'FLOAT'},
        {'name': 'dpt_id', 'type': 'FLOAT'},
        {'name': 'org_cc_code', 'type': 'STRING'},
        {'name': 'org_cc_name', 'type': 'STRING'},
        {'name': 'old_water_bill_id', 'type': 'FLOAT'},
        {'name': 'vat_rate', 'type': 'FLOAT'},
        {'name': 'updated_by', 'type': 'FLOAT'},
        {'name': 'updated_date', 'type': 'STRING'},
        {'name': 'bank_acc_no', 'type': 'STRING'},
        {'name': 'invoice_no', 'type': 'STRING'},
        {'name': 'duplicate_amt', 'type': 'FLOAT'},
        {'name': 'before_amt', 'type': 'FLOAT'},
        {'name': 'use_name', 'type': 'STRING'},
        {'name': 'last_meter_date', 'type': 'STRING'},
        {'name': 'last_meter_count', 'type': 'FLOAT'},
        {'name': 'gfmis_code', 'type': 'STRING'},
        {'name': 'money_flag', 'type': 'STRING'},
        {'name': 'total_net_amt', 'type': 'FLOAT'},
        {'name': 'total_vat_amt', 'type': 'FLOAT'},
        {'name': 'event_id', 'type': 'FLOAT'},
        {'name': 'dpt_code', 'type': 'FLOAT'},
        {'name': 'deduct_amt', 'type': 'FLOAT'},
        {'name': 'wallet_total', 'type': 'FLOAT'},
        {'name': 'is_etax', 'type': 'STRING'},
        {'name': 'ing_date', 'type': 'STRING'},
        {'name': 'ing_year', 'type': 'FLOAT'},
        {'name': 'ing_month', 'type': 'FLOAT'},
        {'name': 'ing_day', 'type': 'FLOAT'},
        {'name': 'debt_ym', 'type': 'STRING'},
        {'name': 'RecordStatus', 'type': 'STRING'},
        {'name': 'DuplicatedCount', 'type': 'INT'},
        {'name': 'Flag', 'type': 'BOOLEAN'},
        {'name': 'ErrorDescriptions', 'type': 'STRING'},
        {'name': 'CreatedDate', 'type': 'TIMESTAMP'},
        {'name': 'UpdatedDate', 'type': 'TIMESTAMP'},
    ]
    
    
def get_tb_tr_customer_revenue_ingestion_query(start_ts, end_ts, start_ts_schedule, end_ts_schedule, reprocess_list):

    if reprocess_list: # Edit
        values_sql = ", ".join(
            str(row[0]) for row in reprocess_list
        )
        is_reprocess_sql = f"""
            (id IN ({values_sql})) AS is_reprocess -- Edit
        """
    else:
        is_reprocess_sql = """FALSE AS is_reprocess"""
    return f"""
WITH ttcr AS ( -- Edit
    -------------------------------- Main Table Edit --------------------------------
    SELECT
        id AS id,
        req_id AS req_id,
        regexp_replace(doc_no, '[\\r\\n]', '') AS doc_no,
        regexp_replace(doc_date, '[\\r\\n]', '') AS doc_date,
        regexp_replace(org_owner_code, '[\\r\\n]', '') AS org_owner_code,
        regexp_replace(org_owner_name, '[\\r\\n]', '') AS org_owner_name,
        org_cc_id AS org_cc_id,
        regexp_replace(org_cc_code, '[\\r\\n]', '') AS org_cc_code,
        regexp_replace(org_cc_name, '[\\r\\n]', '') AS org_cc_name,
        cust_id AS cust_id,
        regexp_replace(cust_code, '[\\r\\n]', '') AS cust_code,
        regexp_replace(cust_name, '[\\r\\n]', '') AS cust_name,
        regexp_replace(cust_address, '[\\r\\n]', '') AS cust_address,
        regexp_replace(meter_size, '[\\r\\n]', '') AS meter_size,
        regexp_replace(cust_revenue_no, '[\\r\\n]', '') AS cust_revenue_no,
        regexp_replace(paid_date, '[\\r\\n]', '') AS paid_date,
        revenue_type_id AS revenue_type_id,
        regexp_replace(revenue_type_name, '[\\r\\n]', '') AS revenue_type_name,
        revenue_amt AS revenue_amt,
        discount_amt AS discount_amt,
        net_amt AS net_amt,
        vat_amt AS vat_amt,
        total_amt AS total_amt,
        paid_amt AS paid_amt,
        paid_money AS paid_money,
        paid_cheque AS paid_cheque,
        regexp_replace(is_cancel, '[\\r\\n]', '') AS is_cancel,
        old_cust_revenue_id AS old_cust_revenue_id,
        created_by AS created_by,
        regexp_replace(created_date, '[\\r\\n]', '') AS created_date,
        cancel_by AS cancel_by,
        regexp_replace(cancel_date, '[\\r\\n]', '') AS cancel_date,
        org_owner_id AS org_owner_id,
        org_user_id AS org_user_id,
        regexp_replace(cancel_reason, '[\\r\\n]', '') AS cancel_reason,
        regexp_replace(remark, '[\\r\\n]', '') AS remark,
        regexp_replace(account_page, '[\\r\\n]', '') AS account_page,
        vat_rate AS vat_rate,
        regexp_replace(money_flag, '[\\r\\n]', '') AS money_flag,
        event_id AS event_id,
        regexp_replace(reason, '[\\r\\n]', '') AS reason,
        --------------------------------End Main Table Edit--------------------------------
        """ + is_reprocess_sql + f""",
        (
	        created_date >= '{start_ts}'
		    AND created_date <  '{end_ts}'
		)
		AS is_date_match_manual,
		(
	        created_date >= '{start_ts_schedule}'
		    AND created_date <  '{end_ts_schedule}'
		)
		AS is_date_match_schedule,
        COUNT(*) OVER (
            PARTITION BY id -- Edit
        ) AS dup_cnt,
        ROW_NUMBER() OVER (
            PARTITION BY id -- Edit
            ORDER BY
                created_date DESC
        ) AS rn
    FROM bda_lake.bda_cis_tb_tr_water_bill -- Edit
    WHERE id IS NOT NULL -- Edit
)
SELECT
	ttcr.*,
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
    ttcr.created_date AS CreatedDate, -- Edit
    ttcr.created_date AS UpdatedDate -- Edit
FROM ttcr -- Edit
WHERE ttcr.rn = 1 -- Edit
AND (ttcr.is_reprocess OR ttcr.is_date_match_manual OR ttcr.is_date_match_schedule) -- Edit
"""

def get_tb_tr_customer_revenue_staging_schema():
    return [
        {'name': 'id', 'type': 'FLOAT'},
        {'name': 'req_id', 'type': 'FLOAT'},
        {'name': 'doc_no', 'type': 'STRING'},
        {'name': 'doc_date', 'type': 'STRING'},
        {'name': 'org_owner_code', 'type': 'STRING'},
        {'name': 'org_owner_name', 'type': 'STRING'},
        {'name': 'org_cc_id', 'type': 'FLOAT'},
        {'name': 'org_cc_code', 'type': 'STRING'},
        {'name': 'org_cc_name', 'type': 'STRING'},
        {'name': 'cust_id', 'type': 'FLOAT'},
        {'name': 'cust_code', 'type': 'STRING'},
        {'name': 'cust_name', 'type': 'STRING'},
        {'name': 'cust_address', 'type': 'STRING'},
        {'name': 'meter_size', 'type': 'STRING'},
        {'name': 'cust_revenue_no', 'type': 'STRING'},
        {'name': 'paid_date', 'type': 'STRING'},
        {'name': 'revenue_type_id', 'type': 'FLOAT'},
        {'name': 'revenue_type_name', 'type': 'STRING'},
        {'name': 'revenue_amt', 'type': 'FLOAT'},
        {'name': 'discount_amt', 'type': 'FLOAT'},
        {'name': 'net_amt', 'type': 'FLOAT'},
        {'name': 'vat_amt', 'type': 'FLOAT'},
        {'name': 'total_amt', 'type': 'FLOAT'},
        {'name': 'paid_amt', 'type': 'FLOAT'},
        {'name': 'paid_money', 'type': 'FLOAT'},
        {'name': 'paid_cheque', 'type': 'FLOAT'},
        {'name': 'is_cancel', 'type': 'STRING'},
        {'name': 'old_cust_revenue_id', 'type': 'FLOAT'},
        {'name': 'created_by', 'type': 'FLOAT'},
        {'name': 'created_date', 'type': 'STRING'},
        {'name': 'cancel_by', 'type': 'FLOAT'},
        {'name': 'cancel_date', 'type': 'STRING'},
        {'name': 'org_owner_id', 'type': 'FLOAT'},
        {'name': 'org_user_id', 'type': 'FLOAT'},
        {'name': 'cancel_reason', 'type': 'STRING'},
        {'name': 'remark', 'type': 'STRING'},
        {'name': 'account_page', 'type': 'STRING'},
        {'name': 'vat_rate', 'type': 'FLOAT'},
        {'name': 'money_flag', 'type': 'STRING'},
        {'name': 'event_id', 'type': 'FLOAT'},
        {'name': 'reason', 'type': 'STRING'},
        {'name': 'RecordStatus', 'type': 'STRING'},
        {'name': 'DuplicatedCount', 'type': 'INT'},
        {'name': 'Flag', 'type': 'BOOLEAN'},
        {'name': 'ErrorDescriptions', 'type': 'STRING'},
        {'name': 'CreatedDate', 'type': 'TIMESTAMP'},
        {'name': 'UpdatedDate', 'type': 'TIMESTAMP'},
    ]
    
