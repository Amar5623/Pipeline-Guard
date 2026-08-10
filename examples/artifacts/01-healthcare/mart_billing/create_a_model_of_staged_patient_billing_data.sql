-- No join required; selecting staged patient billing data directly from staging_patients.
SELECT
    admission_type,
    admission_type_clean,
    age,
    billing_amount,
    blood_type,
    blood_type_clean,
    condition_clean,
    date_of_admission,
    discharge_date,
    doctor,
    gender,
    gender_clean,
    hospital,
    insurance_provider,
    medical_condition,
    medication,
    pipeline_status,
    room_number,
    test_results,
    test_results_clean
FROM {{ ref('staging_patients') }}
WHERE
    -- guard: billing_amount must be positive per DataHub glossary term 'Billing Amount'
    CAST(billing_amount AS NUMERIC) > 0
    -- guard: date_of_admission must precede discharge_date per DataHub glossary term 'Admission Date'
    AND date_of_admission < discharge_date
