-- No join is required as all billing and patient fields are selected directly from raw_patients.
SELECT
    admission_type,
    age,
    billing_amount,
    blood_type,
    date_of_admission,
    discharge_date,
    doctor,
    gender,
    hospital,
    insurance_provider,
    medical_condition,
    medication,
    room_number,
    test_results
FROM {{ ref('raw_patients') }}
WHERE
    -- guard: billing_amount must be positive per DataHub glossary term 'Billing Amount'
    CAST(billing_amount AS NUMERIC) > 0
    -- guard: date_of_admission must precede discharge_date per DataHub glossary term 'Admission Date'
    AND date_of_admission < discharge_date
