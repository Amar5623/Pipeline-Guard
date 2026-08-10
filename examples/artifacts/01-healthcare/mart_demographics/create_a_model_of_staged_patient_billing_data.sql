-- No joins required; selecting billing records directly from staging_patients.
SELECT
    hospital,
    insurance_provider,
    admission_type,
    date_of_admission,
    discharge_date,
    medical_condition,
    billing_amount
FROM {{ ref('staging_patients') }}
WHERE
    -- guard: billing_amount must be positive per DataHub glossary term 'Billing Amount'
    CAST(billing_amount AS NUMERIC) > 0
    -- guard: date_of_admission must precede discharge_date per DataHub glossary term 'Admission Date'
    AND date_of_admission < discharge_date
