-- IN THIS WE WE WILL IMPLEMENTING BOTH SCD2 AND CDM LOGIC FOR THE SILVER TABLES

-- 1. Create table departments by Merge Data from Hospital A & B  
CREATE TABLE IF NOT EXISTS `hospital-data-pipeline-502112.silver_dataset.departments` (
    Dept_Id STRING,
    SRC_Dept_Id STRING,
    Name STRING,
    datasource STRING,
    is_quarantined BOOLEAN
);


-- 2. Truncate Silver Table Before Inserting 
TRUNCATE TABLE `hospital-data-pipeline-502112.silver_dataset.departments`;

-- 3. full load by Inserting merged Data 
INSERT INTO `hospital-data-pipeline-502112.silver_dataset.departments`
SELECT DISTINCT 
    CONCAT(deptid, '-', datasource) AS Dept_Id,
    deptid AS SRC_Dept_Id,
    Name,
    datasource,
    CASE 
        WHEN deptid IS NULL OR Name IS NULL THEN TRUE 
        ELSE FALSE 
    END AS is_quarantined
FROM (
    SELECT DISTINCT *, 'hosa' AS datasource FROM `hospital-data-pipeline-502112.bronze_dataset.hospital_a_departments`
    UNION ALL
    SELECT DISTINCT *, 'hosb' AS datasource FROM `hospital-data-pipeline-502112.bronze_dataset.hospital_b_departments`
);

-------------------------------------------------------------------------------------------------------

-- 1. Create table providers by Merge Data from Hospital A & B  
CREATE TABLE IF NOT EXISTS `hospital-data-pipeline-502112.silver_dataset.providers` (
    ProviderID STRING,
    FirstName STRING,
    LastName STRING,
    Specialization STRING,
    DeptID STRING,
    NPI INT64,
    datasource STRING,
    is_quarantined BOOLEAN
);

-- 2. Truncate Silver Table Before Inserting 
TRUNCATE TABLE `hospital-data-pipeline-502112.silver_dataset.providers`;

-- 3. full load by Inserting merged Data 
INSERT INTO `hospital-data-pipeline-502112.silver_dataset.providers`
SELECT DISTINCT 
    ProviderID,
    FirstName,
    LastName,
    Specialization,
    DeptID,
    CAST(NPI AS INT64) AS NPI,
    datasource,
    CASE 
        WHEN ProviderID IS NULL OR DeptID IS NULL THEN TRUE 
        ELSE FALSE 
    END AS is_quarantined
FROM (
    SELECT DISTINCT *, 'hosa' AS datasource FROM `hospital-data-pipeline-502112.bronze_dataset.hospital_a_providers`
    UNION ALL
    SELECT DISTINCT *, 'hosb' AS datasource FROM `hospital-data-pipeline-502112.bronze_dataset.hospital_b_providers`
);

-------------------------------------------------------------------------------------------------------


CREATE TABLE IF NOT EXISTS 
`hospital-data-pipeline-502112.silver_dataset.patients`
(
    Patient_Key INT64,
    SRC_PatientID STRING,
    FirstName STRING,
    LastName STRING,
    MiddleName STRING,
    SSN STRING,
    PhoneNumber STRING,
    Gender STRING,
    DOB DATE,
    Address STRING,
    SRC_ModifiedDate DATE,
    datasource STRING,
    is_quarantined BOOL,
    inserted_date DATE,
    modified_date DATE,
    st_date DATE,
    en_date DATE,
    is_current BOOL
);


-- =========================================================
-- 2. CREATE QUALITY CHECKS TABLE
--    Patient_Key is NOT included here
-- =========================================================

CREATE OR REPLACE TABLE
`hospital-data-pipeline-502112.silver_dataset.quality_checks` AS

SELECT DISTINCT
    SRC_PatientID,
    FirstName,
    LastName,
    MiddleName,
    SSN,
    PhoneNumber,
    Gender,
    DOB,
    Address,
    ModifiedDate AS SRC_ModifiedDate,
    datasource,

    CASE
        WHEN SRC_PatientID IS NULL
            OR DOB IS NULL
            OR FirstName IS NULL
            OR LOWER(FirstName) = 'null'
        THEN TRUE
        ELSE FALSE
    END AS is_quarantined

FROM
(
    -- =====================================================
    -- HOSPITAL A
    -- =====================================================

    SELECT DISTINCT
        PatientID AS SRC_PatientID,
        FirstName,
        LastName,
        MiddleName,
        SSN,
        PhoneNumber,
        Gender,
        DOB,
        Address,
        ModifiedDate,
        'hosa' AS datasource

    FROM
    `hospital-data-pipeline-502112.bronze_dataset.hospital_a_patients`


    UNION ALL


    -- =====================================================
    -- HOSPITAL B
    -- =====================================================

    SELECT DISTINCT
        ID AS SRC_PatientID,
        F_Name AS FirstName,
        L_Name AS LastName,
        M_Name AS MiddleName,
        SSN,
        PhoneNumber,
        Gender,
        DOB,
        Address,
        Updated_Date AS ModifiedDate,
        'hosb' AS datasource

    FROM
    `hospital-data-pipeline-502112.bronze_dataset.hospital_b_patients`
);


-- =========================================================
-- 3. APPLY SCD TYPE 2 LOGIC
-- =========================================================

BEGIN TRANSACTION;


-- =========================================================
-- STEP 1: EXPIRE OLD CURRENT RECORDS
-- =========================================================

MERGE INTO
`hospital-data-pipeline-502112.silver_dataset.patients` AS target

USING
`hospital-data-pipeline-502112.silver_dataset.quality_checks` AS source

ON target.SRC_PatientID = source.SRC_PatientID
AND target.datasource = source.datasource
AND target.is_current = TRUE


WHEN MATCHED AND
(
    target.FirstName IS DISTINCT FROM source.FirstName
    OR target.LastName IS DISTINCT FROM source.LastName
    OR target.MiddleName IS DISTINCT FROM source.MiddleName
    OR target.SSN IS DISTINCT FROM source.SSN
    OR target.PhoneNumber IS DISTINCT FROM source.PhoneNumber
    OR target.Gender IS DISTINCT FROM source.Gender
    OR target.DOB IS DISTINCT FROM source.DOB
    OR target.Address IS DISTINCT FROM source.Address
    OR target.SRC_ModifiedDate IS DISTINCT FROM source.SRC_ModifiedDate
    OR target.is_quarantined IS DISTINCT FROM source.is_quarantined
)

THEN UPDATE SET
    target.en_date = CURRENT_DATE(),
    target.modified_date = CURRENT_DATE(),
    target.is_current = FALSE;


-- =========================================================
-- STEP 2: INSERT NEW AND CHANGED RECORDS
-- =========================================================

MERGE INTO
`hospital-data-pipeline-502112.silver_dataset.patients` AS target

USING
(
    SELECT
        source.*,

        -- Generate incremental Patient_Key
        (
            SELECT COALESCE(MAX(Patient_Key), 0)
            FROM
            `hospital-data-pipeline-502112.silver_dataset.patients`
        )
        +
        ROW_NUMBER() OVER
        (
            ORDER BY
                source.SRC_PatientID,
                source.datasource
        ) AS new_Patient_Key

    FROM
    `hospital-data-pipeline-502112.silver_dataset.quality_checks` AS source

) AS source


ON target.SRC_PatientID = source.SRC_PatientID
AND target.datasource = source.datasource
AND target.is_current = TRUE


WHEN NOT MATCHED THEN

INSERT
(
    Patient_Key,
    SRC_PatientID,
    FirstName,
    LastName,
    MiddleName,
    SSN,
    PhoneNumber,
    Gender,
    DOB,
    Address,
    SRC_ModifiedDate,
    datasource,
    is_quarantined,
    inserted_date,
    modified_date,
    st_date,
    en_date,
    is_current
)

VALUES
(
    source.new_Patient_Key,
    source.SRC_PatientID,
    source.FirstName,
    source.LastName,
    source.MiddleName,
    source.SSN,
    source.PhoneNumber,
    source.Gender,
    source.DOB,
    source.Address,
    source.SRC_ModifiedDate,
    source.datasource,
    source.is_quarantined,
    CURRENT_DATE(),
    CURRENT_DATE(),
    CURRENT_DATE(),
    NULL,
    TRUE
);


COMMIT TRANSACTION;


-- =========================================================
-- 4. DROP QUALITY CHECKS TABLE
-- =========================================================

DROP TABLE IF EXISTS
`hospital-data-pipeline-502112.silver_dataset.quality_checks`;

-------------------------------------------------------------------------------------------------------

-- =========================================================
-- 1. CREATE TRANSACTIONS TABLE IN BIGQUERY
-- =========================================================

CREATE TABLE IF NOT EXISTS
`hospital-data-pipeline-502112.silver_dataset.transactions`
(
    Transaction_Key INT64,
    SRC_TransactionID STRING,
    EncounterID STRING,
    PatientID STRING,
    ProviderID STRING,
    DeptID STRING,
    VisitDate DATE,
    ServiceDate DATE,
    PaidDate DATE,
    VisitType STRING,
    Amount FLOAT64,
    AmountType STRING,
    PaidAmount FLOAT64,
    ClaimID STRING,
    PayorID STRING,
    ProcedureCode INT64,
    ICDCode STRING,
    LineOfBusiness STRING,
    MedicaidID STRING,
    MedicareID STRING,
    SRC_InsertDate DATE,
    SRC_ModifiedDate DATE,
    datasource STRING,
    is_quarantined BOOL,
    inserted_date DATE,
    modified_date DATE,
    is_current BOOL
);


-- =========================================================
-- 2. CREATE QUALITY CHECKS TABLE
--    Transaction_Key is NOT included here
-- =========================================================

CREATE OR REPLACE TABLE
`hospital-data-pipeline-502112.silver_dataset.quality_checks` AS

SELECT DISTINCT
    TransactionID AS SRC_TransactionID,
    EncounterID,
    PatientID,
    ProviderID,
    DeptID,
    VisitDate,
    ServiceDate,
    PaidDate,
    VisitType,
    Amount,
    AmountType,
    PaidAmount,
    ClaimID,
    PayorID,
    ProcedureCode,
    ICDCode,
    LineOfBusiness,
    MedicaidID,
    MedicareID,
    InsertDate AS SRC_InsertDate,
    ModifiedDate AS SRC_ModifiedDate,
    datasource,

    CASE
        WHEN EncounterID IS NULL
            OR PatientID IS NULL
            OR TransactionID IS NULL
            OR VisitDate IS NULL
        THEN TRUE
        ELSE FALSE
    END AS is_quarantined

FROM
(
    -- =====================================================
    -- HOSPITAL A
    -- =====================================================

    SELECT DISTINCT
        *,
        'hosa' AS datasource

    FROM
    `hospital-data-pipeline-502112.bronze_dataset.hospital_a_transactions`


    UNION ALL


    -- =====================================================
    -- HOSPITAL B
    -- =====================================================

    SELECT DISTINCT
        *,
        'hosb' AS datasource

    FROM
    `hospital-data-pipeline-502112.bronze_dataset.hospital_b_transactions`
);


-- =========================================================
-- 3. APPLY SCD TYPE 2 LOGIC
-- =========================================================

BEGIN TRANSACTION;


-- =========================================================
-- STEP 1: EXPIRE OLD CURRENT RECORDS
-- =========================================================

MERGE INTO
`hospital-data-pipeline-502112.silver_dataset.transactions` AS target

USING
`hospital-data-pipeline-502112.silver_dataset.quality_checks` AS source

ON target.SRC_TransactionID = source.SRC_TransactionID
AND target.datasource = source.datasource
AND target.is_current = TRUE


WHEN MATCHED AND
(
    target.EncounterID IS DISTINCT FROM source.EncounterID
    OR target.PatientID IS DISTINCT FROM source.PatientID
    OR target.ProviderID IS DISTINCT FROM source.ProviderID
    OR target.DeptID IS DISTINCT FROM source.DeptID
    OR target.VisitDate IS DISTINCT FROM source.VisitDate
    OR target.ServiceDate IS DISTINCT FROM source.ServiceDate
    OR target.PaidDate IS DISTINCT FROM source.PaidDate
    OR target.VisitType IS DISTINCT FROM source.VisitType
    OR target.Amount IS DISTINCT FROM source.Amount
    OR target.AmountType IS DISTINCT FROM source.AmountType
    OR target.PaidAmount IS DISTINCT FROM source.PaidAmount
    OR target.ClaimID IS DISTINCT FROM source.ClaimID
    OR target.PayorID IS DISTINCT FROM source.PayorID
    OR target.ProcedureCode IS DISTINCT FROM source.ProcedureCode
    OR target.ICDCode IS DISTINCT FROM source.ICDCode
    OR target.LineOfBusiness IS DISTINCT FROM source.LineOfBusiness
    OR target.MedicaidID IS DISTINCT FROM source.MedicaidID
    OR target.MedicareID IS DISTINCT FROM source.MedicareID
    OR target.SRC_InsertDate IS DISTINCT FROM source.SRC_InsertDate
    OR target.SRC_ModifiedDate IS DISTINCT FROM source.SRC_ModifiedDate
    OR target.is_quarantined IS DISTINCT FROM source.is_quarantined
)

THEN UPDATE SET
    target.modified_date = CURRENT_DATE(),
    target.is_current = FALSE;


-- =========================================================
-- STEP 2: INSERT NEW AND CHANGED RECORDS
-- =========================================================

MERGE INTO
`hospital-data-pipeline-502112.silver_dataset.transactions` AS target

USING
(
    SELECT
        source.*,

        -- Generate incremental Transaction_Key
        (
            SELECT COALESCE(MAX(Transaction_Key), 0)
            FROM
            `hospital-data-pipeline-502112.silver_dataset.transactions`
        )
        +
        ROW_NUMBER() OVER
        (
            ORDER BY
                source.SRC_TransactionID,
                source.datasource
        ) AS new_Transaction_Key

    FROM
    `hospital-data-pipeline-502112.silver_dataset.quality_checks` AS source

) AS source


ON target.SRC_TransactionID = source.SRC_TransactionID
AND target.datasource = source.datasource
AND target.is_current = TRUE


WHEN NOT MATCHED THEN

INSERT
(
    Transaction_Key,
    SRC_TransactionID,
    EncounterID,
    PatientID,
    ProviderID,
    DeptID,
    VisitDate,
    ServiceDate,
    PaidDate,
    VisitType,
    Amount,
    AmountType,
    PaidAmount,
    ClaimID,
    PayorID,
    ProcedureCode,
    ICDCode,
    LineOfBusiness,
    MedicaidID,
    MedicareID,
    SRC_InsertDate,
    SRC_ModifiedDate,
    datasource,
    is_quarantined,
    inserted_date,
    modified_date,
    is_current
)

VALUES
(
    source.new_Transaction_Key,
    source.SRC_TransactionID,
    source.EncounterID,
    source.PatientID,
    source.ProviderID,
    source.DeptID,
    source.VisitDate,
    source.ServiceDate,
    source.PaidDate,
    source.VisitType,
    source.Amount,
    source.AmountType,
    source.PaidAmount,
    source.ClaimID,
    source.PayorID,
    source.ProcedureCode,
    source.ICDCode,
    source.LineOfBusiness,
    source.MedicaidID,
    source.MedicareID,
    source.SRC_InsertDate,
    source.SRC_ModifiedDate,
    source.datasource,
    source.is_quarantined,
    CURRENT_DATE(),
    CURRENT_DATE(),
    TRUE
);


COMMIT TRANSACTION;


-- =========================================================
-- 4. DROP QUALITY CHECKS TABLE
-- =========================================================

DROP TABLE IF EXISTS
`hospital-data-pipeline-502112.silver_dataset.quality_checks`;

-------------------------------------------------------------------------------------------------------
-- =========================================================
-- 1. CREATE ENCOUNTERS TABLE IN BIGQUERY
-- =========================================================

CREATE TABLE IF NOT EXISTS
`hospital-data-pipeline-502112.silver_dataset.encounters`
(
    Encounter_Key INT64,
    SRC_EncounterID STRING,
    PatientID STRING,
    ProviderID STRING,
    DepartmentID STRING,
    EncounterDate DATE,
    EncounterType STRING,
    ProcedureCode INT64,
    SRC_ModifiedDate DATE,
    datasource STRING,
    is_quarantined BOOL,
    inserted_date DATE,
    modified_date DATE,
    is_current BOOL
);


-- =========================================================
-- 2. CREATE QUALITY CHECKS TABLE
--    Encounter_Key is NOT included here
-- =========================================================

CREATE OR REPLACE TABLE
`hospital-data-pipeline-502112.silver_dataset.quality_checks_encounters` AS

SELECT DISTINCT
    SRC_EncounterID,
    PatientID,
    ProviderID,
    DepartmentID,
    EncounterDate,
    EncounterType,
    ProcedureCode,
    ModifiedDate AS SRC_ModifiedDate,
    datasource,

    CASE
        WHEN SRC_EncounterID IS NULL
            OR PatientID IS NULL
            OR EncounterDate IS NULL
            OR LOWER(EncounterType) = 'null'
        THEN TRUE
        ELSE FALSE
    END AS is_quarantined

FROM
(
    -- =====================================================
    -- HOSPITAL A
    -- =====================================================

    SELECT DISTINCT
        EncounterID AS SRC_EncounterID,
        PatientID,
        ProviderID,
        DepartmentID,
        EncounterDate,
        EncounterType,
        ProcedureCode,
        ModifiedDate,
        'hosa' AS datasource

    FROM
    `hospital-data-pipeline-502112.bronze_dataset.hospital_a_encounters`


    UNION ALL


    -- =====================================================
    -- HOSPITAL B
    -- =====================================================

    SELECT DISTINCT
        EncounterID AS SRC_EncounterID,
        PatientID,
        ProviderID,
        DepartmentID,
        EncounterDate,
        EncounterType,
        ProcedureCode,
        ModifiedDate,
        'hosb' AS datasource

    FROM
    `hospital-data-pipeline-502112.bronze_dataset.hospital_b_encounters`
);


-- =========================================================
-- 3. APPLY SCD TYPE 2 LOGIC
-- =========================================================

BEGIN TRANSACTION;


-- =========================================================
-- STEP 1: EXPIRE OLD CURRENT RECORDS
-- =========================================================

MERGE INTO
`hospital-data-pipeline-502112.silver_dataset.encounters` AS target

USING
`hospital-data-pipeline-502112.silver_dataset.quality_checks_encounters` AS source

ON target.SRC_EncounterID = source.SRC_EncounterID
AND target.datasource = source.datasource
AND target.is_current = TRUE


WHEN MATCHED AND
(
    target.PatientID IS DISTINCT FROM source.PatientID
    OR target.ProviderID IS DISTINCT FROM source.ProviderID
    OR target.DepartmentID IS DISTINCT FROM source.DepartmentID
    OR target.EncounterDate IS DISTINCT FROM source.EncounterDate
    OR target.EncounterType IS DISTINCT FROM source.EncounterType
    OR target.ProcedureCode IS DISTINCT FROM source.ProcedureCode
    OR target.SRC_ModifiedDate IS DISTINCT FROM source.SRC_ModifiedDate
    OR target.is_quarantined IS DISTINCT FROM source.is_quarantined
)

THEN UPDATE SET
    target.is_current = FALSE,
    target.modified_date = CURRENT_DATE();


-- =========================================================
-- STEP 2: INSERT NEW AND CHANGED RECORDS
-- =========================================================

MERGE INTO
`hospital-data-pipeline-502112.silver_dataset.encounters` AS target

USING
(
    SELECT
        source.*,

        -- Generate incremental Encounter_Key
        (
            SELECT COALESCE(MAX(Encounter_Key), 0)
            FROM
            `hospital-data-pipeline-502112.silver_dataset.encounters`
        )
        +
        ROW_NUMBER() OVER
        (
            ORDER BY
                source.SRC_EncounterID,
                source.datasource
        ) AS new_Encounter_Key

    FROM
    `hospital-data-pipeline-502112.silver_dataset.quality_checks_encounters` AS source

) AS source


ON target.SRC_EncounterID = source.SRC_EncounterID
AND target.datasource = source.datasource
AND target.is_current = TRUE


WHEN NOT MATCHED THEN

INSERT
(
    Encounter_Key,
    SRC_EncounterID,
    PatientID,
    ProviderID,
    DepartmentID,
    EncounterDate,
    EncounterType,
    ProcedureCode,
    SRC_ModifiedDate,
    datasource,
    is_quarantined,
    inserted_date,
    modified_date,
    is_current
)

VALUES
(
    source.new_Encounter_Key,
    source.SRC_EncounterID,
    source.PatientID,
    source.ProviderID,
    source.DepartmentID,
    source.EncounterDate,
    source.EncounterType,
    source.ProcedureCode,
    source.SRC_ModifiedDate,
    source.datasource,
    source.is_quarantined,
    CURRENT_DATE(),
    CURRENT_DATE(),
    TRUE
);


COMMIT TRANSACTION;


-- =========================================================
-- 4. DROP QUALITY CHECKS TABLE
-- =========================================================

DROP TABLE IF EXISTS
`hospital-data-pipeline-502112.silver_dataset.quality_checks_encounters`;

-------------------------------------------------------------------------------------------------------

-- 1. Create the Claims Table in BigQuery
CREATE TABLE IF NOT EXISTS `hospital-data-pipeline-502112.silver_dataset.claims` (
    Claim_Key STRING,
    SRC_ClaimID STRING,
    TransactionID STRING,
    PatientID STRING,
    EncounterID STRING,
    ProviderID STRING,
    DeptID STRING,
    ServiceDate DATE,
    ClaimDate DATE,
    PayorID STRING,
    ClaimAmount STRING,
    PaidAmount STRING,
    ClaimStatus STRING,
    PayorType STRING,
    Deductible STRING,
    Coinsurance STRING,
    Copay STRING,
    SRC_InsertDate DATE,
    SRC_ModifiedDate DATE,
    datasource STRING,
    is_quarantined BOOLEAN,
    inserted_date TIMESTAMP,
    modified_date TIMESTAMP,
    is_current BOOLEAN
);

-- 2. Create a quality_checks temp table for claims
CREATE OR REPLACE TABLE `hospital-data-pipeline-502112.silver_dataset.quality_checks_claims` AS
SELECT 
    CONCAT(SRC_ClaimID, '-', datasource) AS Claim_Key,
    SRC_ClaimID,
    TransactionID,
    PatientID,
    EncounterID,
    ProviderID,
    DeptID,
    ServiceDate,
    ClaimDate,
    PayorID,
    ClaimAmount,
    PaidAmount,
    ClaimStatus,
    PayorType,
    Deductible,
    Coinsurance,
    Copay,
    InsertDate AS SRC_InsertDate,
    ModifiedDate AS SRC_ModifiedDate,
    datasource,
    CASE 
        WHEN SRC_ClaimID IS NULL OR PatientID IS NULL OR TransactionID IS NULL OR LOWER(ClaimStatus) = 'null' THEN TRUE
        ELSE FALSE
    END AS is_quarantined
FROM (
    SELECT 
        ClaimID AS SRC_ClaimID,
        TransactionID,
        PatientID,
        EncounterID,
        ProviderID,
        DeptID,
        ServiceDate,
        ClaimDate,
        PayorID,
        ClaimAmount,
        PaidAmount,
        ClaimStatus,
        PayorType,
        Deductible,
        Coinsurance,
        Copay,
        InsertDate,
        ModifiedDate,
        'hosa' AS datasource
    FROM (select * from         `hospital-data-pipeline-502112.bronze_dataset.hospital_a_claim`
            union all 
            select * from         `hospital-data-pipeline-502112.bronze_dataset.hospital_b_claims`)
);

-- 3. Apply SCD Type 2 Logic with MERGE
MERGE INTO `hospital-data-pipeline-502112.silver_dataset.claims` AS target
USING `hospital-data-pipeline-502112.silver_dataset.quality_checks_claims` AS source
ON target.Claim_Key = source.Claim_Key
AND target.is_current = TRUE 

-- Step 1: Mark existing records as historical if any column has changed
WHEN MATCHED AND (
    target.SRC_ClaimID <> source.SRC_ClaimID OR
    target.TransactionID <> source.TransactionID OR
    target.PatientID <> source.PatientID OR
    target.EncounterID <> source.EncounterID OR
    target.ProviderID <> source.ProviderID OR
    target.DeptID <> source.DeptID OR
    target.ServiceDate <> source.ServiceDate OR
    target.ClaimDate <> source.ClaimDate OR
    target.PayorID <> source.PayorID OR
    target.ClaimAmount <> source.ClaimAmount OR
    target.PaidAmount <> source.PaidAmount OR
    target.ClaimStatus <> source.ClaimStatus OR
    target.PayorType <> source.PayorType OR
    target.Deductible <> source.Deductible OR
    target.Coinsurance <> source.Coinsurance OR
    target.Copay <> source.Copay OR
    target.SRC_ModifiedDate <> source.SRC_ModifiedDate OR
    target.datasource <> source.datasource OR
    target.is_quarantined <> source.is_quarantined
)
THEN UPDATE SET 
    target.is_current = FALSE,
    target.modified_date = CURRENT_DATE()

-- Step 2: Insert new and updated records as the latest active records
WHEN NOT MATCHED 
THEN INSERT (
    Claim_Key,
    SRC_ClaimID,
    TransactionID,
    PatientID,
    EncounterID,
    ProviderID,
    DeptID,
    ServiceDate,
    ClaimDate,
    PayorID,
    ClaimAmount,
    PaidAmount,
    ClaimStatus,
    PayorType,
    Deductible,
    Coinsurance,
    Copay,
    SRC_InsertDate,
    SRC_ModifiedDate,
    datasource,
    is_quarantined,
    inserted_date,
    modified_date,
    is_current
)
VALUES (
    source.Claim_Key,
    source.SRC_ClaimID,
    source.TransactionID,
    source.PatientID,
    source.EncounterID,
    source.ProviderID,
    source.DeptID,
    source.ServiceDate,
    source.ClaimDate,
    source.PayorID,
    source.ClaimAmount,
    source.PaidAmount,
    source.ClaimStatus,
    source.PayorType,
    source.Deductible,
    source.Coinsurance,
    source.Copay,
    source.SRC_InsertDate,
    source.SRC_ModifiedDate,
    source.datasource,
    source.is_quarantined,
    CURRENT_DATE(),  
    CURRENT_DATE(),  
    TRUE 
);

-- 4. DROP quality_check table
DROP TABLE IF EXISTS `hospital-data-pipeline-502112.silver_dataset.quality_checks_claims`;

-------------------------------------------------------------------------------------------------------

-- 1. Create the CP Codes Silver Table in BigQuery
CREATE TABLE IF NOT EXISTS `hospital-data-pipeline-502112.silver_dataset.cpt_codes` (
    CP_Code_Key STRING,
    procedure_code_category STRING,
    cpt_codes STRING,
    procedure_code_descriptions STRING,
    code_status STRING,
    datasource STRING,
    is_quarantined BOOLEAN,
    inserted_date TIMESTAMP,
    modified_date TIMESTAMP,
    is_current BOOLEAN
);

-- 2. Create a quality_checks temp table for CP Codes
CREATE OR REPLACE TABLE `hospital-data-pipeline-502112.silver_dataset.quality_checks_cpt_codes` AS
SELECT 
    CONCAT(cpt_codes, '-', datasource) AS CP_Code_Key,
    procedure_code_category,
    cpt_codes,
    procedure_code_descriptions,
    code_status,
    datasource,
    -- Define a quarantine condition (null values in key fields)
    CASE 
        WHEN cpt_codes IS NULL OR LOWER(code_status) = 'null' THEN TRUE
        ELSE FALSE
    END AS is_quarantined
FROM (
    SELECT 
        procedure_code_category,
        cpt_codes,
        procedure_code_descriptions,
        code_status,
        'hosa' AS datasource
    FROM `hospital-data-pipeline-502112.bronze_dataset.cpt_codes`
);

-- 3. Apply SCD Type 2 Logic with MERGE
MERGE INTO `hospital-data-pipeline-502112.silver_dataset.cpt_codes` AS target
USING `hospital-data-pipeline-502112.silver_dataset.quality_checks_cpt_codes` AS source
ON target.CP_Code_Key = source.CP_Code_Key
AND target.is_current = TRUE 

-- Step 1: Mark existing records as historical if any column has changed
WHEN MATCHED AND (
    target.procedure_code_category <> source.procedure_code_category OR
    target.cpt_codes <> source.cpt_codes OR
    target.procedure_code_descriptions <> source.procedure_code_descriptions OR
    target.code_status <> source.code_status OR
    target.datasource <> source.datasource OR
    target.is_quarantined <> source.is_quarantined
)
THEN UPDATE SET 
    target.is_current = FALSE,
    target.modified_date = CURRENT_DATE()

-- Step 2: Insert new and updated records as the latest active records
WHEN NOT MATCHED 
THEN INSERT (
    CP_Code_Key,
    procedure_code_category,
    cpt_codes,
    procedure_code_descriptions,
    code_status,
    datasource,
    is_quarantined,
    inserted_date,
    modified_date,
    is_current
)
VALUES (
    source.CP_Code_Key,
    source.procedure_code_category,
    source.cpt_codes,
    source.procedure_code_descriptions,
    source.code_status,
    source.datasource,
    source.is_quarantined,
    CURRENT_DATE(),  
    CURRENT_DATE(),  
    TRUE 
);

-- 4. DROP quality_check table
DROP TABLE IF EXISTS `hospital-data-pipeline-502112.silver_dataset.quality_checks_cpt_codes`;
 