

CREATE OR REPLACE EXTERNAL TABLE
`hospital-data-pipeline-502112.bronze_dataset.hospital_a_patients`
OPTIONS (
    format = 'NEWLINE_DELIMITED_JSON',
    uris = ['gs://healthcare-bucket-22032/staging/hospital-a/patients/*.json']
);


CREATE OR REPLACE EXTERNAL TABLE
`hospital-data-pipeline-502112.bronze_dataset.hospital_a_encounters`
OPTIONS (
    format = 'NEWLINE_DELIMITED_JSON',
    uris = ['gs://healthcare-bucket-22032/staging/hospital-a/encounters/*.json']
);
CREATE OR REPLACE EXTERNAL TABLE
`hospital-data-pipeline-502112.bronze_dataset.hospital_a_providers`
OPTIONS (
    format = 'NEWLINE_DELIMITED_JSON',
    uris = ['gs://healthcare-bucket-22032/staging/hospital-a/providers/*.json']
);

CREATE OR REPLACE EXTERNAL TABLE
`hospital-data-pipeline-502112.bronze_dataset.hospital_a_departments`
OPTIONS (
    format = 'NEWLINE_DELIMITED_JSON',
    uris = ['gs://healthcare-bucket-22032/staging/hospital-a/departments/*.json']
);

CREATE OR REPLACE EXTERNAL TABLE
`hospital-data-pipeline-502112.bronze_dataset.hospital_a_transactions`
OPTIONS (
    format = 'NEWLINE_DELIMITED_JSON',
    uris = ['gs://healthcare-bucket-22032/staging/hospital-a/transactions/*.json']
);


CREATE OR REPLACE EXTERNAL TABLE 
`hospital-data-pipeline-502112.bronze_dataset.hospital_b_patients` 
OPTIONS ( 
    format = 'NEWLINE_DELIMITED_JSON', 
    uris = ['gs://healthcare-bucket-22032/staging/hospital-b/patients/*.json'] 
);

CREATE OR REPLACE EXTERNAL TABLE 
`hospital-data-pipeline-502112.bronze_dataset.hospital_b_encounters` 
OPTIONS ( 
    format = 'NEWLINE_DELIMITED_JSON', 
    uris = ['gs://healthcare-bucket-22032/staging/hospital-b/encounters/*.json'] 
);

CREATE OR REPLACE EXTERNAL TABLE 
`hospital-data-pipeline-502112.bronze_dataset.hospital_b_providers` 
OPTIONS ( 
    format = 'NEWLINE_DELIMITED_JSON', 
    uris = ['gs://healthcare-bucket-22032/staging/hospital-b/providers/*.json'] 
);

CREATE OR REPLACE EXTERNAL TABLE 
`hospital-data-pipeline-502112.bronze_dataset.hospital_b_departments` 
OPTIONS ( 
    format = 'NEWLINE_DELIMITED_JSON', 
    uris = ['gs://healthcare-bucket-22032/staging/hospital-b/departments/*.json'] 
);

CREATE OR REPLACE EXTERNAL TABLE 
`hospital-data-pipeline-502112.bronze_dataset.hospital_b_transactions` 
OPTIONS ( 
    format = 'NEWLINE_DELIMITED_JSON', 
    uris = ['gs://healthcare-bucket-22032/staging/hospital-b/transactions/*.json'] 
);

CREATE OR REPLACE EXTERNAL TABLE
`hospital-data-pipeline-502112.bronze_dataset.hospital_a_claim`
OPTIONS (
    format = 'NEWLINE_DELIMITED_JSON',
    uris = ['gs://healthcare-bucket-22032/staging/hospital1_claim_data/*.json']
);

