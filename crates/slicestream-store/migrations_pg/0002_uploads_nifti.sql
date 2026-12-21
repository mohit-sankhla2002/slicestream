CREATE TABLE uploads (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind            TEXT NOT NULL,
    name            TEXT NOT NULL,
    remote          TEXT,
    started_at      TEXT NOT NULL,
    finished_at     TEXT,
    dicom_stored    BIGINT NOT NULL DEFAULT 0,
    dicom_duplicate BIGINT NOT NULL DEFAULT 0,
    nifti_stored    BIGINT NOT NULL DEFAULT 0,
    nifti_duplicate BIGINT NOT NULL DEFAULT 0,
    skipped         BIGINT NOT NULL DEFAULT 0,
    failed          BIGINT NOT NULL DEFAULT 0,
    status          TEXT NOT NULL
);

CREATE TABLE nifti_volumes (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    blob_sha256   TEXT NOT NULL UNIQUE,
    size_bytes    BIGINT NOT NULL,
    compressed    BOOLEAN NOT NULL,
    nifti_version BIGINT NOT NULL,
    original_name TEXT NOT NULL,
    dims          TEXT NOT NULL,
    pixdim        TEXT NOT NULL,
    datatype      SMALLINT NOT NULL,
    descrip       TEXT NOT NULL,
    patient_fk    BIGINT REFERENCES patients(id),
    study_fk      BIGINT REFERENCES studies(id),
    upload_fk     BIGINT NOT NULL REFERENCES uploads(id),
    received_at   TEXT NOT NULL
);

CREATE INDEX nifti_volumes_upload_fk ON nifti_volumes(upload_fk);
CREATE INDEX nifti_volumes_patient_fk ON nifti_volumes(patient_fk);
