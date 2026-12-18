/** Error thrown when the slicestream server returns a non-2xx HTTP status. */
export class SlicestreamHttpError extends Error {
  readonly status: number;
  readonly body: string;

  constructor(status: number, body: string, message?: string);
}

/** Frame pixel and windowing metadata returned in `x-slicestream-frame-info` and `SeriesSummary.first`. */
export interface FrameInfo {
  rows: number;
  columns: number;
  bitsAllocated: number;
  bitsStored: number;
  samplesPerPixel: number;
  pixelRepresentation: number;
  photometricInterpretation: string;
  transferSyntax: string;
  rescaleSlope: number;
  rescaleIntercept: number;
  windowCenter: number | null;
  windowWidth: number | null;
}

/** Summary of an indexed DICOM series (`GET /api/series` and `GET /api/series/{uid}`). */
export interface SeriesSummary {
  uid: string;
  description: string | null;
  modality: string | null;
  sliceCount: number;
  first: FrameInfo;
}

/** Study summary including stability status (`GET /api/studies` and `GET /api/studies/{uid}`). */
export interface StudyStatusRow {
  study_uid: string;
  patient_id: string;
  patient_name: string | null;
  study_date: string | null;
  study_description: string | null;
  series_count: number;
  instance_count: number;
  size_bytes: number;
  stable: boolean;
  stable_at: string | null;
  created_at: string;
  updated_at: string;
}

/** Response from `POST /api/instances`. */
export interface PostInstanceResponse {
  status: "stored" | "duplicate" | "replaced" | string;
  sopInstanceUid: string;
  seriesInstanceUid: string;
  studyInstanceUid: string;
}

/** JSON-encoded DICOM dataset (PS3.18 Annex F). */
export type DicomDataset = Record<string, unknown>;

/** Result of `getFrame`. */
export interface FrameResponse {
  info: FrameInfo | null;
  data: ArrayBuffer;
}

/** Result of binary WADO-RS endpoints (`wadoFrame`, `wadoRendered`, `wadoThumbnail`). */
export interface BinaryResponse {
  data: ArrayBuffer;
  contentType: string;
}

export interface ListStudiesOptions {
  stable?: boolean;
  limit?: number;
  offset?: number;
}

export type WindowSpec =
  | string
  | {
      center: number;
      width: number;
      function?: "LINEAR" | "LINEAR_EXACT";
    };

export type ViewportSpec =
  | string
  | {
      width: number;
      height: number;
      sx?: number;
      sy?: number;
      sw?: number;
      sh?: number;
    };

export type RenderedFormat = "jpeg" | "jpg" | "png" | "image/jpeg" | "image/png" | (string & {});

export interface WadoRenderedParams {
  studyUid: string;
  seriesUid?: string;
  sopUid?: string;
  frames?: number | string | number[];
  format?: RenderedFormat;
  window?: WindowSpec;
  viewport?: ViewportSpec;
  quality?: number;
}

export interface WadoThumbnailParams {
  studyUid: string;
  seriesUid?: string;
  sopUid?: string;
  frame?: number;
  format?: RenderedFormat;
  window?: WindowSpec;
  viewport?: ViewportSpec;
  quality?: number;
}

export type QidoParams = Record<
  string,
  string | number | boolean | Array<string | number> | null | undefined
>;

export interface SlicestreamClientOptions {
  baseUrl: string;
  token?: string;
  fetch?: typeof globalThis.fetch;
}

export type BinaryInput = Uint8Array | ArrayBuffer | Blob;

/** Zero-dependency client for slicestream's HTTP REST and DICOMweb endpoints. */
export class SlicestreamClient {
  readonly baseUrl: string;
  readonly token: string | null;

  constructor(options: SlicestreamClientOptions);

  /** Fetch the OpenAPI specification (`GET /openapi.json`). */
  openapi(): Promise<Record<string, unknown>>;

  /** List all indexed series (`GET /api/series`). */
  listSeries(): Promise<SeriesSummary[]>;

  /** Get metadata summary for one series (`GET /api/series/{uid}`). */
  getSeries(seriesUid: string): Promise<SeriesSummary>;

  /** Fetch one slice frame and its parsed `x-slicestream-frame-info` metadata (`GET /api/series/{uid}/frames/{index}`). */
  getFrame(seriesUid: string, index: number): Promise<FrameResponse>;

  /** List studies with stability status and aggregates (`GET /api/studies`). */
  listStudies(opts?: ListStudiesOptions): Promise<StudyStatusRow[]>;

  /** Get stability status and aggregates for one study (`GET /api/studies/{uid}`). */
  getStudy(studyUid: string): Promise<StudyStatusRow>;

  /** Ingest one DICOM Part-10 instance (`POST /api/instances`). */
  postInstance(dicomBytes: BinaryInput): Promise<PostInstanceResponse>;

  /** Store one or more DICOM Part-10 instances via STOW-RS (`POST /dicom-web/studies[/{study}]`). */
  stow(instances: BinaryInput | BinaryInput[], studyUid?: string): Promise<DicomDataset>;

  /** QIDO-RS study search (`GET /dicom-web/studies`). */
  qidoStudies(params?: QidoParams): Promise<DicomDataset[]>;

  /** QIDO-RS series search (`GET /dicom-web/studies/{study}/series` or `/dicom-web/series`). */
  qidoSeries(studyUid?: string | null, params?: QidoParams): Promise<DicomDataset[]>;

  /** QIDO-RS instance search (`GET /dicom-web/.../instances`). */
  qidoInstances(
    studyUid?: string | null,
    seriesUid?: string | null,
    params?: QidoParams,
  ): Promise<DicomDataset[]>;

  /** WADO-RS metadata retrieval at study, series, or instance level. */
  wadoMetadata(target: {
    studyUid: string;
    seriesUid?: string;
    sopUid?: string;
  }): Promise<DicomDataset[]>;

  /** WADO-RS frame retrieval (`GET /dicom-web/.../frames/{frame}`). */
  wadoFrame(
    studyUid: string,
    seriesUid: string,
    sopUid: string,
    frame?: number | string | number[],
    opts?: { accept?: string },
  ): Promise<BinaryResponse>;

  /** WADO-RS rendered image retrieval (`/rendered`). */
  wadoRendered(params: WadoRenderedParams): Promise<BinaryResponse>;

  /** WADO-RS thumbnail image retrieval (`/thumbnail`). */
  wadoThumbnail(params: WadoThumbnailParams): Promise<BinaryResponse>;
}
