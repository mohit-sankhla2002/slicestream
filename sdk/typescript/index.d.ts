import type http from "node:http";

export const ALL_EVENTS: readonly [
  "instance.stored",
  "study.stable",
  "study.deleted",
  "series.deleted",
  "instance.deleted",
  "study.anonymized",
  "study.modified",
  "routing.completed",
  "routing.failed",
  "archive.completed",
  "archive.failed",
];

export type SliceStreamEventName = (typeof ALL_EVENTS)[number];

export interface PluginOptions {
  name?: string;
  secret?: string;
  config?: Record<string, unknown>;
}

export interface StoredEvent {
  study_instance_uid?: string;
  series_instance_uid: string;
  sop_instance_uid: string;
}

export interface DeletedEvent {
  scope: "study" | "series" | "instance";
  study_uid?: string | null;
  series_uid?: string | null;
  sop_uid?: string | null;
  deleted_instances: number;
  deleted_series: number;
  deleted_studies: number;
}

export interface StudyTransformEvent {
  source_study_uid: string;
  study_instance_uid: string;
  series_uids: string[];
  instances_created: number;
  failed: number;
}

export interface RoutingEvent {
  job_id: number;
  rule_name: string;
  target_type: string;
  target_uid: string;
  destination: string;
  attempts: number;
  error?: string;
}

export interface ArchiveEvent {
  job_id: string;
  upload_id: number;
  name: string;
  status: string;
  reason?: string | null;
  entries_seen?: number;
  bytes_expanded?: number;
}

export interface BeforeStoreMeta {
  sop_instance_uid?: string | null;
  series_instance_uid?: string | null;
  study_instance_uid?: string | null;
  sop_class_uid?: string | null;
  transfer_syntax_uid?: string | null;
  modality?: string | null;
  patient_id?: string | null;
  study_description?: string | null;
  source?: string | null;
  calling_ae?: string | null;
}

export type BeforeStoreDecision =
  | { decision: "accept" }
  | { decision: "reject"; status?: number; reason?: string };

export interface RouteMeta {
  study_instance_uid: string;
  series_instance_uid: string;
  sop_instance_uid: string;
  modality?: string | null;
  patient_id?: string | null;
  source?: string | null;
}

export interface PluginHttpRequest {
  method: string;
  subpath: string;
  query: string;
  headers: http.IncomingHttpHeaders;
  body: Buffer;
  subject: string | null;
  roles: string[];
}

export interface PluginHttpResponse {
  status?: number;
  body: unknown;
}

export interface WsEventFrame {
  type: "event";
  seq: number;
  event: SliceStreamEventName | string;
  timestamp: number;
  orthanc: {
    Seq: number;
    ChangeType: string;
    ResourceType: string;
    ID: string;
    Path: string;
    Date: string;
  };
  data: Record<string, unknown>;
}

export interface WsRpcResponse {
  type: "response";
  id?: string;
  status: number;
  content_type?: string;
  headers?: Record<string, string>;
  body?: unknown;
  body_base64?: string;
  error?: string;
}

export function signPayload(secret: string, body: Buffer | Uint8Array | string): string;
export function verifySignature(
  secret: string,
  body: Buffer | Uint8Array | string,
  headerValue: string | undefined | null,
): boolean;

export class SliceStreamPlugin {
  name: string;
  apiUrl: string;
  secret: string;
  config: Record<string, unknown>;

  constructor(opts?: PluginOptions);
  onEvent(eventName: SliceStreamEventName | "*", fn: (...args: unknown[]) => unknown): this;
  onInstanceStored(fn: (ev: StoredEvent) => unknown): this;
  onStudyStable(fn: (ev: Record<string, unknown>) => unknown): this;
  onDeleted(fn: (ev: DeletedEvent) => unknown): this;
  onStudyAnonymized(fn: (ev: StudyTransformEvent) => unknown): this;
  onStudyModified(fn: (ev: StudyTransformEvent) => unknown): this;
  onRoutingCompleted(fn: (ev: RoutingEvent) => unknown): this;
  onRoutingFailed(fn: (ev: RoutingEvent) => unknown): this;
  onArchiveCompleted(fn: (ev: ArchiveEvent) => unknown): this;
  onArchiveFailed(fn: (ev: ArchiveEvent) => unknown): this;
  onBeforeStore(fn: (meta: BeforeStoreMeta) => BeforeStoreDecision | Promise<BeforeStoreDecision>): this;
  onRouteDecide(fn: (meta: RouteMeta) => string[] | Promise<string[]>): this;
  route(
    method: string,
    path: string,
    fn: (req: PluginHttpRequest) => PluginHttpResponse | Promise<PluginHttpResponse>,
  ): this;
  createServer(): http.Server;
  listen(opts?: { host?: string; port?: number }): Promise<{ server: http.Server; port: number }>;
}

export class SliceStreamWebSocketClient {
  url: string;
  lastSeq: number;

  constructor(
    baseUrl: string,
    opts?: { token?: string; since?: number; events?: string[]; studyUid?: string },
  );
  static buildUrl(
    baseUrl: string,
    opts?: { token?: string; since?: number; events?: string[]; studyUid?: string },
  ): string;
  onEvent(fn: (ev: WsEventFrame) => void): () => void;
  onMessage(fn: (msg: Record<string, unknown>) => void): () => void;
  connect(): Promise<this>;
  send(obj: Record<string, unknown>): void;
  subscribe(opts?: { events?: string[]; studyUid?: string; since?: number }): void;
  unsubscribe(): void;
  request(
    method: string,
    path: string,
    opts?: { body?: unknown; bodyBase64?: string; headers?: Record<string, string> },
  ): Promise<WsRpcResponse>;
  changes(opts?: { since?: number; limit?: number }): Promise<Record<string, unknown>>;
  history(opts?: { since?: number; limit?: number; event?: string }): Promise<Record<string, unknown>>;
  close(): void;
}
