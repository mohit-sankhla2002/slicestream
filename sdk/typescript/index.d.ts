import type http from "node:http";

export interface PluginOptions {
  name?: string;
  secret?: string;
  config?: Record<string, unknown>;
}

export interface StoredEvent {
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

export function signPayload(secret: string, body: Buffer | Uint8Array | string): string;
export function verifySignature(
  secret: string,
  body: Buffer | Uint8Array | string,
  headerValue: string | undefined | null,
): boolean;

export class SliceStreamPlugin {
  name: string;
  secret: string;
  config: Record<string, unknown>;

  constructor(opts?: PluginOptions);
  onInstanceStored(fn: (ev: StoredEvent) => unknown): this;
  onStudyStable(fn: (ev: Record<string, unknown>) => unknown): this;
  onDeleted(fn: (ev: DeletedEvent) => unknown): this;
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
