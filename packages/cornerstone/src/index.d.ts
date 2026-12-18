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
  columnPixelSpacing?: number;
  rowPixelSpacing?: number;
}

export interface FramePart {
  offset: number;
  total: number;
  level: number;
}

export interface FramePartState {
  buf: ArrayBuffer;
  received: number;
  total: number;
  level: number;
  complete: boolean;
}

export interface ParsedImageId {
  baseUrl: string;
  seriesUid: string;
  index: number;
}

export interface ParsedSlsFrame {
  index: number;
  info: FrameInfo;
  part: FramePart | null;
  data: ArrayBuffer;
}

export interface DecodedSamplesResult {
  width: number;
  height: number;
  pixelData: Int8Array | Uint8Array | Int16Array | Uint16Array | Uint8ClampedArray;
  samplesPerPixel?: number;
  minPixelValue?: number;
  maxPixelValue?: number;
}

export interface DecodedRgbaResult {
  width: number;
  height: number;
  rgba: Uint8ClampedArray;
}

export interface Htj2kDecoder {
  decodeSamples?: (
    codestreamBytes: Uint8Array,
    skipRes: number,
    info: FrameInfo,
  ) => DecodedSamplesResult | Promise<DecodedSamplesResult>;
  decodeRgba?: (
    codestreamBytes: Uint8Array,
    skipRes: number,
    info: FrameInfo,
  ) => DecodedRgbaResult | Promise<DecodedRgbaResult>;
}

export interface StoredFrame {
  index: number;
  info: FrameInfo;
  data: ArrayBuffer;
  partState: FramePartState | null;
  complete: boolean;
  decoded?: DecodedSamplesResult | DecodedRgbaResult;
}

export interface PreviewEvent {
  index: number;
  info: FrameInfo;
  decoded: DecodedSamplesResult | DecodedRgbaResult;
  partState: FramePartState;
  complete: false;
}

export interface SeriesSummary {
  uid: string;
  description?: string;
  modality?: string;
  sliceCount: number;
  first?: FrameInfo | null;
}

export interface SeriesStreamOptions {
  progressive?: boolean;
  /** `"credit"`: ack-paced plain stream (`?flow=credit`); ignored when progressive. */
  flow?: "credit" | null;
  maxCacheSlices?: number;
  WebSocket?: typeof WebSocket;
  htj2kDecoder?: Htj2kDecoder | null;
  cursorThrottleMs?: number;
  minPreviewBytes?: number;
  fallbackToPlain?: boolean;
  onPreview?: (event: PreviewEvent) => void;
  onSeries?: (series: SeriesSummary) => void;
  onError?: (error: Error) => void;
  now?: () => number;
}

export interface SeriesStreamStats {
  baseUrl: string;
  seriesUid: string;
  sliceCount: number | null;
  cachedSlices: number;
  partialSlices: number;
  pendingSlices: number;
  cursor: number | null;
  velocity: number;
  progressive: boolean;
  credit: boolean;
  ackBytes: number;
  evictedCount: number;
  framesReceived: number;
  connected: boolean;
  closed: boolean;
}

export interface CornerstoneImage {
  imageId: string;
  minPixelValue: number;
  maxPixelValue: number;
  slope: number;
  intercept: number;
  windowCenter: number;
  windowWidth: number;
  rows: number;
  columns: number;
  height: number;
  width: number;
  color: boolean;
  rgba: boolean;
  columnPixelSpacing: number;
  rowPixelSpacing: number;
  invert: boolean;
  sizeInBytes: number;
  getPixelData: () => Int8Array | Uint8Array | Int16Array | Uint16Array | Uint8ClampedArray;
}

export interface SlicestreamLoaderOptions extends SeriesStreamOptions {
  baseUrl?: string;
  pool?: StreamPool;
}

export interface CornerstoneImageLoadObject {
  promise: Promise<CornerstoneImage>;
  cancelFn: () => void;
}

export interface SlicestreamLoader {
  loadImage: (imageId: string) => CornerstoneImageLoadObject;
  setCursor: {
    (baseUrl: string, seriesUid: string, index: number): void;
    (seriesUid: string, index: number): void;
  };
  getStream: {
    (baseUrl: string, seriesUid: string): SeriesStream | null;
    (seriesUid: string): SeriesStream | null;
  };
  destroy: () => void;
  pool: StreamPool;
}

export interface CornerstoneImageLoaderRegistry {
  registerImageLoader: (scheme: string, loaderFn: (imageId: string) => CornerstoneImageLoadObject) => void;
}

export interface BindStackNewImageOptions {
  baseUrl?: string;
  seriesUid?: string;
  eventName?: string;
}

export interface UseSlicestreamOptions extends SeriesStreamOptions {
  baseUrl?: string;
  element?: EventTarget | null;
  pool?: StreamPool;
  loader?: SlicestreamLoader;
  stream?: SeriesStream;
  closeOnUnmount?: boolean;
  eventName?: string;
  initialCursor?: number;
}

export interface UseSlicestreamResult {
  readonly stream: SeriesStream | null;
  streamRef: { current: SeriesStream | null };
  setCursor: (index: number) => void;
}

export declare const NATIVE_TRANSFER_SYNTAXES: Set<string>;
export declare const HTJ2K_TRANSFER_SYNTAXES: Set<string>;
export declare const DEFAULT_WINDOW_LEVEL: Readonly<{ center: number; width: number }>;

export declare function parseImageId(imageId: string, defaultBaseUrl?: string): ParsedImageId;
export declare function buildStreamUrl(
  baseUrl: string,
  seriesUid: string,
  options?: { progressive?: boolean; flow?: "credit" | null },
): string;
export declare function parseSlsFrame(buf: ArrayBuffer | ArrayBufferView): ParsedSlsFrame | null;
export declare function applyFramePart(
  existing: FramePartState | null | undefined,
  part: FramePart,
  chunk: ArrayBuffer | ArrayBufferView,
): FramePartState;
export declare function decompositionLevels(rows: number, columns: number): number;
export declare function skipResForPart(
  part: { complete?: boolean; level?: number } | null | undefined,
  totalLevels?: number,
): number;
export declare function windowLevel(info?: Partial<FrameInfo>): { center: number; width: number };
export declare function encodeCursorMessage(index: number, velocity?: number): string;
export declare function encodeEvictedMessage(indices: number[]): string;
export declare function encodeAckMessage(bytes: number): string;

export declare class SeriesStream {
  baseUrl: string;
  seriesUid: string;
  progressive: boolean;
  flow: "credit" | null;
  credit: boolean;
  maxCacheSlices: number;
  url: string;
  series: SeriesSummary | null;
  sliceCount: number | null;
  first: FrameInfo | null;
  cursor: number | null;
  velocity: number;
  closed: boolean;

  constructor(baseUrl: string, seriesUid: string, options?: SeriesStreamOptions);
  setCursor(index: number): void;
  requestSlice(index: number, options?: { signal?: AbortSignal }): Promise<StoredFrame>;
  close(): void;
  stats(): SeriesStreamStats;
}

export declare class StreamPool {
  defaultOptions: SeriesStreamOptions;
  readonly size: number;

  constructor(defaultOptions?: SeriesStreamOptions);
  acquire(baseUrl: string, seriesUid: string, options?: SeriesStreamOptions): SeriesStream;
  get(baseUrl: string, seriesUid: string): SeriesStream | null;
  release(baseUrl: string, seriesUid: string): void;
  destroy(): void;
}

export declare function buildCornerstoneImage(
  imageId: string,
  frame: { info: FrameInfo; data?: ArrayBuffer | ArrayBufferView; decoded?: DecodedSamplesResult | DecodedRgbaResult },
): CornerstoneImage;

export declare function createSlicestreamLoader(options?: SlicestreamLoaderOptions): SlicestreamLoader;

export declare function registerSlicestreamLoader(
  imageLoader: CornerstoneImageLoaderRegistry,
  options?: SlicestreamLoaderOptions,
): SlicestreamLoader;

export declare function bindStackNewImage(
  element: EventTarget | null | undefined,
  target: SeriesStream | SlicestreamLoader | ((index: number, detail: unknown) => void),
  options?: BindStackNewImageOptions,
): () => void;

export declare function createUseSlicestream(React: {
  useEffect: (effect: () => void | (() => void), deps?: readonly unknown[]) => void;
  useRef: <T>(initial: T) => { current: T };
}): (seriesUid: string | null | undefined, options?: UseSlicestreamOptions) => UseSlicestreamResult;
