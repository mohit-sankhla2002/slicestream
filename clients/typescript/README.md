# `@slicestream/client`

Zero-dependency ESM + TypeScript client for [slicestream](../../README.md) HTTP REST and DICOMweb endpoints.

## Installation

Copy or link this package (`clients/typescript`), or install from a local workspace:

```bash
npm install ./clients/typescript
```

Requires Node.js >= 18 (or any modern browser / runtime with `fetch`, `Blob`, `URLSearchParams`, and `crypto.randomUUID`).

## Usage

```js
import { SlicestreamClient, SlicestreamHttpError } from "@slicestream/client";

const client = new SlicestreamClient({
  baseUrl: "http://127.0.0.1:8080",
  token: process.env.SLICESTREAM_STOW_TOKEN, // optional, used for STOW-RS & POST /api/instances
});

// List series and fetch a raw frame with its metadata header
const series = await client.listSeries();
const { info, data } = await client.getFrame(series[0].uid, 0);
console.log(info.rows, info.columns, data.byteLength);

// Study stability status
const stableStudies = await client.listStudies({ stable: true, limit: 50, offset: 0 });
const studyStatus = await client.getStudy(stableStudies[0].study_uid);

// Ingest via STOW-RS (multipart/related; type="application/dicom")
const stowResult = await client.stow([dicomBytes], "1.2.3.4");

// QIDO-RS & WADO-RS
const matches = await client.qidoStudies({ PatientName: "DOE*", includefield: ["ModalitiesInStudy"] });
const metadata = await client.wadoMetadata({ studyUid: "1.2.3", seriesUid: "1.2.3.1" });
const frame = await client.wadoFrame("1.2.3", "1.2.3.1", "1.2.3.1.1", 1, {
  accept: "image/jphc",
});
const rendered = await client.wadoRendered({
  studyUid: "1.2.3",
  seriesUid: "1.2.3.1",
  sopUid: "1.2.3.1.1",
  frames: [1, 2],
  format: "png",
  window: { center: 40, width: 400, function: "LINEAR" },
  viewport: { width: 512, height: 512 },
  quality: 90,
});
const thumb = await client.wadoThumbnail({
  studyUid: "1.2.3",
  format: "jpeg",
});
```

## Error handling

Non-2xx HTTP responses throw `SlicestreamHttpError` with `.status` and `.body`:

```js
try {
  await client.getStudy("nonexistent");
} catch (err) {
  if (err instanceof SlicestreamHttpError) {
    console.error(err.status, err.body);
  }
}
```

## Testing

```bash
npm test
```
