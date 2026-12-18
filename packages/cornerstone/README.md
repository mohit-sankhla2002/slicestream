# `@slicestream/cornerstone-loader`

Zero-dependency Cornerstone3D image loader and React hook for streaming DICOM slices over the slicestream `SLS1` WebSocket protocol (`docs/PROTOCOL.md`).

## Features

- **Single persistent WebSocket per series** (`SeriesStream` + reference-counted `StreamPool`)
- **Velocity-aware prefetch scheduling**: tracks slice scroll velocity and sends throttled `{ type: "cursor", index, velocity }` updates
- **Bounded LRU slice cache**: automatically evicts old frames and sends `{ type: "evicted", indices }` so the server can resend them if scrolled back
- **Progressive HTJ2K support** (`?progressive=htj2k`): reassembles `FramePart` chunks, sends cumulative `{ type: "ack", bytes }` flow-control acks, emits preview callbacks, and decodes via an optional `htj2kDecoder` (`decodeSamples` or `decodeRgba`)
- **Cornerstone3D `ImageLoaderFn` integration**: handles 8-bit/16-bit signed & unsigned grayscale (`Int16Array`, `Uint16Array`, `Uint8Array`), `MONOCHROME1` inversion, RGB/RGBA, and cancellation (`{ promise, cancelFn }`)
- **React & vanilla DOM helpers**: `createUseSlicestream(React)` and `bindStackNewImage(element, loader)`

## Image ID formats

- Full origin/host:
  `slicestream://localhost:8080/series/1.2.840.113619.2.55/slice/0`
- Relative (uses `options.baseUrl`):
  `slicestream:1.2.840.113619.2.55/0`

## Usage with Cornerstone3D

```js
import { imageLoader } from "@cornerstonejs/core";
import {
  registerSlicestreamLoader,
  bindStackNewImage,
} from "@slicestream/cornerstone-loader";

const loader = registerSlicestreamLoader(imageLoader, {
  baseUrl: "http://localhost:8080",
  maxCacheSlices: 256,
  progressive: false,
});

// Forward STACK_NEW_IMAGE events from a Cornerstone viewport element:
const unbind = bindStackNewImage(viewportElement, loader, {
  baseUrl: "http://localhost:8080",
});

// Later on cleanup:
unbind();
loader.destroy();
```

## React hook

```js
import React from "react";
import { createUseSlicestream } from "@slicestream/cornerstone-loader";

const useSlicestream = createUseSlicestream(React);

function DicomViewport({ seriesUid, element, loader }) {
  useSlicestream(seriesUid, {
    baseUrl: "http://localhost:8080",
    element,
    loader,
    initialCursor: 0,
  });
  return null;
}
```

## Testing

```bash
npm test
# or from repo root:
node --test packages/cornerstone/tests/loader.test.js
```
