# DICOM conformance statement (DIMSE, storage ingest, and DICOMweb read)

This statement covers the DIMSE SCP (Verification, Storage, and Query/Retrieve),
the HTTP STOW-RS ingest endpoint, and the DICOMweb read routes of slicestream.
It is not a full DICOM Conformance Statement per PS3.2. It lists what the
server accepts and returns.

## Implementation identity

| Item | Value |
|---|---|
| Implementation Class UID | `2.25.74886492046038186129868855052748391807` |
| Implementation Version Name | `SLICESTREAM_010` |
| Default AE title | `SLICESTREAM` |
| Default DIMSE port | 11112 |

## DIMSE roles

For Verification, Storage, and Query/Retrieve (C-FIND, C-MOVE, C-GET),
slicestream acts as an SCP. For C-MOVE sub-operations, it acts as a Storage SCU
and initiates an outbound association to the configured destination AE in
`[[dimse.move_destinations]]`. For C-GET sub-operations, it sends C-STORE-RQ
messages back over the existing association as an SCU when negotiated via
SCP/SCU role selection.

| SOP class | UID | Role |
|---|---|---|
| Verification | `1.2.840.10008.1.1` | SCP |
| Any Storage SOP class | — | SCP (and SCU for C-MOVE / C-GET sub-operations) |
| Patient Root Query/Retrieve Information Model - FIND | `1.2.840.10008.5.1.4.1.2.1.1` | SCP |
| Patient Root Query/Retrieve Information Model - MOVE | `1.2.840.10008.5.1.4.1.2.1.2` | SCP |
| Patient Root Query/Retrieve Information Model - GET | `1.2.840.10008.5.1.4.1.2.1.3` | SCP |
| Study Root Query/Retrieve Information Model - FIND | `1.2.840.10008.5.1.4.1.2.2.1` | SCP |
| Study Root Query/Retrieve Information Model - MOVE | `1.2.840.10008.5.1.4.1.2.2.2` | SCP |
| Study Root Query/Retrieve Information Model - GET | `1.2.840.10008.5.1.4.1.2.2.3` | SCP |

Negotiation is promiscuous. The SCP registers Verification, the six
Patient/Study Root Q/R SOP classes above, and accepts any other proposed
abstract syntax (such as any Storage SOP class) at association time. A C-STORE
whose SOP class is not a storage class gets status `0x0122`. When `[dimse]
query_retrieve_enabled = false`, C-FIND, C-MOVE, and C-GET requests return
`0x0211` (unrecognized operation). Other unsupported DIMSE commands also get
`0x0211`.

**SCP/SCU role selection.** During association negotiation, the SCP accepts the
peer's requested SCU/SCP role selection sub-items (`scu` and `scp` flags
echoed as proposed). Peers invoking C-GET must propose SCP role selection (for
example `scu = true, scp = true` or `scp = true`) on the Storage SOP classes
they expect to receive over the association.

If `require_called_ae_title` is true (the default), the called AE title must
match the configured one, or the association is rejected. If `allowed_peers` is
not empty, only the listed calling AE titles are accepted.

AE titles are not authentication: any host that can reach the port can claim
any calling AE title. Set `allowed_peers` and also restrict the DIMSE port to
known modality and PACS addresses with a firewall.

## Association limits and timeouts

At most `max_associations` associations (default 64) run at once. A TCP
connection beyond the limit is closed at once, without an A-ASSOCIATE-RJ.
A connection must complete association negotiation within
`handshake_timeout_secs` (default 30 s), or it is closed and its slot freed.
An established association that receives no DIMSE command for
`idle_timeout_secs` (default 300 s) while no operation is in progress is
aborted (A-ABORT). While a data set is being received, each PDU must arrive
within `read_timeout_secs`.

## Accepted transfer syntaxes

The SCP accepts every transfer syntax in `dicom-transfer-syntax-registry`
0.10.1 whose data set it can read, including encapsulated (compressed) ones.
Pixel data is never decoded or transcoded on ingest. Instances are stored
exactly as received, wrapped in a Part-10 file.

Deflated Explicit VR Little Endian (`1.2.840.10008.1.2.1.99`) is supported for
storage, scanning, WADO-RS frame retrieval (served as native Explicit VR Little
Endian pixels), and `/rendered`/`/thumbnail` rasterization. JPIP Referenced
Deflate (`1.2.840.10008.1.2.4.95`) and JPIP HTJ2K Referenced Deflate
(`1.2.840.10008.1.2.4.205`) are not supported for storage: the SCP rejects a
presentation context that proposes only these (result "transfer syntaxes not
supported"); other presentation contexts of the association are still accepted.
A JPIP-deflated instance sent with STOW-RS or `POST /api/instances` fails with
0xC000 (`unsupported transfer syntax`), and nothing is stored.

## Status codes

| Condition | C-STORE status | STOW-RS FailureReason (0008,1197) |
|---|---|---|
| stored / duplicate | 0x0000 | — (in ReferencedSOPSequence) |
| cannot parse dataset | 0xC000 | 0xC000 |
| missing SOP/Study/Series UID | 0xC000 | 0xC000 |
| command vs dataset UID mismatch | 0xA900 | n/a |
| URL Study UID ≠ dataset Study UID | n/a | 0xC409 (dcm4chee convention) |
| SOP class not a storage class | 0x0122 | 0x0122 |
| exceeds `max_instance_bytes` | 0xA700 | 0xA700 |
| disk/index I/O failure | 0xA700 | 0xA700 |
| unknown DIMSE command | 0x0211 | n/a |

## Query/Retrieve SCP (C-FIND, C-MOVE, C-GET)

Query/Retrieve is enabled by default (`[dimse] query_retrieve_enabled = true`).
Incoming Q/R identifier datasets are capped at 1 MiB (`0xA700` if exceeded).

### C-FIND

**Query levels.** `QueryRetrieveLevel` `(0008,0052)` is matched
case-insensitively after trimming whitespace and NUL padding:

- `PATIENT`: supported on Patient Root FIND (`1.2.840.10008.5.1.4.1.2.1.1`)
  only (`0xA900` on Study Root).
- `STUDY`, `SERIES`, `IMAGE`: supported on both Patient Root and Study Root
  FIND (`1.2.840.10008.5.1.4.1.2.2.1`).
- Missing or any other `QueryRetrieveLevel` returns `0xA900`.

**Matching keys.**

- **`PATIENT` level (Patient Root):** `PatientID` `(0010,0020)` (case-sensitive)
  and `PatientName` `(0010,0010)` (case-insensitive).
- **`STUDY`, `SERIES`, and `IMAGE` levels:**
  - *Study / Patient:* `PatientID` `(0010,0020)`, `PatientName` `(0010,0010)`,
    `StudyInstanceUID` `(0020,000D)`, `StudyDate` `(0008,0020)`, `StudyTime`
    `(0008,0030)`, `AccessionNumber` `(0008,0050)`, `StudyID` `(0020,0010)`,
    `StudyDescription` `(0008,1030)`, `ReferringPhysicianName` `(0008,0090)`,
    `ModalitiesInStudy` `(0008,0061)`.
  - *Series:* `SeriesInstanceUID` `(0020,000E)`, `Modality` `(0008,0060)`,
    `SeriesNumber` `(0020,0011)`, `SeriesDescription` `(0008,103E)`,
    `PerformedProcedureStepStartDate` `(0040,0244)`,
    `PerformedProcedureStepStartTime` `(0040,0245)`.
  - *Instance:* `SOPInstanceUID` `(0008,0018)`, `SOPClassUID` `(0008,0016)`,
    `InstanceNumber` `(0020,0013)`.

Higher-level keys filter lower-level queries (for example `PatientID` or
`StudyInstanceUID` at `SERIES` or `IMAGE` level); keys below the query level
are ignored when filtering.

**Matching rules.**

- **Universal:** zero-length or whitespace-only values match all records.
- **List matching:** multi-valued elements or backslash-separated (`\`) strings
  match any listed non-empty value (supported on UID keys, `ModalitiesInStudy`,
  and other matching keys). For `ModalitiesInStudy`, a study matches when any of
  its series has any listed modality.
- **Wildcards:** `*` and `?` match via SQLite `GLOB` (with `[` and `]`
  escaped as literals).
- **Ranges:** `from-to` (with either end open, e.g. `20260101-` or `-120000`) on
  date and time keys (`StudyDate`, `PerformedProcedureStepStartDate`,
  `StudyTime`, `PerformedProcedureStepStartTime`). A single time value without
  `-` matches the entire period it names (e.g. `12` matches `120000`–`125959`).
- **Case sensitivity:** `PatientName` and `ReferringPhysicianName` match
  case-insensitively (Unicode case-folding for exact, list, and wildcard
  queries). All other keys are case-sensitive (`SeriesNumber` and
  `InstanceNumber` compare as integers for exact/list queries).

**Return keys and limits.** Every C-FIND response includes
`SpecificCharacterSet` (`ISO_IR 192`), `QueryRetrieveLevel`, `RetrieveAETitle`
(configured `[dimse] ae_title`), `InstanceAvailability` (`ONLINE`), and the
level's unique key(s) (`PatientID` at `PATIENT`; `StudyInstanceUID` at `STUDY`;
`StudyInstanceUID` + `SeriesInstanceUID` at `SERIES`; `StudyInstanceUID` +
`SeriesInstanceUID` + `SOPInstanceUID` at `IMAGE`). Requested tags are
populated from the index when supported (`PatientName`, `PatientBirthDate`,
`PatientSex`, `NumberOfPatientRelatedStudies`,
`NumberOfPatientRelatedSeries`, `NumberOfPatientRelatedInstances` at `PATIENT`;
and the corresponding Study, Series, and Instance fields including
`ModalitiesInStudy`, `NumberOfStudyRelatedSeries`,
`NumberOfStudyRelatedInstances`, `NumberOfSeriesRelatedInstances`,
`NumberOfFrames`, `Rows`, `Columns`, and `BitsAllocated` at `STUDY`/`SERIES`/
`IMAGE`); unsupported or unpopulated requested tags are returned with empty
values. Results are capped at `[dimse] max_find_results` (default `1000`).
`C-CANCEL-RQ` (`0x0FFF`) is polled between matches and ends the search with
status `0xFE00`. Pending matches always carry status `0xFF00` (`0xFF01` is not
used).

### C-MOVE and C-GET

**Identifier matching.** Both Patient Root and Study Root MOVE/GET accept
`QueryRetrieveLevel` `PATIENT` (Patient Root only), `STUDY`, `SERIES`, and
`IMAGE`. Unique key values (`PatientID`, `StudyInstanceUID`,
`SeriesInstanceUID`, `SOPInstanceUID`) may be single values or `\`-separated
lists; the unique key for the requested level must be non-empty (`0xA900`
otherwise). Higher-level keys present in the identifier narrow the match.
Matched instances are transferred in study, series, slice-position,
instance-number, and internal-id order. If zero instances match, the SCP
returns `0x0000` immediately with zero sub-operation counts.

**C-MOVE destinations.** `MoveDestination` `(0000,0600)` is matched (trimmed)
against `[[dimse.move_destinations]]` (`ae_title` and `addr`). An unconfigured
destination returns `0xA801` (Move Destination Unknown). For a known
destination, the server opens an outbound association using
`[dimse] ae_title` as Calling AE Title, `dest.ae_title` as Called AE Title, and
`[dimse] connect_timeout_secs` (default `30 s`), proposing each matched SOP
Class UID with its stored transfer syntaxes plus `Explicit VR Little Endian`
and `Implicit VR Little Endian`. Outbound C-STORE-RQ commands carry
`MoveOriginatorApplicationEntityTitle` `(0000,1030)` and
`MoveOriginatorMessageID` `(0000,1031)`. If the outbound association fails, the
SCP returns `0xA702` with `NumberOfFailedSuboperations` set to the total
matched count.

**C-GET sub-operations.** C-GET sends C-STORE-RQ sub-operations over the
existing association using presentation contexts negotiated with SCP/SCU role
selection (without Move Originator tags).

**Transfer syntax selection.** For each instance to send over C-MOVE or C-GET:

1. **Passthrough:** if the peer accepted a presentation context for the
   instance's SOP Class UID with the instance's stored transfer syntax, the
   stored dataset (without the Part-10 128-byte preamble, `DICM` prefix, or
   group `0002` file meta header) is streamed directly from `BlobStore` in PDV
   chunks bounded by the peer's `max_pdu_length`.
2. **Uncompressed fallback re-encoding:** otherwise, if the stored transfer
   syntax is uncompressed (`Implicit VR Little Endian` `1.2.840.10008.1.2`,
   `Explicit VR Little Endian` `1.2.840.10008.1.2.1`, or
   `Explicit VR Big Endian` `1.2.840.10008.1.2.2`), the SCP selects an accepted
   `Explicit VR Little Endian` context first, or `Implicit VR Little Endian`
   second, and re-encodes the dataset into that syntax.
3. **Compressed instances:** if a compressed instance's stored transfer syntax
   was not accepted by the peer, the instance is not transcoded; its
   sub-operation is counted as failed and its SOP Instance UID is recorded in
   `FailedSOPInstanceUIDList`.

**Sub-operation progress, cancellation, and failures.** While
`NumberOfRemainingSuboperations > 0`, the SCP sends `0xFF00` (Pending) C-MOVE-RSP
/ C-GET-RSP messages carrying remaining, completed, failed, and warning counts.
`C-CANCEL-RQ` is polled between sub-operations (and while waiting for C-GET
C-STORE-RSP) and stops further transfers with final status `0xFE00`. Sub-store
status `0x0000` increments completed; `0xB000..=0xBFFF` increments warning;
other statuses, unaccepted presentation contexts, or I/O errors increment
failed and append the SOP Instance UID to `(0008,0058)`
`FailedSOPInstanceUIDList`. If any sub-operation failed or warned, the final
response carries status `0xB000`; when `FailedSOPInstanceUIDList` is non-empty,
the final response includes a dataset containing `(0008,0058)`.

### Query/Retrieve status codes

| Status | Meaning |
|---|---|
| `0x0000` | Success (all matches/sub-operations completed without error or warning, or zero instances matched C-MOVE/C-GET) |
| `0xFF00` | Pending (C-FIND match dataset follows; C-MOVE/C-GET sub-operation progress counts while remaining > 0) |
| `0xFE00` | Cancelled in response to `C-CANCEL-RQ` |
| `0xB000` | Sub-operations complete with one or more failures or warnings; final dataset carries `(0008,0058)` `FailedSOPInstanceUIDList` when any sub-operation failed |
| `0x0122` | Refused: SOP Class not supported |
| `0x0211` | Refused: unrecognized operation (including when `[dimse] query_retrieve_enabled = false`) |
| `0xA700` | Out of resources (identifier > 1 MiB or index query failure) |
| `0xA702` | Unable to perform sub-operations (failed to establish outbound C-MOVE association) |
| `0xA801` | Move Destination Unknown (`MoveDestination` not in `[[dimse.move_destinations]]`) |
| `0xA900` | Identifier does not match SOP Class (missing/invalid `QueryRetrieveLevel`, `PATIENT` on Study Root, or empty unique key list on retrieve) |
| `0xC000` | Unable to process (missing or unparseable identifier dataset) |

## HTTP surface

| Method and path | Purpose |
|---|---|
| `POST /dicom-web/studies` | STOW-RS |
| `POST /dicom-web/studies/{study}` | STOW-RS, restricted to one study |
| `POST /api/instances` | One Part-10 file, `Content-Type: application/dicom`. Returns JSON with `status` (`stored`, `duplicate`, ...). |
| `POST /api/archives` | An archive, NIfTI or DICOM file as the raw body. Returns 202 with a job id. See [Archive ingest](#archive-ingest). |
| `GET /api/archives/{job}` | Progress and results of an archive job. |
| `GET /metrics` | Prometheus text exposition metrics (`text/plain; version=0.0.4; charset=utf-8`). |
| `GET /openapi.json` | OpenAPI 3.1.0 specification (`application/json`; static copy at `docs/openapi.json`). |

STOW-RS requests use `Content-Type: multipart/related; type="application/dicom"`.
Responses are `application/dicom+json` and hold (0008,1190) RetrieveURL,
(0008,1198) FailedSOPSequence and (0008,1199) ReferencedSOPSequence. A
FailedSOPSequence item carries (0008,1150) / (0008,1155) whenever the part's
header could be parsed.

The RetrieveURLs follow the WADO-RS layout
(`/dicom-web/studies/{study}/series/{series}/instances/{instance}`) and can be
fetched with [WADO-RS](#wado-rs).

| HTTP status | Meaning |
|---|---|
| 200 | All parts stored |
| 202 | Some parts stored, some failed |
| 409 | No part stored |
| 415 | Content-Type is not `multipart/related; type="application/dicom"` |
| 413 | Request exceeds `max_request_bytes` |
| 400 | Malformed multipart body |
| 401 | A `stow_token` is configured and the bearer token is missing or wrong |
| 421 | The `Host` header is not in `allowed_hosts` (any route) |

RetrieveURLs start with `[http] public_url` when it is set (for example
`https://example.org/pacs` behind a reverse proxy). Otherwise they start with
`http://<Host header>`.

Ingest routes never send CORS headers. Read routes send them only for the
origins in `[http] cors_allowed_origins` (default: none). Every route checks
the `Host` header against `[http] allowed_hosts` (default: `localhost`,
`127.0.0.1`, `[::1]` and the host of `[http] addr`).

## DICOMweb read

The DICOMweb read routes answer `GET` (and `HEAD`). `[dicomweb] enabled =
false` unmounts them: they then return 404. STOW-RS is not affected.

By default (`[auth] enabled = false`) they have no authentication: anyone who
can reach the HTTP port can read patient data through them. The default `[http]
addr` is `127.0.0.1`; on any other address with `[auth]` disabled the server
logs a warning at startup. When `[auth] enabled = true`, DICOMweb read routes
require a valid bearer token with at least the `reader` role (see
[Production controls](#production-controls)).

They are read routes, so they send CORS headers only for the origins in
`[http] cors_allowed_origins`. A preflight may ask for the `Accept` request
header. Responses expose `Warning` to scripts.

### QIDO-RS

| Method and path | Returns |
|---|---|
| `GET /dicom-web/studies` | Studies |
| `GET /dicom-web/series` | Series of all studies |
| `GET /dicom-web/instances` | Instances of all studies |
| `GET /dicom-web/studies/{study}/series` | Series of one study |
| `GET /dicom-web/studies/{study}/instances` | Instances of one study |
| `GET /dicom-web/studies/{study}/series/{series}/instances` | Instances of one series |

**Media type.** Results are `application/dicom+json`. An `Accept` of
`application/dicom+json`, `application/json`, `*/*`, or no `Accept` at all
gives JSON. A request that accepts only other types (for example
`application/dicom+xml`) gets 406. Results are gzip or Brotli compressed when
`Accept-Encoding` allows it. They are streamed 64 results at a time, with
the stored metadata `includefield` needs read for those 64 only. A failure
after the response has started ends the body early; the client sees a
broken stream.

**Matching keys.** By keyword (`PatientName=`) or by tag (`00100010=`). Keys
of a higher level also work at lower levels (`/dicom-web/series?PatientID=X`).

| Level | Keys |
|---|---|
| Study | Study Date, Study Time, Accession Number, Modalities in Study, Referring Physician's Name, Patient's Name, Patient ID, Study Instance UID, Study ID, Study Description |
| Series | Modality, Series Instance UID, Series Number, Performed Procedure Step Start Date, Performed Procedure Step Start Time, Series Description, Request Attributes Sequence |
| Instance | SOP Class UID, SOP Instance UID, Instance Number |

**Match types.**

- Single value. Patient's Name and Referring Physician's Name ignore case
  (also for non-ASCII letters). Every other value matches exactly. A single
  time (`12`) matches the whole period it names.
- List of values on the UID keys and on Modalities in Study, separated by
  commas or backslashes (`\`, or `%5C` URL-encoded; OHIF uses it for
  several Study Instance UIDs). A study matches Modalities in Study when it
  has a series of any listed modality. At most 1000 values; a longer list
  gets 400.
- Universal (empty value): matches everything.
- Wildcard `*` and `?` on text keys (not on UIDs, dates or times). Only the
  two name keys ignore case.
- Range on dates and times (`20260101-20260131`), with either end open.

**Other parameters.**

- `includefield`: repeatable and comma-separated, by keyword or tag, or `all`.
- `limit`: default and maximum are `[dicomweb] max_results` (1000).
- `offset`: matches to skip. Results are in storage order, so paging is
  stable.
- `fuzzymatching`: `true` is answered with literal matching and a warning.

**Returned attributes.** Each result has the attributes of PS3.18 Tables
10.6.3-3 (study), 10.6.3-4 (series) or 10.6.3-5 (instance) that the
instance has, plus the attributes used as matching keys. Series of all
studies also carry the study attributes; instances carry the series
attributes unless the path names the series, and the study attributes unless
it names the study (PS3.18 10.6.3.3). Series and instance results always
carry Study Instance UID, and instance results Series Instance UID.

The server computes Number of Study Related Series and Instances, Number of
Series Related Instances, Modalities in Study, Retrieve URL (0008,1190),
Instance Availability (`ONLINE`) and Specific Character Set (`ISO_IR 192`).
Other attributes come from the index. An attribute the index holds but that
is empty is returned without a value.

`includefield` attributes the index does not hold come from the stored
metadata of a representative instance: the instance with the lowest internal
id in the study or series (at instance level, the instance itself).
`includefield=all` adds the Patient, General Study and Patient Study modules
at study level, the General Series module at series level, and every
attribute of the instance at instance level. An attribute that holds a bulk
value (also inside a sequence) is never returned: QIDO-RS gives no
BulkDataURIs.

**Warnings.** Each is one `Warning` header of the form
`299 <service>: "<text>"`, where `<service>` is the server's base URI (PS3.18
8.3.4.2):

| When | Text |
|---|---|
| `fuzzymatching=true` | `The fuzzymatching parameter is not supported. Only literal matching has been performed.` |
| More matches exist after this page | `There are additional results that can be requested` |
| Some query parameters were ignored | `The following query parameters were ignored: <names>` |

**Status codes.**

| HTTP status | Meaning |
|---|---|
| 200 | Search done. No match gives an empty array `[]` (PS3.18 8.3.4.4.1, Table 10.6.3-1). |
| 400 | Invalid value for a supported parameter (bad date, time or number, unknown `includefield` attribute, a repeated key, bad percent-encoding) or a list over 1000 values. The plain-text body names the parameter. |
| 404 | `[dicomweb] enabled = false` |
| 406 | The request accepts no JSON type |
| 421 | The `Host` header is not in `allowed_hosts` |

**Deviations and choices.**

- Unknown query parameters, attributes that are not matching keys, and keys
  of a lower level (Modality in a study search) are ignored, with a
  warning. PS3.18 8.3: "The origin server shall ignore any unsupported
  Query Parameters."
- No fuzzy matching; Patient's Name matching ignores case instead.
- Request Attributes Sequence keys: an empty value matches every series;
  any other value matches none. Request attributes are not indexed.
- `includefield` may name attributes of any level. At study level a series
  or instance attribute (for example Modality, which OHIF asks for) is taken
  from the representative instance. PS3.18 10.6.3.3.1 says such attributes
  are not returned at study level.
- Timezone Offset From UTC (0008,0201) and Request Attributes Sequence
  (0040,0275) are not indexed. They are returned only when `includefield`
  names them.
- The "more results" warning does not say how many: the server stops
  counting after the page. PS3.18 8.3.4.4.1 words it as `There are
  <remaining> additional results that can be requested`.
- Modalities in Study matches one modality per query. A study matches when
  any of its series has it. A wildcard on this key matches nothing.

### WADO-RS

| Method and path | Returns |
|---|---|
| `GET /dicom-web/studies/{study}` | Every instance of the study |
| `GET /dicom-web/studies/{study}/series/{series}` | Every instance of the series |
| `GET /dicom-web/studies/{study}/series/{series}/instances/{instance}` | One instance |
| `GET /dicom-web/studies/{study}/metadata` | DICOM JSON of every instance of the study |
| `GET /dicom-web/studies/{study}/series/{series}/metadata` | DICOM JSON of every instance of the series |
| `GET /dicom-web/studies/{study}/series/{series}/instances/{instance}/metadata` | DICOM JSON of one instance |
| `GET /dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{list}` | Frames of one instance |
| `GET /dicom-web/studies/{study}/series/{series}/instances/{instance}/bulk/{path}` | One bulk data value of one instance |
| `GET /dicom-web/studies/{study}/rendered` | Rendered representative image of the study (`JPEG` or `PNG`) |
| `GET /dicom-web/studies/{study}/series/{series}/rendered` | Rendered representative image of the series |
| `GET /dicom-web/studies/{study}/series/{series}/instances/{instance}/rendered` | Rendered image(s) of one instance |
| `GET /dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{list}/rendered` | Rendered frame(s) of one instance |
| `GET /dicom-web/studies/{study}/thumbnail` | Thumbnail of the study's representative image |
| `GET /dicom-web/studies/{study}/series/{series}/thumbnail` | Thumbnail of the series' representative image |
| `GET /dicom-web/studies/{study}/series/{series}/instances/{instance}/thumbnail` | Thumbnail of one instance's representative frame |
| `GET /dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{list}/thumbnail` | Thumbnail of a single frame (one frame number in `{list}`) |

**Instances.** The response is `multipart/related; type="application/dicom"`,
one part per instance, each part the stored file byte for byte. A part's
`Content-Type` is `application/dicom; transfer-syntax=<stored syntax>`. An
`Accept` of exactly `application/dicom` (no `multipart/related`) gets the file
itself, and is only possible when the request names one instance; for more it
gets 406. Bodies are streamed in 1 MiB reads and are never compressed.

**Transfer syntax.** Instances (the `application/dicom` resource) are sent
in the transfer syntax they were stored with. This is the same as Orthanc.
A request for a specific `transfer-syntax` is answered only when every
instance in the response is stored in it; otherwise 406.
`transfer-syntax=*` and no `transfer-syntax` accept whatever is stored.
Frames (below) can also be sent from an HTJ2K copy or transcoded on demand.

**HTJ2K copies.** For an instance that qualifies, the server keeps a second
file next to the stored one, holding every frame as an HTJ2K Lossless RPCL
codestream (transfer syntax `1.2.840.10008.1.2.4.202`, media type
`image/jphc`). The stored instance is never changed.

- *Eligible:* stored as Implicit VR Little Endian, Explicit VR Little Endian
  or Explicit VR Big Endian (native pixel data), Samples per Pixel 1,
  Photometric Interpretation `MONOCHROME1` or `MONOCHROME2`, Bits Allocated
  8 or 16, Bits Stored from 1 to Bits Allocated, at most 67,108,864 pixels
  per frame (for example 8192 x 8192), and a frame table from the storage
  scan. Anything else (compressed, color, 32-bit, larger frames) has no copy
  and is served as stored.
- *Encoding:* reversible 5/3 wavelet, no color transform, one tile, one
  layer, 64 x 64 code blocks, maximum precincts, resolution levels = the
  smallest number of levels that brings the shorter side to 64 pixels or less,
  RPCL progression, a TLM marker and one tile-part. The byte offset where each
  resolution is complete is recorded.
- *Lossless check:* a copy is kept and served only after it has been decoded
  and compared sample by sample with the stored pixels. A frame that fails
  the check is not served as HTJ2K.
- *Creation:* never during ingest (C-STORE, STOW-RS, upload, archive). With
  `[htj2k] mode = "background"` (the default) a worker makes copies after
  ingest, newest instances first, and instances near what a viewer asks for
  go first. With `"on-demand"` the worker copies only instances that a
  request asked for: a request that wants HTJ2K frames of an instance
  without a copy encodes and verifies them at that moment (they are not
  kept), and the worker then makes and keeps the copy of that instance.
  Instances no request asked for get no copy. With `"off"` no copies are
  made, and HTJ2K is not offered.
  `workers`, `preview_size` and `preview_ahead` are in
  [`slicestream.example.toml`](slicestream.example.toml). When a copy is
  missing, the request that needs it encodes the frames it needs and does not
  wait for the worker. At most `workers` frames are encoded this way at once,
  across all requests and progressive streams; further encodes wait for a
  slot.
- *Disk cost:* a copy is a second file per instance. For uncompressed CT,
  lossless HTJ2K measured about 3:1 in testing, so a copy adds about a third
  of the original's size. For noisy images it adds up to about the size of
  the original.
- *Turning copies off:* switching to `mode = "off"` makes no new copies but
  keeps the copy files already made, because rows of the `derived_htj2k`
  index table still reference them. To reclaim the space, stop the server,
  delete those rows (`sqlite3 <root>/index.sqlite "DELETE FROM
  derived_htj2k"`) and start it again: startup recovery removes the copy
  files no row references. With `"background"` or `"on-demand"` the copies
  are made again later.
- Copies are used for the frames resource only, not for `bulk` Pixel Data.

**Metadata.** The response is `application/dicom+json`: a JSON array with one
object per instance, in storage order. It is streamed an instance at a
time, with at most 8 MiB of stored metadata read at once (or one larger
instance's), and gzip or Brotli
compressed when `Accept-Encoding` allows it. Group 0002 is not included.
Pixel Data, Float Pixel Data, Double Float Pixel Data, binary values of VR
OB, OD, OF, OL, OV, OW or UN longer than 1,024 bytes, and any other value
longer than 64 KiB carry a `BulkDataURI` instead of a value. Smaller binary
values are inline as base64 `InlineBinary`. The `BulkDataURI` is an absolute
URL that starts with `[http] public_url` when it is set, otherwise with
`http://<Host header>`. An instance whose metadata
would exceed 64 MiB has none, and gets 500. Its bulk values other than
Pixel Data are not recorded either, so their paths get 404.

Instances stored before metadata scanning existed are scanned on the first
request, and in the background after startup. Once scanned, the WebSocket
stream and `/api/series` frames of their series are read at the recorded
offsets too. An instance whose scan fails is not scanned again; its
metadata gets 500 with the reason. When the index cannot be written, the
background scan logs it and tries again after 5 seconds.

**Frames.** `{list}` holds 1-based frame numbers, comma-separated, for
example `3,1,3`. Each is digits only; at most 4,096 numbers. The response is
`multipart/related`, one part per listed frame, in the order listed: a number
listed twice gives two parts. The response's `type` parameter is the media
type of the parts.

| `Accept` asks for | Served |
|---|---|
| `application/octet-stream` (no transfer syntax) | Uncompressed little-endian pixels (`transfer-syntax=1.2.840.10008.1.2.1`). Native little-endian data as stored; big-endian data byte-swapped (Bits Allocated 16 or 32); supported encapsulated frames decoded on demand to native little-endian. Unsupported encapsulated formats give 406. |
| `application/octet-stream; transfer-syntax=*` | As stored (or the HTJ2K copy when `[htj2k] prefer_for_wildcard = true`); if encapsulated and not accepted otherwise, may decode to `1.2.840.10008.1.2.1`. Each part's `Content-Type` carries `transfer-syntax=<UID>`. |
| `application/octet-stream; transfer-syntax=<UID>` | As stored if the UID matches; else the HTJ2K copy for `.202`; else transcoded on demand when `<UID>` is a supported target (`1.2.840.10008.1.2.1`, `1.2.840.10008.1.2.5`, `1.2.840.10008.1.2.4.50`, `1.2.840.10008.1.2.4.57`, `1.2.840.10008.1.2.4.70`, `1.2.840.10008.1.2.4.80`, `1.2.840.10008.1.2.4.81`, `1.2.840.10008.1.2.4.90`, `1.2.840.10008.1.2.4.91`, `1.2.840.10008.1.2.4.203`); else 406. |
| `image/jphc`, with no transfer syntax, `*`, `1.2.840.10008.1.2.4.201` or `1.2.840.10008.1.2.4.202` | The HTJ2K copy (`.202`) when the instance is eligible and copies are on; each part is `image/jphc; transfer-syntax=1.2.840.10008.1.2.4.202`. An instance already stored as HTJ2K is sent as stored (no copy is made of it). Else, 406. |
| `image/jphc; transfer-syntax=1.2.840.10008.1.2.4.203` | Stored as `.203` if already HTJ2K Lossy, else transcoded on demand to HTJ2K Lossy (`.203`) for eligible 1-sample frames, else 406. |
| `*/*`, `image/*` or `application/*`, with `transfer-syntax=1.2.840.10008.1.2.4.202` or `.201` | The HTJ2K copy (an `application/*` range gets `application/octet-stream` parts, the others `image/jphc`). When no copy can be served, that range is not acceptable and the next range in `Accept` is tried, else 406. An instance already stored in that syntax is sent as stored. |
| `*/*`, `image/*` or `application/*`, with `transfer-syntax=1.2.840.10008.1.2.4.203`, `1.2.840.10008.1.2.4.90`, `1.2.840.10008.1.2.4.91`, `1.2.840.10008.1.2.4.80`, `1.2.840.10008.1.2.4.81`, `1.2.840.10008.1.2.4.57`, `1.2.840.10008.1.2.4.70`, `1.2.840.10008.1.2.5`, `1.2.840.10008.1.2.4.50`, or `1.2.840.10008.1.2.1` | As stored if matching, else transcoded on demand when eligible (`application/*` yields `application/octet-stream`; `*/*` and `image/*` yield `image/jphc`, `image/jp2`, `image/jls`, `image/dicom-rle`, or `image/jpeg` respectively; `1.2.840.10008.1.2.1` yields `application/octet-stream` except for `image/*`), else 406. |
| `image/dicom-rle` (no syntax, `*`, or `1.2.840.10008.1.2.5`) | As stored if RLE, else transcoded on demand to RLE Lossless (`1.2.840.10008.1.2.5`) when eligible, else 406. |
| `image/jpeg` (no syntax, `*`, or `1.2.840.10008.1.2.4.50`) | As stored if JPEG (any supported JPEG syntax for no syntax/`*`), else transcoded on demand to JPEG Baseline (`1.2.840.10008.1.2.4.50`) when eligible, else 406. |
| `image/jpeg; transfer-syntax=1.2.840.10008.1.2.4.57` or `.70` | As stored if matching, else transcoded on demand to JPEG Lossless Process 14 (`.57`) or SV1 (`.70`) when eligible, else 406. |
| `image/jls` (no syntax, `*`, or `1.2.840.10008.1.2.4.80`) | As stored if JPEG-LS (`.80` or `.81` when no syntax/`*` is requested), else transcoded on demand to JPEG-LS Lossless (`1.2.840.10008.1.2.4.80`) when eligible, else 406. |
| `image/jls; transfer-syntax=1.2.840.10008.1.2.4.81` | As stored if JPEG-LS Near-Lossless (`.81`), else transcoded on demand to JPEG-LS Near-Lossless (`1.2.840.10008.1.2.4.81`) when eligible, else 406. |
| `image/jp2` (no syntax, `*`, or `1.2.840.10008.1.2.4.90`) | As stored if JPEG 2000 Part 1 (`.90` or `.91` when no syntax/`*` is requested), else transcoded on demand to JPEG 2000 Part 1 Lossless (`1.2.840.10008.1.2.4.90`) when eligible, else 406. |
| `image/jp2; transfer-syntax=1.2.840.10008.1.2.4.91` | As stored if JPEG 2000 Part 1 Irreversible (`.91`), else transcoded on demand to JPEG 2000 Part 1 Irreversible (`1.2.840.10008.1.2.4.91`) when eligible, else 406. |
| `image/jxl` (with or without a transfer syntax), and `image/jpeg` / `image/jls` / `image/jp2` / `image/jphc` with other transfer syntaxes | As stored if the stored transfer syntax belongs to that media type (and matches the requested one, if given), else 406. |
| `*/*`, or no `Accept` | As stored: the image media type of the stored transfer syntax, or `application/octet-stream` for native data. With `[htj2k] prefer_for_wildcard = true`, the HTJ2K copy when one can be served, else as stored. |

`Accept` may list several choices, with q-values. The `type` parameter works
with and without quotes. A bare media type (not wrapped in
`multipart/related`) gets the frame itself as the body, and only when the
request names one frame; for more it gets 406.

**On-demand frame transcoding.** Negotiation checks HTJ2K copy eligibility
first, then stored passthrough, and falls back to on-demand frame transcoding
when the stored syntax does not directly satisfy `Accept`:

- *Supported sources:* native uncompressed (`1.2.840.10008.1.2`,
  `1.2.840.10008.1.2.1`, `1.2.840.10008.1.2.2`, `1.2.840.10008.1.2.1.99`),
  RLE Lossless (`1.2.840.10008.1.2.5`), JPEG (`1.2.840.10008.1.2.4.50`, `.51`,
  `.57`, `.70`), JPEG-LS (`1.2.840.10008.1.2.4.80`, `.81`), JPEG 2000 Part 1
  (`1.2.840.10008.1.2.4.90`, `.91`), and HTJ2K (`1.2.840.10008.1.2.4.201`,
  `.202`, `.203`), with 8 or 16 `BitsAllocated`, `1 <= BitsStored <=
  BitsAllocated`, `1` or `3` `SamplesPerPixel` (`8-bit` / `16-bit` gray and
  `8-bit` RGB for JPEG-LS and JPEG sources), and at most 67,108,864 pixels per
  frame.
- *Supported targets:*
  - `1.2.840.10008.1.2.1` (Explicit VR Little Endian): decodes encapsulated
    sources (1 or 3 samples, 8 or 16 bit) to native little-endian pixel bytes.
  - `1.2.840.10008.1.2.5` (RLE Lossless): encodes 1- or 3-sample, 8- or 16-bit
    frames as PS3.5 Annex G PackBits RLE segments.
  - `1.2.840.10008.1.2.4.50` (JPEG Baseline): encodes 1-sample (8- or 16-bit)
    and 3-sample 8-bit frames. 16-bit or signed grayscale frames are scaled to
    8-bit using the frame's Modality LUT (`RescaleSlope` / `RescaleIntercept`)
    and VOI window (`WindowCenter` / `WindowWidth`, or sample min/max).
  - `1.2.840.10008.1.2.4.57` (JPEG Lossless Process 14, `image/jpeg`) and
    `1.2.840.10008.1.2.4.70` (JPEG Lossless SV1, `image/jpeg`): require
    explicit `transfer-syntax`; encode 1- or 3-sample frames losslessly
    (precision 2–8 for 8-bit, 9–16 for 16-bit).
  - `1.2.840.10008.1.2.4.80` (JPEG-LS Lossless, `image/jls`): encodes `8-bit` /
    `16-bit` gray and `8-bit` RGB frames losslessly (`NEAR = 0`).
  - `1.2.840.10008.1.2.4.81` (JPEG-LS Near-Lossless, `image/jls`): requires
    explicit `transfer-syntax=1.2.840.10008.1.2.4.81`; encodes `8-bit` / `16-bit`
    gray and `8-bit` RGB frames in near-lossless mode (`NEAR > 0`).
  - `1.2.840.10008.1.2.4.90` (JPEG 2000 Part 1 Lossless, `image/jp2`): encodes
    1- or 3-sample, 8- or 16-bit frames with the reversible 5/3 wavelet.
  - `1.2.840.10008.1.2.4.91` (JPEG 2000 Part 1 Irreversible, `image/jp2`):
    requires explicit `transfer-syntax=1.2.840.10008.1.2.4.91`; encodes 1- or
    3-sample, 8- or 16-bit frames with the irreversible 9/7 wavelet.
  - `1.2.840.10008.1.2.4.202` (HTJ2K Lossless RPCL): served from cached or
    on-demand HTJ2K copies for eligible 1-sample native frames (and supported in
    `slicestream-codec` for 1-sample frames).
  - `1.2.840.10008.1.2.4.203` (HTJ2K Lossy, 9/7 irreversible wavelet in RPCL
    order): requires explicit `transfer-syntax=1.2.840.10008.1.2.4.203`;
    supported for 1-sample 8- or 16-bit frames.
- JPEG XL (`image/jxl`) is not transcoded on demand and is served only when
  already stored in that syntax.

**HTJ2K answers.** `[htj2k] prefer_for_wildcard` (default `false`) decides
what `transfer-syntax=*`, `*/*` and a missing `Accept` get: by default the
stored frames, exactly as before copies existed. When it is `true` and a copy
can be served they get the copy; when it cannot (not eligible, copies off, or
the encode failed) they still get the stored frames.

A media range that asks for HTJ2K explicitly (the `image/jphc`,
`application/octet-stream; transfer-syntax=...202` and wildcard-with-HTJ2K rows
above) and cannot be served from a copy is not acceptable. It gets 406 unless
a later range in `Accept` can be served. A `.201` request for data stored as
`.202`, or the reverse, with no copy to give, gets 406: only the stored syntax
itself matches. The text names the reason when the instance is
not eligible (for example `3 samples per pixel`); a failed encode or copy
says only that the frames could not be encoded.

**Range.** Frames sent as HTJ2K honour one HTTP `Range` of the form
`bytes=a-b`, `bytes=a-` or `bytes=-n`, with these rules:

- Only a request for a single frame is ranged. For several frames, or
  `Range` with several ranges, a malformed `Range`, or any `If-Range`
  header, `Range` is ignored and the answer is 200 with the whole body.
- For a bare (single-part) answer the range applies to the codestream. For a
  `multipart/related` answer it applies to the whole multipart body, boundary
  lines and part headers included. The boundary depends only on the stored
  instance and the frame number, so the body is the same on every request for
  that frame and ranges from separate requests fit together.
- A satisfiable range gives 206 with `Content-Range: bytes first-last/total`.
  A range outside the body gives 416 with `Content-Range: bytes */total`.
- Answers from a copy carry `Accept-Ranges: bytes`. Stored frames are not
  ranged.
- CORS (for the origins in `[http] cors_allowed_origins`) allows the `Range`
  request header and exposes `Content-Range` and `Accept-Ranges`.

Frames are read at the file offsets recorded when the instance was stored.
Instances stored before scanning existed have none until the background
scan reaches them, and are read by parsing the whole file, which is slower.

**Bulk data.** `{path}` is the end of a `BulkDataURI` from the metadata: a
tag (`00091001`), or a path through sequence items (`00480105/0/00282000`,
items counted from 0). The response is `multipart/related;
type="application/octet-stream"` with one part holding the value. An
`Accept` of a bare `application/octet-stream` gets the value itself; `*/*`
or no `Accept` gets the multipart response. Values are sent as stored, read
in 1 MiB pieces: little-endian, or big-endian for an Explicit VR Big Endian
instance. The part's `Content-Type` names that byte order
(`transfer-syntax=1.2.840.10008.1.2.1` or `1.2.840.10008.1.2.2`).

Pixel Data (`7FE00010`) is served like the frames resource with every frame
listed: one part per frame, with the same media types and rules.

A path that is not a bulk value of the instance gets 404. For an instance
with no recorded offsets (not scanned yet), the file is parsed and the value
of the element at that path is sent.

**Rendered and thumbnail (`/rendered`, `/thumbnail`).** Both resources
rasterize DICOM frames (native uncompressed including Deflated Explicit VR
Little Endian `1.2.840.10008.1.2.1.99`, RLE Lossless, JPEG
Baseline/Extended/Lossless `.50`/`.51`/`.57`/`.70`, JPEG-LS
Lossless/Near-Lossless `1.2.840.10008.1.2.4.80`/`.81`, JPEG 2000 Part 1
Lossless/Irreversible `1.2.840.10008.1.2.4.90`/`.91`, and HTJ2K) to
`image/jpeg` or `image/png`, applying Modality LUT (`RescaleSlope` /
`RescaleIntercept`), VOI LUT windowing (`MONOCHROME1` inverted), photometric
color conversion (`RGB`, planar RGB, `PALETTE COLOR`, `YBR_FULL`,
`YBR_FULL_422`, `YBR_ICT`, `YBR_RCT`), and optional viewport cropping/resizing.

- *Representative selection:* study- and series-level `/rendered` and `/thumbnail`
  select the middle image instance in storage/slice order and its middle
  frame. Instance-level `/thumbnail` selects the middle frame of that instance;
  instance-level `/rendered` renders every frame of the instance. Frame-level
  `/rendered` renders the 1-based frame list `{list}` (same syntax as
  `/frames/{list}`); frame-level `/thumbnail` accepts only a single 1-based
  frame number (`400` for malformed or multi-frame `{list}`).
- *Query parameters:*
  - `window=center,width[,function]`: finite floats with `width > 0` and
    optional `LINEAR` (default) or `LINEAR_EXACT` function (case-sensitive;
    other functions return `400`). When omitted, uses the frame's stored
    `WindowCenter`/`WindowWidth` if valid, or falls back to the rescaled
    sample min/max range.
  - `viewport=vw,vh[,sx,sy,sw,sh]`: target dimensions `vw`, `vh` in `1..=8192`,
    with optional finite source-space crop `(sx, sy, sw, sh)` (omitted
    `sx`/`sy` default to `0`; non-zero `sw`/`sh` required if crop is present;
    negative `sw` or `sh` flips horizontally or vertically). When omitted on
    `/thumbnail`, defaults to `128x128` aspect-fit.
  - `quality=1..=100`: JPEG quality (default `90`); ignored for PNG output.
  - Repeated `window`, `viewport`, or `quality` parameters, out-of-range values,
    or invalid percent-encoding return `400`. Unknown query parameters are
    ignored per PS3.18 8.3.
- *`Accept` negotiation:* supports `image/jpeg` and `image/png`. Single-part
  responses (all `/thumbnail` routes, study/series `/rendered`, single-frame
  instance/frame `/rendered`) accept bare `image/jpeg`, `image/png`, `image/*`,
  `*/*`, or no `Accept` (defaulting wildcards to `image/jpeg`), as well as
  `multipart/related; type="image/jpeg"` or `type="image/png"`. Multi-frame
  `/rendered` requires `multipart/related` (or `image/*` / `*/*` / missing
  `Accept`, which select `multipart/related; type="image/jpeg"`). Bare
  `image/jpeg` / `image/png` on multi-frame `/rendered`, `q=0`, or unsupported
  media types return `406`.
- *Unsupported source codecs:* frames stored in a transfer syntax or pixel
  format that cannot be decoded for rendering (such as JPEG XL) return `415`.

| HTTP status | Meaning |
|---|---|
| 200 | Instances, metadata, frames, bulk data, rendered images or thumbnails found |
| 400 | A malformed frame list: not digits, an empty item, or more than 4,096 numbers; invalid `/rendered` or `/thumbnail` query parameters; or multi-frame `{list}` on `/thumbnail` |
| 404 | Unknown study, series or instance, or a series that is not in that study. Also: a frame number of 0 or above Number of Frames; frames/rendered/thumbnail of an object that is not an image; frames or Pixel Data of an image without Pixel Data (`no pixel data`); a bulk data path the instance does not have. |
| 206 | A satisfiable `Range` on a single HTJ2K frame |
| 406 | No acceptable media type or transfer syntax (also a bare media type for several instances, frames, or multi-frame `/rendered`, and an explicit HTJ2K request that cannot be served from a copy) |
| 415 | Stored transfer syntax or pixel format cannot be decoded for `/rendered` or `/thumbnail` |
| 416 | A `Range` outside the HTJ2K frame answer; `Content-Range: bytes */<length>` |
| 500 | An instance has no metadata (for example its object is over 64 MiB). Frames that cannot be located: encapsulated pixel data with no usable offset table (`frame boundaries unknown`), with more than 1,048,576 fragments (`too many fragments (N)`, N the number of fragments), or pixel data shorter than its frames (`pixel data truncated`, `pixel data too short`). A stored file that cannot be read. The plain-text body says why. |
| 503 | Frames or bulk data of an instance that was overwritten twice while the request read it. Try again. |

A stored file that cannot be read after the response has started ends the
body early; the client sees a broken stream.

**Deviations.**

- Bulk data values other than Pixel Data are not converted: a big-endian
  instance's values are sent big-endian, even when no transfer syntax was
  asked for. PS3.18's default for bulk data is Explicit VR Little Endian.

## Limits and defaults

| Setting | Default |
|---|---|
| `[storage] max_instance_bytes` | 2147483648 (2 GiB) |
| `[storage] on_duplicate` | `keep` (or `overwrite`) |
| `[storage] backend` | `filesystem` (`filesystem`, `s3`, `gcs`, `azure`, `memory`) |
| `[storage.cache] enabled` | `true` |
| `[storage.cache] max_bytes` | 10737418240 (10 GiB; `0` disables caching) |
| `[storage.index] backend` | `sqlite` (`sqlite` or `postgres`) |
| `[storage.index] url` | unset (required for `postgres`, or set `SLICESTREAM_DATABASE_URL`) |
| `[storage.index] max_connections` / `min_connections` | `16` / `2` (`max_connections >= 1`, `min_connections <= max_connections`) |
| `[storage.index] acquire_timeout_secs` | `10` (at least `1`) |
| `[storage.index] allow_local_blobs` | `false` (required only to pair `postgres` with `backend = "filesystem"`) |
| `[stability] enabled` | `true` |
| `[stability] stable_age_secs` | 60 |
| `[stability] check_interval_secs` | 5 |
| `[webhooks] enabled` | `false` |
| `[webhooks] endpoints` | empty |
| `[[webhooks.endpoints]] events` | `["instance.stored", "study.stable"]` (accepts `"instance.stored"`, `"study.stable"`, `"*"`) |
| `[[webhooks.endpoints]] secret` | unset (HMAC-SHA256 signing disabled when unset) |
| `[[webhooks.endpoints]] timeout_secs` | `10` (per-attempt HTTP timeout; at least 1) |
| `[[webhooks.endpoints]] max_retries` | `3` (retries after the initial failed attempt) |
| `[[webhooks.endpoints]] headers` | empty (custom HTTP headers added to every delivery) |
| `[http] max_request_bytes` | 17179869184 (16 GiB) |
| `[http] cors_allowed_origins` | empty (no CORS) |
| `[http] allowed_hosts` | empty (loopback names and the host of `addr`) |
| `[http] public_url` | unset (`http://<Host>`) |
| `[dicomweb] enabled` | `true` |
| `[dicomweb] max_results` | 1000 (QIDO-RS `limit` default and maximum; at least 1) |
| `[htj2k] mode` | `background` (or `on-demand`, `off`) |
| `[htj2k] workers` | 0 (half the cores, at least 1) |
| `[htj2k] preview_size` | 256 (pixels, long side; at least 1) |
| `[htj2k] preview_ahead` | 32 |
| `[htj2k] prefer_for_wildcard` | `false` |
| `[dimse] max_associations` | 64 |
| `[dimse] max_pdu_length` | 116794 |
| `[dimse] read_timeout_secs` / `write_timeout_secs` | 60 / 60 |
| `[dimse] handshake_timeout_secs` | 30 |
| `[dimse] idle_timeout_secs` | 300 |
| `[dimse] query_retrieve_enabled` | `true` |
| `[dimse] max_find_results` | 1000 (at least 1) |
| `[dimse] move_destinations` | empty (`ae_title`, `addr`) |
| `[dimse] connect_timeout_secs` | 30 |
| `[auth] enabled` | `false` (OIDC/JWT RS256/ES256/HS256 and static bearer tokens) |
| `[auth] jwks_cache_secs` / `clock_skew_secs` | 300 / 60 |
| `[auth] allow_anonymous_health` | `true` (`/healthz`, `/readyz`, `/openapi.json`, static files) |
| `[audit] enabled` | `false` |
| `[audit] format` / `sink` | `atna_xml` (`atna_xml`, `jsonl`) / `file` (`file`, `stdout`, `syslog_udp`, `syslog_tcp`) |
| `[audit] queue_capacity` | 4096 |
| `[metrics] prometheus_enabled` | `true` (`GET /metrics`) |
| `[metrics] prometheus_require_auth` | `true` (requires `admin` role when `[auth] enabled = true`) |
| `[frame_cache] enabled` | `true` |
| `[frame_cache] max_bytes` | 268435456 (256 MiB; frames > `max_bytes / 8` are not cached) |
| Shutdown grace for in-flight associations | 30 s |

Duplicates (same SOP Instance UID) return success. With `keep`, the first copy
stays. With `overwrite`, the index points to the new copy.

Byte-identical copies are always duplicates. The same instance received over
DIMSE and over STOW-RS is not byte-identical: the SCP wraps the DIMSE data set
in a Part-10 header whose Source Application Entity Title (0002,0016) is the
calling AE title (and whose transfer syntax is the negotiated one). With
`overwrite`, such a resend therefore replaces the stored copy.

## Archive ingest

`POST /api/archives`, the console and `import <PATH>` open archives and store
what is inside.

**Formats.** ZIP, 7z, RAR, tar, tar.gz / .tgz and plain gzip, nested in any
combination, plus NIfTI-1 and NIfTI-2 (`.nii`, `.nii.gz`). The type is found
from the first bytes of the content, never from the file name. RAR needs the
`rar` cargo feature (on by default). Encrypted archives (password-protected
ZIP, 7z or RAR) fail; the rest of the upload goes on.

**Paths.** Entries inside nested archives are reported as
`a.zip!/b.zip!/IM1`. Entry names are only reported, never used as file
paths. Symlinks, hard links, devices and directories are ignored.

**DICOM.** Every Part-10 file goes through the same ingest as STOW-RS
(validation, de-duplication, crash safety).

**NIfTI.** Stored unchanged as `objects/aa/bb/<sha256>.nii` or
`.nii.gz`, with a row in `nifti_volumes`. After the upload, each volume is
linked using scopes from the inside out: DICOM in the same folder of the same
archive, then anywhere in that archive, then the enclosing archive, up to the
whole upload. The first scope with DICOM decides. One patient there: the
volume is linked to that patient, and to the study if there is exactly one.
More than one patient, or no DICOM at all: it stays unassigned. Stored and
duplicate DICOM counts; failed and skipped files do not. A NIfTI uploaded
alone is never linked, even if its patient is already stored.

**Skipped.** Files that are not DICOM or NIfTI, `DICOMDIR`, `.hdr`/`.img`
pairs, and DICOM files without the `DICM` preamble.

**Limits** (`[archives]`):

| Setting | Default |
|---|---|
| `enabled` | `true` (`false`: both routes return 404) |
| `max_depth` (nesting below the uploaded file) | 4 |
| `max_entries` (files seen in one upload) | 200000 |
| `max_expanded_bytes` (bytes written out of archives) | 68719476736 (64 GiB) |
| `min_free_bytes` (free disk to keep) | 2147483648 (2 GiB) |
| `max_concurrent_jobs` (more wait; queue cap is 4 times this) | 2 |
| `job_retention` (finished jobs kept in memory, at least 1) | 50 |
| `body_idle_timeout_secs` (body silent this long: 408) | 60 |

Too deep: that nested archive fails and the rest goes on. Too many entries or
too many expanded bytes: the upload is aborted (what was stored stays
stored). Each entry is also bound by `[storage] max_instance_bytes`. The body
is bound by `[http] max_request_bytes`. `POST` returns 507 if free space is
below `Content-Length` plus `min_free_bytes`, or (also without
`Content-Length`) if free space falls below `min_free_bytes` while the body is
received (checked every 64 MiB); a running job aborts if free space drops
below `min_free_bytes`. A body that sends nothing for `body_idle_timeout_secs`
gets 408. Reported entry names are cut to 1024 bytes and paths to 4096 bytes
(ending in `…`). A job that is still running when the
server stops is marked `aborted`.

Responses: 202 job accepted, 400 not a supported file, 401 bad token, 408
body stalled, 413 too large, 503 job queue full, 507 not enough free space, 404 unknown job.

## Hierarchy conflicts

The index links each study to one patient and each series to one study, using
the first instance received. If a later instance places a known study under a
different PatientID, or a known series under a different study, the instance
is still stored and indexed (as part of the known series), the existing links
are kept, and a warning is logged.

## Storage ownership and multi-writer scaling

In the default single-writer mode (`[storage.index] backend = "sqlite"`, or
`backend = "filesystem"`), one process owns a storage root: `serve` and `import`
take an exclusive advisory lock on `<root>/LOCK` and fail at startup if another
process holds it. `import` is for a stopped server; while the server runs, send
instances through STOW-RS, `POST /api/instances` or C-STORE.

When `[storage.index] backend = "postgres"` is paired with a shared
`object_store` blob backend (`s3`, `gcs`, `azure`, or `memory`), the server runs
in lock-free multi-writer mode:

- **Connection pool:** `[storage.index] url` (or the `SLICESTREAM_DATABASE_URL`
  environment variable) configures the PostgreSQL connection pool
  (`max_connections`, `min_connections`, `acquire_timeout_secs`), and schema
  migrations run automatically on startup. Pairing `postgres` with local
  `filesystem` blobs is rejected unless `allow_local_blobs = true` is explicitly
  set (for single-node development).
- **No `<root>/LOCK`:** multiple replicas can run concurrently against the same
  PostgreSQL index and object store bucket; each replica keeps its own local
  ephemeral `tmp/` spool and optional `[storage.cache]` disk cache.
- **Replica-scoped recovery:** startup recovery only cleans the local replica's
  `tmp/` directory and does not delete shared objects or abort running uploads
  owned by sibling replicas.
- **Cross-replica coordination:** background HTJ2K copies and study stability
  sweeps use PostgreSQL `FOR UPDATE SKIP LOCKED` so each study transitions to
  stable (and fires outbound webhooks) once per cluster. PostgreSQL
  `LISTEN/NOTIFY` on channel `slicestream_events` invalidates `SeriesCatalog`
  and `FrameCache` entries across sibling replicas and forwards remote
  `study_stable` events to local `GET /api/events/studies` SSE listeners.

## Object storage and tiered cache

Blobs can be stored on the local `filesystem` (default) or in an `object_store`
backend (`s3`, `gcs`, `azure`, or `memory`). In all cases `index.sqlite`,
`LOCK`, and the spool `tmp/` directory remain local under `[storage] root`.

- **Object keys:** committed blobs are content-addressed under
  `<prefix>/objects/<aa>/<bb>/<sha256>.<ext>` (or `objects/<aa>/<bb>/<sha256>.<ext>`
  when `[storage.object_store] prefix` is empty), where `<aa>` and `<bb>` are
  the first two byte pairs of the lowercase SHA-256 hex digest and `<ext>` is
  `dcm`, `nii`, `nii.gz`, or `j2cs`.
- **Multipart streaming:** uploads up to 8 MiB use a single object `PUT`; blobs
  larger than 8 MiB are streamed from the local spool file in 8 MiB parts via
  multipart upload without buffering the whole instance in memory.
- **Tiered local cache:** remote backends (`s3`, `gcs`, `azure`, `memory`) use
  a write-through and read-through bounded LRU disk cache under
  `[storage.cache] dir` (default `<storage.root>/cache`). Newly committed
  objects and cache-miss downloads that fit within `max_bytes` (default 10 GiB)
  are inserted into the cache, evicting least-recently-used entries to stay
  within budget; reads stream from the cached file on hit or range-read from
  the object store on miss. Setting `enabled = false` or `max_bytes = 0`
  disables caching.
- **Startup orphan GC:** on startup before writes are accepted, recovery sweeps
  `tmp/` (and cache `tmp/`), marks any `running` archive uploads `aborted`,
  deletes committed objects (in both the backend and cache) whose hash is not
  referenced by `instances`, `nifti_volumes`, or `derived_htj2k`, prunes
  unreferenced cache files, and trims cached entries to `max_bytes` (oldest
  mtime first).

## Study stability detection

When `[stability] enabled = true` (default), a background checker polls every
`check_interval_secs` (default 5 s) for unstable studies whose quiet window
`stable_age_secs` (default 60 s) has elapsed:

- **Reset on new or replaced instances:** inserting a new instance or replacing
  an existing instance (`on_duplicate = "overwrite"`) updates the study's
  `updated_at` timestamp and clears `stable_at` (`NULL`), restarting the quiet
  window.
- **Duplicates do not reset stability:** identical duplicates and kept
  duplicates (`on_duplicate = "keep"`) leave `updated_at` and `stable_at`
  unchanged, so resending an already stored instance never resets stability.
- **Transition and SSE events:** once `updated_at` is at least
  `stable_age_secs` in the past, the study's `stable_at` timestamp is set and a
  `study_stable` event is broadcast on the `GET /api/events/studies` SSE stream.
  Current stability status and counts are exposed via `GET /api/studies`
  (`?stable=true|false`, `limit`, `offset`) and `GET /api/studies/{uid}`.

## OpenAPI specification

`GET /openapi.json` returns an OpenAPI 3.1.0 document (`application/json`)
describing the HTTP REST, SSE, WebSocket, and DICOMweb (QIDO-RS, WADO-RS,
STOW-RS) endpoints and JSON schemas. It is mounted on the read router (subject
to `[http] allowed_hosts` and `[http] cors_allowed_origins`, with no
authentication). A static copy generated from the server spec is checked in at
[`docs/openapi.json`](openapi.json).

## Outbound webhooks

When `[webhooks] enabled = true` and at least one `[[webhooks.endpoints]]`
entry is configured, a background dispatcher subscribes at startup to
`Ingestor` events and delivers signed JSON `POST` requests to matching
endpoints.

**Subscribed events.** Each endpoint lists one or more values in `events`:

- `instance.stored`: emitted when an instance is stored or scanned, with `data`
  carrying `series_instance_uid` and `sop_instance_uid`.
- `study.stable`: emitted when a study transitions to stable, with `data`
  carrying `study_instance_uid`, `patient_id`, `patient_name`, `study_date`,
  `study_description`, `series_count`, `instance_count`, and `stable_at`.
- `*`: matches all webhook events.

**Envelope and headers.** Every delivery sends a `WebhookEnvelope` JSON body
(`Content-Type: application/json`):

```json
{
  "id": "0123456789abcdef0123456789abcdef",
  "event": "instance.stored",
  "timestamp": 1760000000,
  "data": {
    "series_instance_uid": "1.2.3.4",
    "sop_instance_uid": "1.2.3.4.5"
  }
}
```

- `id`: 32-character lowercase hex delivery identifier.
- `event`: event name (`"instance.stored"` or `"study.stable"`).
- `timestamp`: Unix timestamp in seconds when the envelope was constructed.
- `data`: event-specific JSON payload.

Requests include these headers (in addition to any configured in
`[webhooks.endpoints.headers]`):

| Header | Value |
|---|---|
| `Content-Type` | `application/json` |
| `X-Slicestream-Event` | Event name (`instance.stored` or `study.stable`) |
| `X-Slicestream-Delivery` | 32-character lowercase hex delivery ID (matches `WebhookEnvelope.id`) |
| `X-Slicestream-Signature` | `sha256=<hex>` lowercase HMAC-SHA256 of the raw JSON body using `secret` (omitted when `secret` is unset) |

**Queues, retries, and proxy behavior.**

- Each endpoint runs an independent worker with a bounded queue of `256`
  deliveries so a slow receiver does not stall other endpoints or ingest; if a
  queue fills, excess deliveries are dropped with a warning log.
- Each attempt has a request timeout of `timeout_secs` (default `10 s`). Any
  `2xx` HTTP status succeeds. Transport errors, `429 Too Many Requests`, and
  `5xx` responses are retried up to `max_retries` times after the initial
  attempt (default `3`, up to 4 total attempts); other `4xx` responses fail
  without retrying.
- Retry delays use exponential backoff (`100 ms * 2^attempt`, capped at `5 s`).
- Endpoints targeting loopback hosts (`localhost`, `127.0.0.1`, or `::1` /
  `[::1]`) use a direct HTTP client (`no_proxy()`) so local listeners bypass
  proxy environment variables; all other URLs use the standard proxy-aware
  client.
- On shutdown, the dispatcher stops accepting new events and drains queued
  deliveries for up to `5 s` before aborting remaining tasks.

**Secret redaction and validation.**

- `WebhookEndpoint`'s `Debug` representation redacts `secret` as `***` so
  secrets are not exposed in debug output.
- Configuration validation (`Config::validate`) checks every entry in
  `[[webhooks.endpoints]]` regardless of `enabled`: `url` must start with
  `http://` or `https://` and include a host, `timeout_secs >= 1`, `events`
  must be non-empty with valid event names (`"instance.stored"`,
  `"study.stable"`, or `"*"`), `[webhooks.endpoints.headers]` entries must be
  valid HTTP header names and values, and unknown TOML keys are rejected.

## Production controls

### Authentication and RBAC (`[auth]`)

Disabled by default (`[auth] enabled = false`). When enabled, `[auth]` replaces
the legacy `[http] stow_token` and enforces Bearer authentication across HTTP,
DICOMweb, and WebSocket routes:

- **OIDC / JWT:** verifies `RS256` and `ES256` tokens against JWKS (discovered
  from `[auth] issuer` or fetched from `[auth] jwks_url`, cached for
  `jwks_cache_secs`, default 300 s) and `HS256` tokens using `hs256_secret`
  (at least 32 bytes), with `clock_skew_secs` leeway (default 60 s) on `exp`
  and `nbf`, optional `audience` check, and configurable `allowed_algs`.
- **Static API tokens:** `[[auth.static_tokens]]` maps pre-shared tokens to a
  `subject` and explicit `roles` list.
- **Roles:** `reader` (read/query/retrieve/stream), `writer` (ingest: STOW-RS,
  `POST /api/instances`, `POST /api/archives`), and `admin` (console/metrics
  and full access). Roles are read from `roles_claim` (default `"roles"`,
  supporting dotted paths), as well as Keycloak `realm_access.roles` and
  `scope` / `scp`.
- **Anonymous probes:** when `allow_anonymous_health = true` (default),
  `/healthz`, `/readyz`, `/openapi.json`, and static web assets remain
  accessible without a token. Unauthenticated requests return `401`;
  authenticated principals lacking the required role return `403`.

### ATNA audit log (`[audit]`)

Disabled by default (`[audit] enabled = false`). When enabled, security and
DICOM access events are emitted in RFC 3881 / DICOM PS3.15 Annex A.5 XML
(`format = "atna_xml"`, default) or newline-delimited JSON (`format = "jsonl"`):

- **Sinks:** `file` (default `<storage.root>/audit.log` or `[audit] path`),
  `stdout`, `syslog_udp`, or `syslog_tcp` (`syslog_addr`, default
  `127.0.0.1:514`; `source_id`, default `"SLICESTREAM"`).
- **Non-blocking delivery:** events are queued to a background writer with a
  bounded channel (`queue_capacity`, default `4096`) so HTTP and DIMSE requests
  never block on the audit sink.

### Prometheus metrics (`[metrics]`)

When `[metrics] prometheus_enabled = true` (default), `GET /metrics` serves
process, storage, ingest, cache, webhook, and HTTP request/latency metrics in
Prometheus text exposition format (`text/plain; version=0.0.4; charset=utf-8`):

- HTTP request counters and latency histograms are labelled by matched route
  template (never raw path) so label cardinality stays bounded.
- Never served with CORS headers.
- When `[auth] enabled = true` and `prometheus_require_auth = true` (default),
  `/metrics` requires an `admin` principal; set `prometheus_require_auth =
  false` to allow unauthenticated scraping on an internal network.

### In-memory frame cache (`[frame_cache]`)

Enabled by default (`[frame_cache] enabled = true`, `max_bytes = 268435456` /
256 MiB). Shared across WADO-RS frames and `/rendered`,
`GET /api/series/{uid}/frames/{index}`, and the WebSocket streams:

- Entries are keyed by content hash (stored blob SHA-256 + frame index +
  representation), so cached bytes are never stale across overwrites.
- Evicts least-recently-used entries to stay within `max_bytes` (including
  per-entry overhead); individual frames larger than `max_bytes / 8` are
  bypassed so one huge frame cannot flush the cache.

### Verified compression policy (`[compression]`)

Disabled by default (`[compression] enabled = false`). When enabled,
`[compression]` configures verified frame compression profiles with per-modality
overrides (`[compression.modality_profiles]`) and exposes Prometheus counters
(`slicestream_compression_frames_total`, `slicestream_compression_errors_total`,
`slicestream_compression_raw_bytes_total`, and
`slicestream_compression_compressed_bytes_total`) on `GET /metrics`:

- **Supported profiles:** `htj2k_lossless` (`.202`), `jpegls_lossless` (`.80`),
  `j2k_lossless` (`.90`), `jpeg_lossless_sv1` (`.70`), `rle_lossless` (`.5`),
  `jpegls_near_lossless` (`.81`, bounded `max_abs_error <= near_lossless_near`),
  `htj2k_lossy` (`.203`), and `j2k_lossy` (`.91`).
- **Verification & guardrails:** lossless profiles perform a bit-exact
  round-trip decode check; near-lossless JPEG-LS verifies every sample stays
  within `near_lossless_near` (default `2`); lossy profiles adaptively refine
  `qstep` from `lossy_initial_qstep` (default `0.02`) down to `lossy_min_qstep`
  (default `0.001`) over up to `lossy_max_attempts` (default `5`) until PSNR
  meets `lossy_min_psnr_db` (default `45.0` dB), optionally falling back to
  bit-exact lossless (`lossy_fallback_to_lossless = true`).

### Plain WebSocket stream credit flow control (`?flow=credit`)

`GET /api/series/{uid}/stream` accepts an optional `flow=credit` query
parameter on the plain stream (mutually exclusive with `?progressive=htj2k`,
which is always ack-paced; passing both returns `400`). When `flow=credit` is
set, the server paces whole-frame sends against client acknowledgements so
cursor jumps preempt queued slices without draining socket/proxy buffers.
Omitting `flow` preserves the default unpaced plain stream for backward
compatibility (see [`PROTOCOL.md`](PROTOCOL.md)).

### Container and Helm deployment

A multi-stage distroless non-root `Dockerfile` (UID/GID `65532`) lives at the
repository root, and a Kubernetes Helm chart (`>= 1.25`) lives in
`deploy/helm/slicestream/`. The chart supports two deployment modes alongside
optional `Ingress`, DIMSE `LoadBalancer`/`NodePort`, `NetworkPolicy`,
`PodDisruptionBudget`, and Prometheus `ServiceMonitor`:

- **Single-replica `StatefulSet` (`workload.kind: statefulset`, default):**
  matches the single-writer `<root>/LOCK` model for SQLite and local filesystem
  storage, backed by a `PersistentVolumeClaim` at `/data` (chart validation
  rejects `replicaCount > 1` or HPA with SQLite or local filesystem blobs).
- **Stateless `Deployment` + HPA (`workload.kind: deployment`, M8):** pairs a
  shared PostgreSQL metadata index (`config.storage.index.backend: postgres`,
  with credentials injected via `SLICESTREAM_DATABASE_URL` from
  `database.existingSecret`) and remote object storage (`s3`, `gcs`, or
  `azure`) across multiple active-active replicas. Each pod mounts an ephemeral
  `emptyDir` at `/data` for local spooling and tiered disk cache, and
  `HorizontalPodAutoscaler` (`autoscaling.enabled: true`) scales the
  `Deployment` automatically.

See [`deploy/README.md`](../deploy/README.md) for installation examples and
chart values.

## Interoperability testing

`scripts/interop-dcmtk.sh` runs DCMTK `echoscu` and `storescu` against the
server (default and Implicit VR Little Endian transfer syntaxes, duplicate
detection, and rejection of a wrong called AE title). CI runs it as the
`interop` job.

`scripts/interop-dicomweb.sh` runs the Python `dicomweb-client` 0.61.2 (with
`pydicom` 3.0.2) against the server. It stores the phantom and a synthetic
RLE Lossless multi-frame instance over STOW-RS. It searches for studies,
series and instances, also with a Patient's Name wildcard. It retrieves
series metadata, frames (native, with `transfer-syntax=*` and as
`image/dicom-rle`), Pixel Data through its `BulkDataURI`, one instance and a
whole series, and compares the bytes with the files. CI runs it in the
`interop` job too. dicomweb-client sends the `Host` header without the port,
so the script sets `[http] public_url`; otherwise its `BulkDataURI`s would
point at port 80.

OHIF v3.13 (the `ohif/app:v3.13.14` Docker image) was checked by hand with
Playwright, on another origin, with the data source entry from the README,
with `omitQuotationForMultipartRequest: false`, and with
`singlepart: 'bulkdata,video'`. In each case the study list loaded, the
patient name, MRN, accession, date range, modality and description filters
narrowed it, studies opened, thumbnails showed, every series scrolled end to
end, and there were no console errors and no failed requests. This is not
run in CI.
